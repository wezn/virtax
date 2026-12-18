//! The switch of a moving machine as the one change the move is: held still,
//! its state and the last of its memory sent straight to the worker it moves
//! to, its disks let go as they are, and the cluster asked once that the
//! machine is on that worker. Nothing is frozen, saved to the pool or taken as
//! a point while the machine is held still.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use virtax_vmm as vmm;

use super::{
    Cluster, EXPECTING, Hand, Leaving, MOVING_ON, Phase, Processes, SENT_AGAIN_AT_MOST,
    TELLING_RUN, disks, durable, fresh, lock, memory_name, module_calls, redirect, refused,
    straight,
};
use crate::cluster::Placement;
use crate::link::Order;
use crate::names::*;
use crate::state::{Change, Doing, Machine, Released, Switch};

/// Why a move switches through a point instead of with none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ThroughAPoint {
    /// This worker's configuration says moves go through the pool.
    Configured,
    /// The worker it moves to cannot be reached straight.
    NoPeer,
    /// This worker's storage server does not know how to let a disk go as
    /// it is.
    CannotRelease,
    /// This worker's vmm does not say how the machine is built.
    NotBuilt,
    /// The worker it moves to had no vmm built ahead for it when the rounds
    /// ended, a second after they could have.
    NotPrepared,
    /// Its disks were not ready to be taken over there within the rounds'
    /// bound.
    DisksNotReady(String),
}

impl ThroughAPoint {
    pub(super) fn says(&self) -> String {
        match self {
            Self::Configured => {
                String::from("this worker's configuration moves machines through the pool")
            }
            Self::NoPeer => String::from("the worker it moves to cannot be reached straight"),
            Self::CannotRelease => {
                String::from("this worker's storage server cannot let a disk go as it is")
            }
            Self::NotBuilt => {
                String::from("this worker's vmm does not say how the machine is built")
            }
            Self::NotPrepared => {
                String::from("the worker it moves to had no vmm built ahead for it")
            }
            Self::DisksNotReady(why) => format!("its disks were not ready to be taken over: {why}"),
        }
    }
}

/// How a switch ended.
pub(super) enum Switched {
    /// The cluster agreed that the machine is on the other worker.
    Agreed(Took),
    /// The machine is still this worker's: called off before the change was
    /// proposed, or the change refused.
    CalledOff(anyhow::Error),
}

/// Where a refused switch left its machine, once its call-off is agreed.
enum Settled {
    /// Still on this worker and moving nowhere: it may run on here.
    Here,
    /// On the worker it moved to: an earlier copy of the switch was agreed.
    There,
    /// No longer in the cluster at all.
    Gone,
}

/// How long each step of an agreed switch took, from the moment the machine
/// was held still.
pub(super) struct Took {
    pub(super) saved: Duration,
    pub(super) last: Duration,
    pub(super) released: Duration,
    pub(super) handed: Duration,
    pub(super) agreed: Duration,
    pub(super) held: Duration,
}

/// How the disks' part of a switch ended before the change.
enum Handing {
    /// Let go as they are and read by the other worker up to there.
    Handed,
    /// Not let go: the switch is called off.
    NotReleased(anyhow::Error),
}

/// What the switch has ready before it proposes the change.
struct Ready {
    released: Vec<Released>,
    saved: Duration,
    last: Duration,
    released_at: Duration,
    handed: Duration,
    /// From the rounds' end to the pause, when the rounds said when they
    /// ended.
    end_to_pause: Option<Duration>,
    /// What read the last, let go of once the hold is over.
    reader: module_calls::Reader,
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    /// Whether a move away from this worker may switch without a point: the
    /// other worker has a vmm built ahead for the machine, and this worker's
    /// storage server lets disks go as they are.
    /// Why a move to `to` whose rounds came to `rounds` cannot switch with
    /// no point; none when it can. `built` says whether this worker's vmm
    /// told how the machine is built.
    pub(super) fn through_a_point(
        &self,
        to: &NodeName,
        rounds: &super::Rounds,
        built: bool,
    ) -> Option<ThroughAPoint> {
        if self.move_way == virtax_cluster::configuration::MoveWay::Pool {
            return Some(ThroughAPoint::Configured);
        }
        if self.parts.cluster.peer(to).is_none() {
            return Some(ThroughAPoint::NoPeer);
        }
        if self.cannot_release.load(Ordering::Relaxed) {
            return Some(ThroughAPoint::CannotRelease);
        }
        if !built {
            return Some(ThroughAPoint::NotBuilt);
        }
        if !rounds.prepared {
            return Some(ThroughAPoint::NotPrepared);
        }
        if !rounds.disks_ready {
            return Some(ThroughAPoint::DisksNotReady(
                rounds.disks_wait.clone().unwrap_or_default(),
            ));
        }
        None
    }

    /// The end of a move whose rounds are done and whose other worker has a
    /// vmm built ahead: the switch, then the machine runs there, or on here
    /// when the switch is called off.
    pub(super) async fn move_straight(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        rounds: super::Rounds,
        built: Option<vmm::AsBuilt>,
    ) -> anyhow::Result<()> {
        let super::Rounds {
            left,
            disks,
            reader,
            carrying,
            ended,
            ..
        } = rounds;
        let carrying = match carrying {
            Some(carrying) => carrying,
            None => self.carrying_ahead(id, wanted, to).await,
        };
        let still = Instant::now();
        let mut window = Some(self.window_opens());
        self.progress(id, to, crate::progress::Step::SwitchingOver);
        tracing::info!(%id, %to, "moving the machine: it is held still for the switch, with no point");
        match self
            .switch_over(
                id,
                wanted,
                to,
                still,
                left,
                built,
                disks,
                carrying,
                reader,
                ended,
                &mut window,
            )
            .await
        {
            Switched::Agreed(took) => {
                self.progress(
                    id,
                    to,
                    crate::progress::Step::Done {
                        held_still_ms: u64::try_from(took.held.as_millis()).unwrap_or(u64::MAX),
                    },
                );
                tracing::info!(
                    %id,
                    %to,
                    held_ms = took.held.as_millis(),
                    saved_ms = took.saved.as_millis(),
                    last_ms = took.last.as_millis(),
                    released_ms = took.released.as_millis(),
                    handed_ms = took.handed.as_millis(),
                    agreed_ms = took.agreed.as_millis(),
                    "the machine moved and runs there"
                );
            }
            Switched::CalledOff(why) => {
                let why = format!("{why:#}");
                tracing::warn!(%id, %to, held_ms = still.elapsed().as_millis(), "the move is called off: {why}");
                let volumes: Vec<VolumeName> = wanted
                    .disks
                    .iter()
                    .map(|disk| disk.volume.clone())
                    .collect();
                let unknown = self.parts.link.heard.read(|heard| heard.release_unknown);
                if !volumes.is_empty()
                    && !unknown
                    && let Err(error) = self.resume_disks(&volumes).await
                {
                    tracing::error!(%id, %to, "the disks let go for the switch are not taken back: {error:#}");
                }
                self.stay(id, wanted, to, &why, None).await;
            }
        }
        Ok(())
    }

    /// The switch of `id` to `to`, after rounds that left `left` to send:
    /// `built` is how its vmm had it built when `to` was asked to expect it.
    #[expect(clippy::too_many_arguments, reason = "the steps of one switch")]
    pub(super) async fn switch_over(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        still: Instant,
        left: Vec<straight::Run>,
        built: Option<vmm::AsBuilt>,
        disks: Option<disks::DisksTold>,
        carrying: redirect::Carrying,
        reader: Option<super::KeptReader>,
        ended: Option<Instant>,
        window: &mut Option<durable::Window>,
    ) -> Switched {
        let at_most = wanted.held_still_at_most.unwrap_or(self.still_at_most);
        let ready = match self
            .ready_to_switch(
                id, wanted, to, still, at_most, left, built, disks, carrying, reader, ended,
            )
            .await
        {
            Ok(ready) => ready,
            Err(error) => return Switched::CalledOff(error),
        };
        let left: Vec<(VolumeName, crate::state::LiveLeft)> = ready
            .released
            .iter()
            .map(|released| {
                (
                    released.volume.clone(),
                    crate::state::LiveLeft {
                        layer: released.live.clone(),
                        end: released.end,
                        sequence: released.sequence,
                    },
                )
            })
            .collect();
        self.give_back_unnamed(id, &ready.released);
        let switch = Switch {
            machine: id.clone(),
            from: self.node(),
            to: to.clone(),
            volumes: ready.released,
        };
        let proposed = self.parts.cluster.switch(switch, still + at_most).await;
        let at = match proposed {
            Ok(at) => at,
            Err(crate::cluster::Unswitched::NotProposed(why)) => {
                return Switched::CalledOff(anyhow!(
                    "the switch was not proposed within the {} s a moving machine may be held still: {why}",
                    at_most.as_secs_f64()
                ));
            }
            Err(crate::cluster::Unswitched::Refused(why)) => {
                match self.settle_refused(id, to, &why).await {
                    Settled::Here => {
                        return Switched::CalledOff(anyhow!(
                            "the cluster refused the switch: {why}"
                        ));
                    }
                    Settled::Gone => {
                        return Switched::CalledOff(anyhow!(
                            "the cluster refused the switch and no longer has the machine: {why}"
                        ));
                    }
                    Settled::There => {
                        tracing::info!(%id, %to, "the switch was refused when proposed, and the cluster has the machine on the other worker: it was agreed");
                        self.parts.cluster.position()
                    }
                }
            }
        };
        let agreed = still.elapsed();
        tracing::info!(%id, %to, at, agreed_us = agreed.as_micros(), "the move's switch is agreed: the machine is the other worker's");
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            entry.left = left;
        }
        self.keep_held(durable::Keeping::InHeldStill);
        let ran = self.tell_run(id, to, at).await;
        let held = still.elapsed();
        if ran.is_some() && carrying == redirect::Carrying::Ahead {
            self.shared.catch_up(id, wanted, to).await;
        }
        if let Some(window) = window.take() {
            window.end();
        }
        let still_us = ran
            .and_then(|ran| ran.ran_ago_us)
            .map(|ago| super::still_for(held, ago));
        tracing::info!(
            %id,
            %to,
            paused_saved_us = ready.saved.as_micros(),
            last_us = ready.last.saturating_sub(ready.saved).as_micros(),
            released_us = ready.released_at.saturating_sub(ready.saved).as_micros(),
            handed_us = ready.handed.saturating_sub(ready.last.max(ready.released_at)).as_micros(),
            agreed_us = agreed.saturating_sub(ready.handed).as_micros(),
            run_us = held.saturating_sub(agreed).as_micros(),
            ran_us = ?ran.map(|ran| ran.ran_us),
            held_us = held.as_micros(),
            still_us,
            end_to_pause_us = ?ready.end_to_pause.map(|took| took.as_micros()),
            "the move's switch, step by step"
        );
        // What read the last is let go of only now, the hold over and the
        // machine run there: undoing a mapping of a large machine takes
        // long, and delays only what this worker gives up of it below.
        let let_go = Instant::now();
        module_calls::let_go(ready.reader).await;
        tracing::info!(%id, %to, took_us = let_go.elapsed().as_micros(), "what read the moved machine's memory is let go of, after its hold");
        if ran.is_some() {
            self.shared
                .switched(held.saturating_sub(ready.last.saturating_sub(ready.saved)));
        }
        let volumes: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        // Brought back while it was told to run there: its disks and memory are
        // this worker's again, kept for the pass to take back and run on.
        let back = ran.is_none() && !self.on_there(id, to);
        if ran.is_some() {
            if let Some(entry) = lock(&self.held).0.get_mut(id) {
                entry.volumes.clear();
                entry.left.clear();
            }
            self.keep_held(durable::Keeping::Synced);
            if let Err(error) = self.give_up_disks(&volumes).await {
                tracing::warn!(%id, %to, "the disks the machine took with it are not given up here yet: {error:#}");
            }
        } else if !back {
            // Kept, not given up: a released live layer takes no write here
            // until it is taken back, so the other worker stays its one writer.
            tracing::info!(%id, %to, disks = volumes.len(), "{to} has not said it runs the machine: its disks stay let go here, never written, until {to} says it runs it (then they are given up) or it is brought back (then they are taken back as they were let go)");
        }
        if ran.is_some()
            && let Some(still) = self.still.as_mut()
        {
            still.ran_there();
        }
        self.drop_move_peer(id);
        if back {
            if let Some(running) = self.running.as_mut() {
                running.phase = Phase::Paused;
            }
            crate::waiting::over(id, crate::waiting::Source::Moved);
            tracing::info!(%id, %to, "the machine was brought back from {to}, which did not run it: its disks and packets are taken back here and it goes on as it is wanted");
        } else if ran.is_none() {
            if let Some(running) = self.running.as_mut() {
                running.phase = Phase::Paused;
            }
            let why = format!(
                "it did not say so within {} s of the switch",
                MOVING_ON.as_secs()
            );
            tracing::warn!(%id, %to, "the machine moved and {to} has not run it: it is kept here held still, as its still copy, until {to} says it runs");
            crate::waiting::says(
                id,
                crate::waiting::Source::Moved,
                super::not_run_there(to, &why),
            );
        } else if let Err(error) = self.give_up_machine(id, Leaving::Leaves).await {
            tracing::warn!(%id, %to, "what this worker had of the machine that moved is not given up yet: {error:#}");
        }
        Switched::Agreed(Took {
            saved: ready.saved,
            last: ready.last,
            released: ready.released_at,
            handed: ready.handed,
            agreed,
            held,
        })
    }

    /// Carries `id`'s connections to `to` ahead of its hold, and says how
    /// they go: ahead, or at its hold when they cannot be carried now.
    pub(super) async fn carrying_ahead(
        &self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
    ) -> redirect::Carrying {
        match self.shared.carry_ahead(id, wanted, to).await {
            Ok(Some(_)) => redirect::Carrying::Ahead,
            Ok(None) => redirect::Carrying::AtTheHold,
            Err(error) => {
                tracing::warn!(%id, %to, "the machine's connections are not carried ahead; they go at its hold: {error:#}");
                redirect::Carrying::AtTheHold
            }
        }
    }

    /// Everything of the switch up to the change: the machine held still,
    /// its state taken and sent with the last of its memory, its disks let
    /// go as they are, its connections and packets handed to `to`.
    #[expect(clippy::too_many_arguments, reason = "the steps of one switch")]
    async fn ready_to_switch(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        still: Instant,
        at_most: Duration,
        left: Vec<straight::Run>,
        built: Option<vmm::AsBuilt>,
        disks: Option<disks::DisksTold>,
        carrying: redirect::Carrying,
        reader: Option<super::KeptReader>,
        ended: Option<Instant>,
    ) -> anyhow::Result<Ready> {
        let remaining = || at_most.saturating_sub(still.elapsed());
        let peers = self.move_clients_of(id, to);
        if peers.is_empty() {
            bail!("{to} cannot be reached for the switch");
        }
        let held = lock(&self.held)
            .0
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow!("it has no memory on this worker"))?;
        let volumes: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        if self.still.is_none() {
            self.still = Some(self.shared.gate.hold(id)?);
        }
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
        let end_to_pause = ended.map(|ended| ended.elapsed());
        if running.phase == Phase::Running {
            running
                .orders
                .pause(vmm::PauseRequest {})
                .await
                .map_err(refused("pause"))?;
        }
        self.unslow(id).await;
        self.shared
            .redirect(id, wanted, to, still + at_most, carrying)
            .await?;
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
        let state = running
            .orders
            .save(vmm::SaveRequest {})
            .await
            .map_err(refused("save"))?
            .into_inner();
        let saved = still.elapsed();
        let (now_built, lost) = self.as_built_and_lost().await;
        if !lost.is_empty() {
            bail!(
                "its vmm cannot stop the queues of {} or have them back from the storage server; it runs on here, and the move can be tried again",
                lost.join(", ")
            );
        }
        if now_built != built {
            bail!(
                "its vmm here has it built otherwise than when {to} was asked to expect it; it runs on here, and the move can be tried again"
            );
        }
        drop(disks);
        for volume in &volumes {
            self.parts.link.order(Order::Release(volume.clone()));
        }
        let memory = self.parts.memory.clone();
        let carried: u64 = left.iter().map(|run| run.len).sum();
        let regions: Vec<module_calls::Placed> = held
            .regions
            .iter()
            .map(|region| (region.name.clone(), region.at, region.size))
            .collect();
        let fresh = module_calls::written(&memory, regions.clone())
            .await
            .context("the host module does not say what the machine wrote last")?;
        let written: u64 = fresh.iter().map(|run| run.len).sum();
        let mut runs = left;
        runs.extend(fresh);
        // The rounds' reader reads the last only while the machine's regions
        // are those it was made for; otherwise it is let go of and the last
        // gets a reader of its own, as before the rounds kept theirs.
        let kept = match reader {
            Some(kept) if kept.regions == regions => Some(kept.reader),
            Some(kept) => {
                tracing::info!(%id, %to, made_for = kept.regions.len(), now = regions.len(), "the machine's regions are not those its rounds' reader was made for: the last is read through a reader of its own");
                module_calls::let_go(kept.reader).await;
                None
            }
            None => None,
        };
        let reader = match kept {
            Some(reader) => reader,
            None => {
                module_calls::reading(&memory, memory_name(id), regions, module_calls::For::Last)
                    .await
                    .context("the machine's memory cannot be read to be sent")?
            }
        };
        tracing::info!(%id, %to, carried_bytes = carried, written_bytes = written, "the last carries what the rounds left and what was written since");
        let pages = reader.share();
        let sending = async {
            let sent = tokio::time::timeout(
                remaining(),
                straight::send_last(
                    &peers,
                    pages,
                    straight::units(&runs),
                    &id.0,
                    state.bytes,
                    self.takes(to),
                    &self.attempt,
                    self.again,
                ),
            )
            .await;
            (sent, still.elapsed())
        };
        let releasing = async {
            let released = self
                .until_heard(
                    remaining(),
                    "its disks to be let go as they are",
                    |order| matches!(order, Order::Release(volume) if volumes.contains(volume)),
                    |heard| {
                        volumes
                            .iter()
                            .all(|volume| heard.released.contains_key(volume))
                    },
                )
                .await;
            let released_at = still.elapsed();
            let handed = match released {
                Ok(()) => {
                    let released: Vec<Released> = self.parts.link.heard.read(|heard| {
                        volumes
                            .iter()
                            .filter_map(|volume| heard.released.get(volume).cloned())
                            .collect()
                    });
                    tokio::time::timeout(remaining(), self.hand_disks(id, to, &released))
                        .await
                        .map_err(|_| {
                            anyhow!(
                                "{to} did not read the disks up to where they were let go within the {} s it may be held still",
                                at_most.as_secs_f64()
                            )
                        })
                        .and_then(|handed| handed)
                        .map(|()| Handing::Handed)
                }
                Err(error) => Ok(Handing::NotReleased(error)),
            };
            (handed, released_at, still.elapsed())
        };
        let ((sent, last), (handed, released_at, disks_handed)) = tokio::join!(sending, releasing);
        if let Handing::NotReleased(error) = handed? {
            let unknown = self.parts.link.heard.read(|heard| {
                heard.release_unknown
                    && volumes
                        .iter()
                        .all(|volume| !heard.released.contains_key(volume))
            });
            if unknown && !volumes.is_empty() {
                self.cannot_release.store(true, Ordering::Relaxed);
                tracing::warn!(%id, %to, "this worker's storage server let none of the machine's disks go as they are: moves away from this worker switch through a point from now on");
            }
            return Err(error.context("its disks were not let go as they are in time"));
        }
        let (sent, ready_us) = sent.map_err(|_| {
            anyhow!(
                "{to} did not take the last of the machine within the {} s it may be held still",
                at_most.as_secs_f64()
            )
        })??;
        tracing::info!(%id, %to, last_bytes = sent.data, last_zero_bytes = sent.zeros, ready_us, "the last of the machine is on the other worker");
        tracing::info!(%id, %to, disks_handed_us = disks_handed.saturating_sub(released_at).as_micros(), "its disks were read there up to where they were let go");
        let released: Vec<Released> = self.parts.link.heard.read(|heard| {
            volumes
                .iter()
                .filter_map(|volume| heard.released.get(volume).cloned())
                .collect()
        });
        if released.len() != volumes.len() {
            bail!("not every disk of the machine was let go as it is");
        }
        tokio::time::timeout(
            remaining(),
            self.send_ahead(id, wanted, to, &[], &[], &PointId::from("")),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "{to} did not take the machine's connections within the {} s it may be held still",
                at_most.as_secs_f64()
            )
        })??;
        let handed = still.elapsed();
        if handed >= at_most {
            bail!(
                "it would be held still longer than the {} s a moving machine may be: its state and last took {:.3} s, its disks {:.3} s",
                at_most.as_secs_f64(),
                last.as_secs_f64(),
                released_at.as_secs_f64()
            );
        }
        Ok(Ready {
            released,
            saved,
            last,
            released_at,
            handed,
            end_to_pause,
            reader,
        })
    }

    /// Gives back, for each disk `released` lets go as it is, every place the
    /// cluster holds by this worker for its live layer that the storage
    /// server does not name and whose grant this worker is not making: a
    /// released layer takes no place and gives none back until it is resumed,
    /// so nothing here writes them, and the switch, which follows once every
    /// report before it is decided, finds held exactly the places it names.
    fn give_back_unnamed(&self, id: &MachineId, released: &[Released]) {
        for released in released {
            let unnamed = self.parts.cluster.unnamed(&released.live, &released.held);
            if unnamed.is_empty() {
                continue;
            }
            tracing::warn!(%id, volume = %released.volume, layer = %released.live, places = ?unnamed, "places held by this worker for the live layer that its storage server does not name are given back before the switch");
            self.parts.cluster.register(Change::GivenBack {
                layer: crate::state::AnyLayer::Disk(released.live.clone()),
                segments: unnamed,
                by: self.node(),
            });
        }
    }

    /// Tells `to` that the switch is agreed at `at`, again until it answers
    /// that the machine runs or [`MOVING_ON`] has passed: in microseconds it
    /// took there, when it answered.
    /// Where a machine whose proposed switch was refused is, settled before
    /// anything is undone: the move's call-off is agreed first, so that no
    /// copy of the same switch still on its way can be agreed after it, then
    /// the view says whether the machine is still here, or on `to` (an
    /// earlier copy of the switch was agreed). While control does not agree
    /// the call-off, the machine stays held still and the call-off is asked
    /// again, said at most once a second.
    async fn settle_refused(&mut self, id: &MachineId, to: &NodeName, why: &str) -> Settled {
        let mut gap = Duration::from_millis(20);
        let mut said = Instant::now() - Duration::from_secs(1);
        loop {
            let (stayed, placement) = self
                .parts
                .cluster
                .decide_placing(
                    Change::Stayed {
                        machine: id.clone(),
                        why: format!("the cluster refused its switch: {why}"),
                        doing: Doing::Move,
                        point: None,
                    },
                    id,
                )
                .await;
            let refused = match (stayed, placement) {
                (_, Some(Placement::Gone)) => {
                    tracing::warn!(%id, %to, "its switch was refused and the machine is gone from the cluster: nothing of it runs on here");
                    crate::waiting::over(id, crate::waiting::Source::Moved);
                    return Settled::Gone;
                }
                (Ok(()), Some(Placement::On { on, .. })) => {
                    crate::waiting::over(id, crate::waiting::Source::Moved);
                    return match on.as_ref() == Some(to) {
                        true => Settled::There,
                        false => Settled::Here,
                    };
                }
                (Ok(()), None) => String::from(
                    "the cluster agreed it and this worker, held up, does not know where the cluster has the machine",
                ),
                (Err(refused), _) => refused,
            };
            if said.elapsed() >= Duration::from_secs(1) {
                said = Instant::now();
                tracing::warn!(%id, %to, "its switch was refused and its call-off is not settled yet; it stays held still until it is: {refused}");
                crate::waiting::says(
                    id,
                    crate::waiting::Source::Moved,
                    format!("held still for a move to {to}: control does not answer ({refused})"),
                );
            }
            tokio::time::sleep(gap).await;
            gap = (gap * 2).min(Duration::from_secs(1));
        }
    }

    /// Whether this worker's view has `id` on `to`; taken as so while this
    /// worker is held up, whose view stays where it was.
    pub(super) fn on_there(&self, id: &MachineId, to: &NodeName) -> bool {
        self.parts.cluster.held().is_some()
            || self
                .parts
                .cluster
                .state()
                .machines
                .get(id)
                .is_some_and(|machine| machine.on.as_ref() == Some(to))
    }

    /// Asks the cluster to have `id` back from `to`, where it is on its way and
    /// does not run: only for a machine not wanted stopped, and only once `to`
    /// has said it does not run it (a promise it keeps); never while `to`
    /// cannot tell.
    pub(super) async fn ask_back(&mut self, id: &MachineId, to: &NodeName) -> Back {
        if self.wanted_stopped(id) {
            tracing::info!(%id, %to, "the machine is wanted stopped: it is nobody's to bring back");
            return Back::Unasked(String::from("it is wanted stopped"));
        }
        ask_back(self.parts.cluster.as_ref(), id, to).await
    }

    /// Whether the cluster wants `id` stopped now, or has it no more.
    fn wanted_stopped(&self, id: &MachineId) -> bool {
        self.parts
            .cluster
            .state()
            .machines
            .get(id)
            .is_none_or(|machine| machine.wanted == Phase::Stopped)
    }

    /// Sends the machine held still here, whole, to `to` once more, as the
    /// worker it moved to lost what was sent (it started again after the
    /// last came): under a fresh attempt, every page it holds in one round,
    /// then its state saved anew in a last; nothing new is agreed.
    pub(super) async fn send_again(
        &mut self,
        id: &MachineId,
        to: &NodeName,
        why: &str,
    ) -> anyhow::Result<()> {
        if self.wanted_stopped(id) {
            anyhow::bail!("it is wanted stopped: it is not sent again");
        }
        if !self.on_there(id, to) {
            anyhow::bail!(
                "the cluster no longer has it on {to} (it was brought back): it is not sent again"
            );
        }
        crate::waiting::says(
            id,
            crate::waiting::Source::Moved,
            format!("it is sent again to {to}, which lost what was sent ({why})"),
        );
        let started = Instant::now();
        // The switch let go of the machine's regions in the cluster's state;
        // the worker it moved to makes its regions for the pages from them.
        let regions: Vec<crate::state::Region> = lock(&self.held)
            .0
            .get(id)
            .map(|held| held.regions.iter().map(super::HeldRegion::region).collect())
            .unwrap_or_default();
        if !regions.is_empty() {
            self.parts
                .cluster
                .decide(crate::state::Change::Regions {
                    machine: id.clone(),
                    regions,
                })
                .await
                .map_err(|why| anyhow!("its regions are not told to the cluster again: {why}"))?;
        }
        self.attempt = fresh(&id.0);
        self.again = 0;
        let mut peer = self
            .parts
            .cluster
            .peer(to)
            .ok_or_else(|| anyhow!("no client reaches {to}"))?;
        let answer = tokio::time::timeout(
            EXPECTING,
            peer.expect(crate::proto::ExpectRequest {
                assets: false,
                machine: id.0.clone(),
                from: self.shared.node().0,
                built: None,
                attempt: self.attempt.clone(),
            }),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "{to} did not say within {} s that it expects it again",
                EXPECTING.as_secs()
            )
        })?
        .map_err(|status| anyhow!("{to} does not expect it again: {}", status.message()))?
        .into_inner();
        lock(&self.takes).insert(
            to.clone(),
            straight::Takes {
                runs: answer.runs,
                parts: answer.parts,
            },
        );
        let peers = self.move_clients(peer, to);
        self.keep_move_peer(id, peers.clone());
        let held = lock(&self.held)
            .0
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow!("it has no memory on this worker"))?;
        let state = self.parts.cluster.state();
        let memory = self.parts.memory.clone();
        let mut layers = Vec::new();
        let mut over = Vec::new();
        for region in &held.regions {
            layers.push((region.own.clone(), region.at));
            for layer in &region.under {
                if state.memory.get(layer).is_some_and(|found| found.whole) {
                    continue;
                }
                over.push(layer.0.clone());
                layers.push((layer.clone(), region.at));
            }
        }
        let mut runs = module_calls::holding(&memory, layers).await?;
        runs.extend(super::unsure_whole(id, &held.regions));
        let regions: Vec<module_calls::Placed> = held
            .regions
            .iter()
            .map(|region| (region.name.clone(), region.at, region.size))
            .collect();
        let reader =
            module_calls::reading(&memory, memory_name(id), regions, module_calls::For::Rounds)
                .await?;
        let units = straight::units(&runs);
        let bytes: u64 = units.iter().map(|unit| unit.len).sum();
        let sent = straight::send_round(
            &peers,
            reader.share(),
            units,
            &id.0,
            0,
            &over.join(","),
            self.takes(to).runs,
            &self.attempt,
            0,
        )
        .await
        .context("its pages did not reach the worker it moved to again")?;
        if self.wanted_stopped(id) {
            anyhow::bail!("it is wanted stopped: its state is not sent again");
        }
        if !self.on_there(id, to) {
            anyhow::bail!(
                "the cluster no longer has it on {to} (it was brought back): its state is not sent again"
            );
        }
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("it has no vmm on this worker"))?;
        let saved = running
            .orders
            .save(vmm::SaveRequest {})
            .await
            .map_err(refused("save"))?
            .into_inner();
        let sent_last = straight::send_last(
            &peers,
            reader.share(),
            Vec::new(),
            &id.0,
            saved.bytes,
            self.takes(to),
            &self.attempt,
            0,
        )
        .await;
        module_calls::let_go(reader).await;
        sent_last.context("its state did not reach the worker it moved to again")?;
        tracing::info!(%id, %to, bytes, sent_bytes = sent.data, took_ms = started.elapsed().as_millis(), "the machine was sent again, whole, to the worker it moved to, which lost what was sent");
        crate::waiting::says(
            id,
            crate::waiting::Source::Moved,
            super::not_run_there(to, "it was sent again and is asked to run it"),
        );
        Ok(())
    }

    async fn tell_run(
        &mut self,
        id: &MachineId,
        to: &NodeName,
        at: u64,
    ) -> Option<crate::peers::Ran> {
        let since = Instant::now();
        let mut gap = Duration::from_millis(50);
        let mut sent_again = 0;
        let mut asked_back = false;
        let mut back_tries = 0;
        let mut back_next = since + super::BACK_AFTER;
        loop {
            if self.wanted_stopped(id) {
                tracing::info!(%id, %to, "the machine is wanted stopped: it is no longer told to run there");
                return None;
            }
            if !self.on_there(id, to) {
                tracing::info!(%id, %to, "the cluster no longer has the machine on the worker it moved to (it was brought back): it is no longer told to run there");
                return None;
            }
            let Some(mut peer) = self.parts.cluster.peer(to) else {
                tracing::warn!(%id, %to, "the worker the machine moved to cannot be told to run it");
                return None;
            };
            let told = tokio::time::timeout(
                TELLING_RUN,
                peer.run(crate::proto::RunRequest {
                    machine: id.0.clone(),
                    at,
                    sends_again: true,
                }),
            )
            .await;
            match told {
                Ok(Ok(answer)) => {
                    let answer = answer.into_inner();
                    return Some(crate::peers::Ran {
                        ran_us: answer.ran_us,
                        ran_ago_us: answer.ran_ago_us,
                    });
                }
                Ok(Err(status))
                    if status.code() == tonic::Code::NotFound
                        && sent_again < SENT_AGAIN_AT_MOST
                        && !asked_back =>
                {
                    sent_again += 1;
                    match self.send_again(id, to, status.message()).await {
                        Ok(()) => continue,
                        Err(error) => {
                            tracing::warn!(%id, %to, "the machine is not sent again; it is kept held still here: {error:#}");
                        }
                    }
                }
                Ok(Err(status)) if Instant::now() >= back_next => {
                    tracing::warn!(%id, %to, "the worker the machine moved to does not run it ({}): the machine is asked back", status.message());
                    let back = self.ask_back(id, to).await;
                    asked_back |= back.asked();
                    back_tries += 1;
                    match back.again() {
                        None if back == Back::Brought => return None,
                        None => back_next = Instant::now() + MOVING_ON,
                        Some(why) => {
                            let again = back_again(back_tries);
                            back_next = Instant::now() + again;
                            crate::waiting::says(
                                id,
                                crate::waiting::Source::Moved,
                                waits_to_ask_back(to, back_tries, why, again),
                            );
                        }
                    }
                }
                Ok(Err(status)) if since.elapsed() < MOVING_ON => {
                    tracing::warn!(%id, %to, "the worker the machine moved to does not run it yet; it is told again: {}", status.message());
                }
                Err(_) if since.elapsed() < MOVING_ON => {
                    tracing::warn!(%id, %to, "the worker the machine moved to did not answer within {} s; it is told again", TELLING_RUN.as_secs());
                }
                Ok(Err(status)) => {
                    tracing::warn!(%id, %to, "the worker the machine moved to did not run it within {} s: {}", MOVING_ON.as_secs(), status.message());
                    return None;
                }
                Err(_) => {
                    tracing::warn!(%id, %to, "the worker the machine moved to did not answer within {} s", MOVING_ON.as_secs());
                    return None;
                }
            }
            tokio::time::sleep(gap).await;
            gap = (gap * 2).min(Duration::from_secs(2));
        }
    }
}

/// What came of asking the cluster to have a machine back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Back {
    /// The cluster has it on this worker again.
    Brought,
    /// The worker it moved to runs it, or holds it paused.
    RunsThere,
    /// Asked of the cluster, which did not bring it back for another reason
    /// or did not say: asked again later.
    Failed(String),
    /// Not asked of the cluster: its rules know no bringing back yet, this
    /// worker is held up, or the other worker cannot say whether it runs it.
    /// Asked again later, the rules looked at again each time.
    Unasked(String),
}

impl Back {
    /// Whether the cluster was asked: from then on nothing is sent again.
    pub(super) fn asked(&self) -> bool {
        matches!(self, Self::Brought | Self::RunsThere | Self::Failed(_))
    }

    /// Why it is to be asked again, if it is.
    pub(super) fn again(&self) -> Option<&str> {
        match self {
            Self::Failed(why) | Self::Unasked(why) => Some(why),
            Self::Brought | Self::RunsThere => None,
        }
    }
}

/// How long after the `tries`-th asking a machine is asked back again.
pub(super) fn back_again(tries: u32) -> Duration {
    super::BACK_AFTER
        .saturating_mul(2_u32.saturating_pow(tries.min(8)))
        .min(Duration::from_secs(60))
}

/// Asks `to` whether it runs `id`, and only when it says it does not (which
/// it then keeps to), asks the cluster to have the machine back: never under
/// rules that know no bringing back, and never while this worker is held up
/// (its view is not to be acted on).
pub(super) async fn ask_back<C: Cluster>(cluster: &C, id: &MachineId, to: &NodeName) -> Back {
    if let Some(why) = cluster.held() {
        return Back::Unasked(format!(
            "this worker is held up and decides nothing from its view: {why}"
        ));
    }
    match cluster.runs_there(to, id).await {
        Some(false) => {}
        Some(true) => {
            tracing::info!(%id, %to, "the worker the machine moved to says it runs it: it is not asked back");
            return Back::RunsThere;
        }
        None => {
            tracing::warn!(%id, %to, "the worker the machine moved to cannot say whether it runs it: it is not brought back now; it stays held still here");
            return Back::Unasked(format!("{to} cannot say whether it runs the machine"));
        }
    }
    match cluster.bring_back(id, to).await {
        Ok(()) => {
            tracing::info!(%id, %to, "the cluster has the machine back here: it runs on here as it is wanted");
            Back::Brought
        }
        Err(crate::cluster::Unbrought::RunsThere) => {
            tracing::info!(%id, %to, "the cluster did not bring the machine back: the worker it moved to runs it");
            Back::RunsThere
        }
        Err(crate::cluster::Unbrought::NotArriving) => Back::Failed(String::from(
            "the machine is no longer on its way between the two workers",
        )),
        Err(crate::cluster::Unbrought::Refused(why)) => {
            tracing::warn!(%id, %to, "the cluster did not bring the machine back: {why}");
            Back::Failed(why)
        }
    }
}

/// What the machine says while it waits to be asked back again.
pub(super) fn waits_to_ask_back(to: &NodeName, tries: u32, why: &str, again: Duration) -> String {
    format!(
        "held still: it moved to {to}, which has not run it; asked back {tries} times ({why}): asked again in {} s",
        again.as_secs()
    )
}
