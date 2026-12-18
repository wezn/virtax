//! A switch cut short: a machine this worker holds paused, which the cluster
//! still has here and moving to another worker, as a worker whose program
//! stopped between the switch's pause and its agreement leaves it. Its disks
//! may have been let go as they are and its packets sent to the other worker;
//! both are taken back before the machine runs on here.

use super::redirect::Toward;
use super::{Cluster, Hand, Processes};
use crate::cluster::Placement;
use crate::names::*;
use crate::state::{Change, Doing, Machine};

impl<C: Cluster, P: Processes> Hand<C, P> {
    /// Whether `id`, paused here, is the machine of a switch cut short: the
    /// storage server says one of its disks is let go as it is, or it is
    /// wanted running and the cluster has it moving elsewhere. A machine
    /// wanted paused that moves is paused by its owner, not by a switch, and
    /// moves as any machine does.
    pub(super) fn half_switched(&self, id: &MachineId, wanted: &Machine) -> bool {
        let _ = id;
        let node = self.node();
        let moving_away = wanted.moving.as_ref().is_some_and(|to| *to != node);
        let released = self.parts.link.heard.read(|heard| {
            wanted
                .disks
                .iter()
                .any(|disk| heard.released.contains_key(&disk.volume))
        });
        released || (moving_away && wanted.wanted == crate::state::Phase::Running)
    }

    /// Undoes what a switch cut short left: first settles in the cluster
    /// whether the switch was agreed, by having it agree that the move is
    /// called off; then exactly one of the two is in its log first. A switch
    /// the stopped program had already handed to the leader is either before
    /// it, and the machine is on another worker now: the still copy, nothing
    /// is undone, false; or after it, and is refused, since the machine moves
    /// nowhere any more. Then every disk of the machine is taken back as it
    /// was let go (a Release still under way included; a disk never let go
    /// is unchanged), each net's packets come here again, and the other
    /// worker is told to forget it: true, and it may run on here.
    pub(super) async fn undo_half_switch(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<bool> {
        let (stayed, placement) = self
            .parts
            .cluster
            .decide_placing(
                Change::Stayed {
                    machine: id.clone(),
                    why: String::from("a move of it was cut short: it is taken back here"),
                    doing: Doing::Move,
                    point: None,
                },
                id,
            )
            .await;
        if let Err(refused) = &stayed {
            tracing::info!(%id, "the cluster did not take the move's call-off: {refused}; where it has the machine now decides");
        }
        let node = self.node();
        let Some(placement) = placement else {
            anyhow::bail!(
                "this worker cannot follow the cluster and was not told where the cluster has it: nothing is taken back"
            );
        };
        let (on, moving) = match placement {
            Placement::On { on, moving } => (on, moving.filter(|to| *to != node)),
            Placement::Gone => (None, None),
        };
        if on.as_ref() == Some(&node)
            && let Some(to) = moving
        {
            anyhow::bail!(
                "the cluster still has it moving to {to}: its move's call-off is not agreed yet, so nothing is taken back"
            );
        }
        if on.as_ref() != Some(&node) {
            tracing::info!(%id, on = ?on, "a machine paused here whose switch was cut short is on another worker now: it is the still copy, and nothing is taken back");
            return Ok(false);
        }
        let disks: Vec<VolumeName> = wanted
            .disks
            .iter()
            .map(|disk| disk.volume.clone())
            .collect();
        if !disks.is_empty() {
            self.resume_disks(&disks).await?;
        }
        for (tap, address, scope) in self.nets_of(id, wanted) {
            if let Err(error) = self.point(id, scope, address, &Toward::Tap(tap)) {
                tracing::warn!(%id, %address, "the net's packets do not come here again: {error:#}");
            }
        }
        if let Some(to) = wanted.moving.clone().filter(|to| *to != node)
            && let Some(mut peer) = self.parts.cluster.peer(&to)
        {
            let (id, from) = (id.clone(), node.clone());
            tokio::spawn(async move {
                let forgotten = peer
                    .forget(crate::proto::ForgetRequest {
                        machine: id.0.clone(),
                        from: from.0,
                        ..Default::default()
                    })
                    .await;
                if let Err(status) = forgotten {
                    tracing::warn!(%id, %to, "the worker its move was going to did not forget it: {}", status.message());
                }
            });
        }
        crate::waiting::over(id, crate::waiting::Source::Moved);
        tracing::info!(%id, disks = disks.len(), "a switch cut short is undone: its disks are taken back and its packets come here; it runs on here");
        Ok(true)
    }
}
