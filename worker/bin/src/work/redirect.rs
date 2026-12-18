//! A moving machine's packets go to the worker it moves to from the moment
//! it is held still: that worker takes them first and keeps them on the
//! taps it holds for the machine, then this worker sends the machine's
//! packets there. Nothing sent to the machine during the switch is left on
//! this worker's tap, where it would be lost when this worker's vmm ends.

use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};

use super::{Cluster, LEFT_BEHIND, Processes, Shared, lock};
use crate::names::*;
use crate::state::Machine;

/// How long the worker a machine moves to may take to take its packets.
const REDIRECTING: Duration = Duration::from_secs(2);

/// How long the worker a machine moves to may take to carry its connections
/// while the machine still runs.
const CARRYING: Duration = Duration::from_secs(5);

/// Whether a move's connections go at its hold, with the flip, or went
/// ahead of it while the machine ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Carrying {
    AtTheHold,
    Ahead,
}

/// How many frames each queue of a coming machine's tap holds unread before
/// it drops what arrives: about 100 ms of 1,500-byte frames at line rate,
/// and 15 MB of frames a queue at most.
pub(super) const COMING_QUEUE: u32 = 10_000;

/// Where this worker sends the packets of one of a machine's nets.
pub(super) enum Toward {
    /// Into the tap of this name, here.
    Tap(String),
    /// To the worker the machine moves to.
    Worker(NodeName),
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Sends the packets of `id`, held still here, to `to` from now on: `to`
    /// first carries its connections and takes its packets onto the taps it
    /// holds for it, then this worker sends them there. A `to` of a build
    /// without this call takes them at the hand-over, as before.
    pub(super) async fn redirect(
        &self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        by: Instant,
        carrying: Carrying,
    ) -> anyhow::Result<()> {
        let started = Instant::now();
        let within = REDIRECTING.min(by.saturating_duration_since(started));
        if within.is_zero() {
            bail!("the machine may not be held still long enough for {to} to take its packets");
        }
        let nets = self.nets_of(id, wanted);
        let Some(mut peer) = self.parts.cluster.peer(to) else {
            return Ok(());
        };
        let connections = match carrying {
            Carrying::AtTheHold => self.connections_on(&nets)?,
            Carrying::Ahead => None,
        };
        let flows = connections.as_ref().map_or(0, |connections| {
            connections.public.len() + connections.outside.len()
        });
        let asked = tokio::time::timeout(
            within,
            peer.redirect(crate::proto::RedirectRequest {
                machine: id.0.clone(),
                from: self.node().0,
                connections,
                left_behind_ms: u64::try_from(LEFT_BEHIND.as_millis()).unwrap_or(u64::MAX),
            }),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "{to} did not take the machine's packets within the {} ms the machine may still be held still",
                within.as_millis()
            )
        })?;
        let taken_us = match asked {
            Ok(answer) => answer.into_inner().redirected_us,
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::info!(%id, %to, "the worker it moves to takes its packets at the hand-over, as its build does");
                return Ok(());
            }
            Err(status) => bail!(
                "{to} did not take the machine's packets: {}",
                status.message()
            ),
        };
        let told = started.elapsed();
        for (_, address, scope) in &nets {
            self.point(id, *scope, *address, &Toward::Worker(to.clone()))
                .with_context(|| format!("its packets are not sent on to {to}"))?;
        }
        lock(&self.redirected).insert(id.clone());
        tracing::info!(
            %id,
            %to,
            redirect_us = started.elapsed().as_micros(),
            told_us = told.as_micros(),
            taken_us,
            flows,
            carried_ahead = carrying == Carrying::Ahead,
            nets = nets.len(),
            "the machine's packets go to the worker it moves to from now on, as it is held still"
        );
        Ok(())
    }

    /// Takes the packets of a machine on its way here, held still where it
    /// runs: its connections are carried here and its nets' packets go into
    /// the taps held for it, where they wait until it runs. Says how long it
    /// took.
    pub(super) fn redirected_here(
        &self,
        request: &crate::proto::RedirectRequest,
    ) -> anyhow::Result<u64> {
        let started = Instant::now();
        let id = MachineId::from(request.machine.as_str());
        let nets = lock(&self.expecting)
            .get(&id)
            .map(|expected| expected.nets.clone())
            .ok_or_else(|| anyhow!("no machine {id} is on its way here"))?;
        if let (Some(network), Some(connections)) = (&self.parts.network, &request.connections) {
            let addresses: Vec<std::net::Ipv4Addr> = nets
                .iter()
                .filter(|(_, _, scope)| *scope == virtax_network::Scope::Cluster)
                .map(|(_, address, _)| *address)
                .collect();
            let carried = network
                .lock()
                .expect("the network is not poisoned")
                .carry_for(
                    &addresses,
                    &crate::peers::connections_of(connections),
                    Duration::from_millis(request.left_behind_ms),
                )
                .context("its connections are not carried here")?;
            self.carried(&id, carried);
        }
        for (tap, address, scope) in &nets {
            self.point(&id, *scope, *address, &Toward::Tap(tap.clone()))
                .context("its packets do not come here")?;
        }
        let took = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        tracing::info!(%id, from = %request.from, nets = nets.len(), took_us = took, "a coming machine is held still where it runs: its packets come here and wait on its taps");
        Ok(took)
    }

    /// Carries the connections of `id`, which still runs here, to `to`
    /// ahead of its hold, with nothing pointed: answers how many flows, or
    /// none when `to` does not take them so, and they go at the hold.
    pub(super) async fn carry_ahead(
        &self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
    ) -> anyhow::Result<Option<usize>> {
        self.carry_to(id, wanted, to, "ahead of its hold").await
    }

    /// Carries once more, after `id` runs on `to`, what this worker keeps of
    /// its connections: those it made after they were carried ahead reach
    /// `to` a moment late instead of never.
    pub(super) async fn catch_up(&self, id: &MachineId, wanted: &Machine, to: &NodeName) {
        let started = Instant::now();
        match self
            .carry_to(id, wanted, to, "caught up after it runs there")
            .await
        {
            Ok(caught_up) => {
                tracing::info!(%id, %to, caught_up = caught_up.unwrap_or(0), took_us = started.elapsed().as_micros(), "the connections of a machine that moved are caught up where it runs")
            }
            Err(error) => {
                tracing::warn!(%id, %to, "the connections of a machine that moved are not caught up where it runs: {error:#}")
            }
        }
    }

    async fn carry_to(
        &self,
        id: &MachineId,
        wanted: &Machine,
        to: &NodeName,
        when: &str,
    ) -> anyhow::Result<Option<usize>> {
        let started = Instant::now();
        let nets = self.nets_of(id, wanted);
        let Some(mut peer) = self.parts.cluster.peer(to) else {
            return Ok(None);
        };
        let connections = self.connections_on(&nets)?.unwrap_or_default();
        let read = started.elapsed();
        let flows = connections.public.len() + connections.outside.len();
        let answered = tokio::time::timeout(
            CARRYING,
            peer.carry(crate::proto::CarryRequest {
                machine: id.0.clone(),
                from: self.node().0,
                connections: Some(connections),
                left_behind_ms: u64::try_from(LEFT_BEHIND.as_millis()).unwrap_or(u64::MAX),
                addresses: nets
                    .iter()
                    .filter(|(_, _, scope)| *scope == virtax_network::Scope::Cluster)
                    .map(|(_, address, _)| address.to_string())
                    .collect(),
            }),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "{to} did not carry the machine's connections within {} s",
                CARRYING.as_secs()
            )
        })?;
        match answered {
            Ok(answer) => {
                tracing::info!(%id, %to, flows, read_us = read.as_micros(), took_us = started.elapsed().as_micros(), carried_us = answer.into_inner().carried_us, when, "the machine's connections are carried to the worker it moves to");
                Ok(Some(flows))
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => Ok(None),
            Err(status) => bail!(
                "{to} did not carry the machine's connections: {}",
                status.message()
            ),
        }
    }

    /// Carries the connections of a machine on its way here, or of one that
    /// arrived and runs here (the catch-up after its run), with nothing
    /// pointed: what carrying added is kept to undo it while the machine is
    /// still on its way, and needs no undoing once it runs here. Says how
    /// long it took.
    pub(super) fn carried_here(&self, request: &crate::proto::CarryRequest) -> anyhow::Result<u64> {
        let started = Instant::now();
        let id = MachineId::from(request.machine.as_str());
        let own = self
            .nets_here(&id)
            .ok_or_else(|| anyhow!("no machine {id} is on its way here or runs here"))?;
        let Some(network) = &self.parts.network else {
            return Ok(0);
        };
        let addresses = carried_for(&id, &request.from, &request.addresses, &own);
        let connections = request.connections.clone().unwrap_or_default();
        let carried = network
            .lock()
            .expect("the network is not poisoned")
            .carry_for(
                &addresses,
                &crate::peers::connections_of(&connections),
                Duration::from_millis(request.left_behind_ms),
            )
            .context("its connections are not carried here")?;
        self.carried(&id, carried);
        let took = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        tracing::info!(%id, from = %request.from, flows = connections.public.len() + connections.outside.len(), took_us = took, "the connections of a machine moving here are carried");
        Ok(took)
    }

    /// The nets of machine `id` as this worker has it: as it expects it while
    /// it is on its way here, else as the cluster has it placed here; none
    /// when it is neither.
    fn nets_here(
        &self,
        id: &MachineId,
    ) -> Option<Vec<(String, std::net::Ipv4Addr, virtax_network::Scope)>> {
        if let Some(expected) = lock(&self.expecting).get(id) {
            return Some(expected.nets.clone());
        }
        let state = self.parts.cluster.state();
        let node = self.node();
        let wanted = state
            .machines
            .get(id)
            .filter(|machine| machine.on.as_ref() == Some(&node))?;
        Some(self.nets_of(id, wanted))
    }

    /// Keeps, with machine `id` on its way here, what carrying its
    /// connections added, to undo it if the machine does not come.
    pub(super) fn carried(&self, id: &MachineId, carried: virtax_network::Carried) {
        if let Some(expected) = lock(&self.expecting).get_mut(id) {
            expected.carried = Some(match expected.carried.take() {
                Some(earlier) => earlier.with(carried),
                None => carried,
            });
        }
    }

    /// Sends this worker's packets for `address`, a net of `id`, `toward`.
    pub(super) fn point(
        &self,
        id: &MachineId,
        scope: virtax_network::Scope,
        address: std::net::Ipv4Addr,
        toward: &Toward,
    ) -> anyhow::Result<()> {
        #[cfg(test)]
        flips::told(&self.node(), id, address, toward);
        let Some(network) = &self.parts.network else {
            return Ok(());
        };
        let place = match toward {
            Toward::Tap(tap) => virtax_network::Place::Here { tap: tap.parse()? },
            Toward::Worker(to) => virtax_network::Place::On {
                worker: self
                    .parts
                    .cluster
                    .worker_at(to)
                    .ok_or_else(|| anyhow!("{to} is not a worker this worker knows of"))?,
            },
        };
        let at = virtax_network::Position(self.parts.cluster.position());
        network
            .lock()
            .expect("the network is not poisoned")
            .moved(scope, address, &place, at)?;
        tracing::debug!(%id, %address, "the net is pointed elsewhere");
        Ok(())
    }

    /// The connections of the nets `nets` this worker's network keeps, for
    /// the worker a machine moves to; none without a network.
    pub(super) fn connections_on(
        &self,
        nets: &[(String, std::net::Ipv4Addr, virtax_network::Scope)],
    ) -> anyhow::Result<Option<crate::proto::Connections>> {
        let Some(network) = &self.parts.network else {
            return Ok(None);
        };
        let mut network = network.lock().expect("the network is not poisoned");
        let mut all = virtax_network::Connections::default();
        for (_, address, _) in nets
            .iter()
            .filter(|(_, _, scope)| *scope == virtax_network::Scope::Cluster)
        {
            let found = network
                .connections(*address)
                .context("its connections are not read from this worker's network")?;
            all.public.extend(found.public);
            all.outside.extend(found.outside);
        }
        Ok(Some(crate::peers::connections_to_wire(&all)))
    }
}

/// The addresses of `sent` that are nets of the cluster's own among `own`,
/// the machine's nets as this worker has it: an address another worker sends
/// with a machine's connections is carried for nothing else.
pub(super) fn carried_for(
    id: &MachineId,
    from: &str,
    sent: &[String],
    own: &[(String, std::net::Ipv4Addr, virtax_network::Scope)],
) -> Vec<std::net::Ipv4Addr> {
    sent.iter()
        .filter_map(|address| {
            let ours = address.parse().ok().filter(|address| {
                own.iter().any(|(_, net, scope)| {
                    net == address && *scope == virtax_network::Scope::Cluster
                })
            });
            if ours.is_none() {
                tracing::warn!(%id, from, address, "an address sent with the machine's connections is none of its nets of the cluster's own here: nothing is carried for it");
            }
            ours
        })
        .collect()
}

/// What the tests see of where each worker sends a machine's packets: the
/// stand-in workers have no network.
#[cfg(test)]
pub(super) mod flips {
    use std::sync::Mutex;

    use super::Toward;
    use crate::names::{MachineId, NodeName};

    static TOLD: Mutex<Vec<String>> = Mutex::new(Vec::new());

    pub fn told(node: &NodeName, id: &MachineId, address: std::net::Ipv4Addr, toward: &Toward) {
        let toward = match toward {
            Toward::Tap(_) => String::from("here"),
            Toward::Worker(to) => format!("to {to}"),
        };
        said(format!("{node}: {id} {address} {toward}"));
    }

    pub fn said(line: String) {
        TOLD.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(line);
    }

    /// What was told about machine `id`, in order.
    pub fn of(id: &str) -> Vec<String> {
        TOLD.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|line| line.split(' ').nth(1) == Some(id))
            .cloned()
            .collect()
    }
}
