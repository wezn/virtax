use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Context, anyhow};
use virtax_init_proto::init;
use virtax_machine::proto as machine;
use virtax_vmm as vmm;

use super::{Hand, STILL_AFTER, durable, lock, phase, refused};
use crate::cluster::Cluster;
use crate::link::Order;
use crate::names::*;
use crate::state::{Disk, Machine, Net, Phase, State};
use crate::vmm::Processes;
use crate::waiting::{self, Source};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Has {
    pub cpus: u32,
    pub memory: u64,
    pub blocks: Vec<Disk>,
    pub nets: Vec<Net>,
}

impl Has {
    fn can_plug(&self, disk: &Disk) -> bool {
        // Init may still be letting go of the old mount when the same volume
        // comes back under a new name. It has only one link to this VMM.
        !self
            .blocks
            .iter()
            .any(|held| held.name == disk.name || held.volume == disk.volume)
    }
}

#[derive(Debug, Default)]
pub struct Altered {
    sizes: BTreeMap<VolumeName, u64>,
    asked: Option<(u32, u64)>,
    /// The conversation with the storage server the sizes were given on: a
    /// storage server started again since may not have taken them.
    conversation: u64,
}

impl From<&machine::Machine> for Has {
    fn from(held: &machine::Machine) -> Self {
        Self {
            cpus: held.cpus,
            memory: held.memory,
            blocks: held
                .blocks
                .iter()
                .map(|block| Disk {
                    name: block.name.as_str().into(),
                    volume: block.volume.as_str().into(),
                })
                .collect(),
            nets: held
                .nets
                .iter()
                .map(|net| Net {
                    name: net.name.as_str().into(),
                    address: net.address.clone(),
                    scope: None,
                })
                .collect(),
        }
    }
}

enum Device<'a> {
    Block(&'a Disk),
    Net(&'a Net),
}

enum Told {
    Nothing,
    Answered(Box<init::BeginRequest>),
    Pending,
}

impl Told {
    fn without(&self, device: &Device<'_>) -> bool {
        match (self, device) {
            (Self::Nothing, _) => true,
            (Self::Pending, _) => false,
            (Self::Answered(told), Device::Block(disk)) => !told
                .mounts
                .iter()
                .any(|mount| BlockName::from(mount.block.as_str()) == disk.name),
            (Self::Answered(told), Device::Net(net)) => !told
                .nets
                .iter()
                .any(|set| NetName::from(set.net.as_str()) == net.name),
        }
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    fn needs_alter(&self, state: &State, wanted: &Machine) -> bool {
        let Some(running) = self.running.as_ref() else {
            return false;
        };
        if running.phase != Phase::Running {
            return false;
        }
        let had = &running.has;
        if had
            .nets
            .iter()
            .any(|net| !wanted.shape.nets.iter().any(|wanted| wanted.is(net)))
        {
            return true;
        }
        if had
            .blocks
            .iter()
            .any(|disk| disk.name != wanted.shape.boot && !wanted.disks.contains(disk))
        {
            return true;
        }
        if wanted
            .shape
            .nets
            .iter()
            .any(|net| !had.nets.iter().any(|held| held.name == net.name))
        {
            return true;
        }
        if wanted
            .disks
            .iter()
            .any(|disk| disk.name != wanted.shape.boot && had.can_plug(disk))
        {
            return true;
        }
        if had.blocks.iter().any(|disk| {
            state
                .volumes
                .get(&disk.volume)
                .is_some_and(|v| running.altered.sizes.get(&disk.volume) != Some(&v.size))
        }) {
            return true;
        }
        let size = (wanted.shape.cpus, wanted.shape.memory);
        running.altered.asked != Some(size)
            && !(running.altered.asked.is_none() && (had.cpus, had.memory) == size)
    }

    pub(super) async fn alter(&mut self, state: &State, id: &MachineId, wanted: &Machine) {
        use tracing::Instrument;
        let result = if self.needs_alter(state, wanted) {
            let span = super::raft_linked(
                tracing::info_span!(
                    parent: None,
                    "virtax.machine.alter",
                    otel.name = virtax_program::telemetry::metrics::spans::MACHINE_ALTER,
                    "virtax.machine.id" = %id,
                    "virtax.raft.position" = super::raft_position(self.triggered.as_ref(), self.at),
                ),
                self.triggered.as_ref(),
            );
            let started = std::time::Instant::now();
            let res = self.change(state, id, wanted).instrument(span).await;
            crate::metered::operation(
                crate::metered::Operation::Alter,
                started,
                crate::metered::Outcome::of(&res),
            );
            res
        } else {
            self.change(state, id, wanted).await
        };
        match result {
            Ok(()) => waiting::over(id, Source::Devices),
            Err(error) => {
                tracing::warn!(%id, "the machine is not changed yet: {error:#}");
                waiting::says(id, Source::Devices, format!("{error:#}"));
            }
        }
    }

    async fn change(
        &mut self,
        state: &State,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        let Some(running) = self.running.as_ref() else {
            return Ok(());
        };
        if running.phase != Phase::Running {
            return Ok(());
        }
        let mut in_use = Vec::new();
        let had = running.has.clone();
        for net in had
            .nets
            .iter()
            .filter(|net| !wanted.shape.nets.iter().any(|wanted| wanted.is(net)))
        {
            tracing::info!(%id, net = %net.name, "the net leaves the machine");
            self.unplug(id, &Device::Net(net))
                .await
                .with_context(|| format!("net {} cannot be taken away", net.name))?;
        }
        let told = self.answered(wanted);
        for disk in had
            .blocks
            .iter()
            .filter(|disk| disk.name != wanted.shape.boot && !wanted.disks.contains(disk))
        {
            match told.without(&Device::Block(disk)) {
                true => {
                    tracing::info!(%id, block = %disk.name, "the block leaves the machine");
                    self.unplug(id, &Device::Block(disk))
                        .await
                        .with_context(|| format!("disk {} cannot be taken away", disk.name))?;
                }
                false if self.telling_for() > STILL_AFTER => in_use.push(disk.name.0.clone()),
                false => {
                    tracing::info!(%id, block = %disk.name, "the block leaves once init has let go of it");
                }
            }
        }
        match in_use.is_empty() {
            true => waiting::over(id, Source::DiskInUse),
            false => waiting::says(
                id,
                Source::DiskInUse,
                format!(
                    "disk {} is still in use inside the machine and cannot be taken away",
                    in_use.join(", ")
                ),
            ),
        }
        let has = self.has();
        for net in wanted
            .shape
            .nets
            .iter()
            .filter(|net| !has.nets.iter().any(|held| held.name == net.name))
        {
            tracing::info!(%id, net = %net.name, "the net comes to the machine");
            let added = async {
                let tap = self.tap(id, net)?;
                self.keep_held(durable::Keeping::Synced);
                self.plug(id, Plug::Net { net, tap }).await
            };
            added
                .await
                .with_context(|| format!("net {} cannot be added", net.name))?;
        }
        let coming: Vec<Disk> = wanted
            .disks
            .iter()
            .filter(|disk| disk.name != wanted.shape.boot && has.can_plug(disk))
            .cloned()
            .collect();
        if !coming.is_empty() {
            self.remember_volumes(id, wanted);
            let names: Vec<String> = coming.iter().map(|disk| disk.name.0.clone()).collect();
            self.warm(id, &coming)
                .await
                .with_context(|| format!("disk {} cannot be added", names.join(", ")))?;
            // Noted as served, synced, before the machine sees the disk: a
            // new store is told of every disk a machine could have written.
            if self.mark_served() {
                self.keep_held(durable::Keeping::Synced);
            }
            for disk in &coming {
                tracing::info!(%id, block = %disk.name, "the block comes to the machine");
                self.plug(id, Plug::Block(disk))
                    .await
                    .with_context(|| format!("disk {} cannot be added", disk.name))?;
            }
        }
        self.untap_left(id, wanted, &told);
        self.remember_volumes(id, wanted);
        self.grow(state, id);
        match self.resize(id, wanted).await {
            Ok(()) => waiting::over(id, Source::Resize),
            Err(error) => {
                tracing::warn!(%id, "the machine is not resized yet: {error:#}");
                waiting::says(id, Source::Resize, format!("{error:#}"));
            }
        }
        Ok(())
    }

    async fn resize(&mut self, id: &MachineId, wanted: &Machine) -> anyhow::Result<()> {
        let Some(running) = self.running.as_mut() else {
            return Ok(());
        };
        if let Some(why) = resizing_waits(wanted) {
            anyhow::bail!(why);
        }
        let size = (wanted.shape.cpus, wanted.shape.memory);
        if running.altered.asked == Some(size)
            || (running.altered.asked.is_none() && (running.has.cpus, running.has.memory) == size)
        {
            return Ok(());
        }
        let request = vmm::ResizeRequest {
            cpus: (running.has.cpus != size.0).then_some(size.0),
            memory: (running.has.memory != size.1).then_some(size.1),
        };
        tracing::info!(%id, cpus = size.0, memory = size.1, "the machine is resized");
        let busy = running
            .orders
            .resize(request)
            .await
            .map_err(refused("resize the machine"))
            .with_context(|| {
                format!(
                    "its size cannot be changed to {} processors and {} bytes of memory yet",
                    size.0, size.1
                )
            })?
            .into_inner();
        running.phase = phase(busy.phase)?;
        running.has = busy.holding.as_ref().map(Has::from).unwrap_or_default();
        running.altered.asked = Some(size);
        Ok(())
    }

    fn telling_for(&self) -> Duration {
        self.running
            .as_ref()
            .and_then(|running| running.telling.as_ref())
            .map_or(Duration::ZERO, |telling| telling.since.elapsed())
    }

    fn grow(&mut self, state: &State, id: &MachineId) {
        let Some(running) = self.running.as_mut() else {
            return;
        };
        let conversation = self.shared.parts.link.heard.conversations();
        if running.altered.conversation != conversation {
            if running.altered.conversation != 0 {
                tracing::info!(%id, "the storage server started again: the sizes of the machine's volumes are given again");
                running.altered.sizes.clear();
            }
            running.altered.conversation = conversation;
        }
        for disk in &running.has.blocks {
            let Some(volume) = state.volumes.get(&disk.volume) else {
                continue;
            };
            if running.altered.sizes.get(&disk.volume) == Some(&volume.size) {
                continue;
            }
            tracing::info!(%id, volume = %disk.volume, size = volume.size, "the volume is served at its size");
            self.shared.parts.link.order(Order::Grow {
                volume: disk.volume.clone(),
                size: volume.size,
            });
            running
                .altered
                .sizes
                .insert(disk.volume.clone(), volume.size);
        }
    }

    pub(super) fn told(&self, wanted: &Machine) -> Option<anyhow::Result<init::BeginRequest>> {
        let begin = wanted.begin.as_ref()?;
        let has = &self.running.as_ref()?.has;
        let nets: Vec<Net> = wanted
            .shape
            .nets
            .iter()
            .filter(|net| has.nets.iter().any(|held| held.is(net)))
            .cloned()
            .collect();
        Some(
            crate::inside::told(begin, self.parts.nets.settings(&nets)).map(|mut told| {
                told.mounts.retain(|mount| {
                    let block = BlockName::from(mount.block.as_str());
                    // A replacement can reuse a name. Omit the old mount so
                    // init releases it before the new volume is plugged in.
                    wanted
                        .disks
                        .iter()
                        .any(|disk| disk.name == block && has.blocks.contains(disk))
                });
                told
            }),
        )
    }

    pub(super) fn tap(&mut self, id: &MachineId, net: &Net) -> anyhow::Result<String> {
        let tap = crate::vmm::tap_name(&self.parts.paths.taps, &id.0, &net.name.0);
        // A tap the record lists is not taken as there: the record outlives
        // a host's restart, which takes every tap with it, and a vmm that
        // opens a tap that is not there makes a bare one, down.
        let listed = {
            let mut held = lock(&self.held);
            let entry = held.0.entry(id.clone()).or_default();
            let listed = entry.taps.contains(&tap);
            if !listed {
                entry.taps.push(tap.clone());
            }
            listed
        };
        match &self.parts.network {
            Some(network) => {
                let address = net
                    .address
                    .parse()
                    .map_err(|_| anyhow!("{} is not an address of a net", net.address))?;
                let scope = crate::net::scope_of_net(net)
                    .ok_or_else(|| anyhow!("net {} of {id} names no routed network", net.name))?;
                if listed && !self.parts.processes.has_tap(&tap) {
                    tracing::warn!(%id, %tap, "a tap the record lists is not here, as after the host started again: it is made and set up");
                }
                network.lock().expect("the network is not poisoned").tap(
                    &tap.parse()?,
                    scope,
                    address,
                )?;
            }
            None if listed && self.parts.processes.has_tap(&tap) => {}
            None => {
                if listed {
                    tracing::warn!(%id, %tap, "a tap the record lists is not here, as after the host started again: it is made");
                }
                self.parts.processes.make_tap(&tap)?;
            }
        }
        Ok(tap)
    }

    pub(super) fn untap(&self, tap: &str) {
        match &self.parts.network {
            Some(network) => {
                let untapped = tap.parse().and_then(|tap| {
                    network
                        .lock()
                        .expect("the network is not poisoned")
                        .untap(&tap)
                });
                if let Err(error) = untapped {
                    tracing::warn!(%tap, "the tap stays: {error:#}");
                }
            }
            None => self.parts.processes.remove_tap(tap),
        }
    }

    fn answered(&self, wanted: &Machine) -> Told {
        if wanted.begin.is_none() {
            return Told::Nothing;
        }
        match self
            .running
            .as_ref()
            .and_then(|running| running.telling.as_ref())
        {
            Some(telling) if telling.answered.load(Ordering::Acquire) => {
                Told::Answered(Box::new(telling.told.clone()))
            }
            Some(_) | None => Told::Pending,
        }
    }

    fn has(&self) -> Has {
        self.running
            .as_ref()
            .map(|running| running.has.clone())
            .unwrap_or_default()
    }

    fn untap_left(&mut self, id: &MachineId, wanted: &Machine, told: &Told) {
        let has = self.has();
        let prefix = self.parts.paths.taps.clone();
        let staying: Vec<String> = wanted
            .shape
            .nets
            .iter()
            .chain(&has.nets)
            .map(|net| crate::vmm::tap_name(&prefix, &id.0, &net.name.0))
            .collect();
        let Some(taps) = lock(&self.held).0.get(id).map(|entry| entry.taps.clone()) else {
            return;
        };
        let left: Vec<String> = taps
            .iter()
            .filter(|tap| !staying.contains(tap) && !self.routed_to(tap))
            .cloned()
            .collect();
        if left.is_empty() {
            return;
        }
        let settled = match told {
            Told::Nothing => true,
            Told::Pending => false,
            Told::Answered(told) => told
                .nets
                .iter()
                .all(|set| staying.contains(&crate::vmm::tap_name(&prefix, &id.0, &set.net))),
        };
        if !settled {
            return;
        }
        for tap in &left {
            tracing::info!(%id, %tap, "the tap of a net that left is taken away");
            self.untap(tap);
        }
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            entry.taps.retain(|tap| !left.contains(tap));
        }
        self.keep_held(durable::Keeping::Synced);
    }

    fn routed_to(&self, tap: &str) -> bool {
        let Ok(tap) = tap.parse::<virtax_network::TapName>() else {
            return false;
        };
        lock(&self.routed).as_ref().is_some_and(|routes| {
            routes
                .nets
                .iter()
                .any(|route| route.place == virtax_network::Place::Here { tap: tap.clone() })
        })
    }

    fn remember_volumes(&mut self, id: &MachineId, wanted: &Machine) {
        let has = self.has();
        let mut volumes: Vec<VolumeName> = Vec::new();
        for disk in wanted.disks.iter().chain(&has.blocks) {
            if !volumes.contains(&disk.volume) {
                volumes.push(disk.volume.clone());
            }
        }
        let changed = lock(&self.held).0.get_mut(id).is_some_and(|entry| {
            let changed = entry.volumes != volumes;
            entry.volumes = volumes;
            changed
        });
        if changed {
            self.keep_held(durable::Keeping::Synced);
        }
    }

    async fn plug(&mut self, id: &MachineId, plug: Plug<'_>) -> anyhow::Result<()> {
        let request = vmm::PlugRequest {
            plug: Some(match plug {
                Plug::Block(disk) => vmm::plug_request::Plug::Block(vmm::PlugBlock {
                    block: Some(machine::Block {
                        name: disk.name.0.clone(),
                        volume: disk.volume.0.clone(),
                    }),
                    file: None,
                }),
                Plug::Net { net, tap } => vmm::plug_request::Plug::Net(vmm::PlugNet {
                    net: Some(machine::Net {
                        name: net.name.0.clone(),
                        address: net.address.clone(),
                    }),
                    tap,
                }),
            }),
        };
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("{id} has no vmm here"))?;
        let busy = running
            .orders
            .plug(request)
            .await
            .map_err(refused("plug a device in"))?
            .into_inner();
        running.phase = phase(busy.phase)?;
        running.has = busy.holding.as_ref().map(Has::from).unwrap_or_default();
        Ok(())
    }

    async fn unplug(&mut self, id: &MachineId, device: &Device<'_>) -> anyhow::Result<()> {
        let request = vmm::UnplugRequest {
            unplug: Some(match device {
                Device::Block(disk) => vmm::unplug_request::Unplug::Block(disk.name.0.clone()),
                Device::Net(net) => vmm::unplug_request::Unplug::Net(net.name.0.clone()),
            }),
        };
        let running = self
            .running
            .as_mut()
            .ok_or_else(|| anyhow!("{id} has no vmm here"))?;
        let busy = running
            .orders
            .unplug(request)
            .await
            .map_err(refused("unplug a device"))?
            .into_inner();
        running.phase = phase(busy.phase)?;
        running.has = busy.holding.as_ref().map(Has::from).unwrap_or_default();
        Ok(())
    }
}

enum Plug<'a> {
    Block(&'a Disk),
    Net { net: &'a Net, tap: String },
}

/// Why a machine is not resized now, if it is not: a machine that moves is
/// neither resized nor given or relieved of processors until its move is
/// over, since what is prepared for it on the other worker is built as it is.
fn resizing_waits(wanted: &Machine) -> Option<String> {
    wanted
        .moving
        .as_ref()
        .map(|to| format!("it is resized once its move to {to} is over"))
}

#[cfg(test)]
mod moving_tests {
    use super::*;

    #[test]
    fn a_machine_that_moves_is_not_resized_until_its_move_is_over() {
        let mut machine = Machine {
            most: None,
            shape: crate::state::Shape {
                cpus: 2,
                memory: 1 << 30,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: crate::state::Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: Vec::new(),
            on: Some(NodeName::from("worker-0")),
            phase: crate::state::Phase::Running,
            wanted: crate::state::Phase::Running,
            from: None,
            regions: Vec::new(),
            moving: None,
            gently: None,
            held_still_at_most: None,
            arriving: None,
            begin: None,
        };
        assert_eq!(resizing_waits(&machine), None);
        machine.moving = Some(NodeName::from("worker-1"));
        assert_eq!(
            resizing_waits(&machine).as_deref(),
            Some("it is resized once its move to worker-1 is over")
        );
    }
}
