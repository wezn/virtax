use std::collections::BTreeMap;

use super::*;
use virtax_cluster::proto::{
    CalledOff, Certificate, Gateway, Host, KeptCertificate, KeptGateway, Member, Placed,
    PublicPort, Zone,
};
use virtax_cluster::state::{
    CallOff, CallsOff, Certificates, ControlBuild, ControlBuilds, Credentials, Disks, Gateways,
    Held, Hosts, Machines, Members, Networks, Points, Ports, State, Stores, Zones,
};

/// A kind's rows in blob order, as the list of the agreed state held them.
fn rows<K: Held>(state: &State) -> Vec<K::Row> {
    state.table::<K>().in_order().cloned().collect()
}

/// Puts `rows` in place of every row of `K`, in their order.
fn replace<K: Held<Key = String>>(state: &mut State, rows: Vec<K::Row>) {
    let keys: Vec<String> = state.table::<K>().in_order().map(K::key).collect();
    for key in &keys {
        state.delete::<K>(key);
    }
    for row in rows {
        assert!(state.put::<K>(row).is_ok());
    }
}

/// The members of `state` in blob order, as the list was.
fn members_of(state: &State) -> Vec<Member> {
    state.table::<Members>().in_order().cloned().collect()
}

/// `state` with its members replaced by `members`, in their order.
fn set_members(state: &mut State, members: Vec<Member>) {
    for member in members_of(state) {
        state.delete::<Members>(&String::from(member_name(&member)));
    }
    for member in members {
        let Ok(_) = state.put::<Members>(member);
    }
}

/// The points of `state` in blob order, as the list was.
fn points_of(state: &State) -> Vec<virtax_machine::proto::Point> {
    state.table::<Points>().in_order().cloned().collect()
}

/// `state` with its points replaced by `points`, put in their order: the
/// points' blob order is theirs, whatever the order of their ids.
fn set_points(state: &mut State, points: Vec<virtax_machine::proto::Point>) {
    for point in points_of(state) {
        state.delete::<Points>(&point.id);
    }
    for point in points {
        let Ok(_) = state.put::<Points>(point);
    }
}

// The pairing as it was at d6666079, by ordered maps of every thing: the
// reference the side-by-side walk is compared against.

fn by_id_at_d6666079<T>(things: &[T], id: impl Fn(&T) -> &str) -> BTreeMap<&str, &T> {
    things.iter().map(|thing| (id(thing), thing)).collect()
}

fn changes_at_d6666079<T: PartialEq>(
    events: &mut Vec<event::What>,
    of: virtax_control_api::cluster::changed::Of,
    before: &[T],
    after: &[T],
    id: impl Fn(&T) -> &str,
) {
    use virtax_control_api::cluster::Changed;
    let (old, new) = (
        by_id_at_d6666079(before, &id),
        by_id_at_d6666079(after, &id),
    );
    for (id, thing) in &new {
        if old.get(id).is_none_or(|was| was != thing) {
            events.push(event::What::Changed(Changed {
                of: of as i32,
                id: id.to_string(),
                gone: false,
            }));
        }
    }
    for id in old.keys().filter(|id| !new.contains_key(*id)) {
        events.push(event::What::Changed(Changed {
            of: of as i32,
            id: id.to_string(),
            gone: true,
        }));
    }
}

/// The machines of `state`, in blob order, copied.
fn machines_of(state: &State) -> Vec<Placed> {
    state.table::<Machines>().in_order().cloned().collect()
}

fn differences_at_d6666079(before: &State, after: &State) -> Vec<event::What> {
    use event::What;
    use virtax_control_api::cluster::{
        Changed, DiskCreated, DiskReady, DiskRemoved, MachineCalledOff, MachineCreated,
        MachineMoved, MachinePhase, MachineRemoved, NetworkCreated, NetworkRemoved, NodeHealth,
        NodeJoined, NodeLeft, NodeMembership, NodePlacement, PointCaptured, PointFailed,
        PointReady, PointRemoved, changed, machine_called_off, node_health, node_membership,
        node_placement,
    };
    let mut events = Vec::new();

    let before_machines = machines_of(before);
    let after_machines = machines_of(after);
    let (old, new) = (
        by_id_at_d6666079(&before_machines, |m| &m.id),
        by_id_at_d6666079(&after_machines, |m| &m.id),
    );
    for (id, machine) in &new {
        match old.get(id) {
            None => events.push(What::MachineCreated(MachineCreated {
                machine: id.to_string(),
            })),
            Some(was) => {
                if was.phase != machine.phase {
                    events.push(What::MachinePhase(MachinePhase {
                        machine: id.to_string(),
                        from: was.phase,
                        to: machine.phase,
                    }));
                }
                if let (Some(from), Some(to)) = (&was.on, &machine.on)
                    && from != to
                {
                    events.push(What::MachineMoved(MachineMoved {
                        machine: id.to_string(),
                        from: from.clone(),
                        to: to.clone(),
                    }));
                }
                if was.phase == machine.phase && was != machine {
                    events.push(What::Changed(Changed {
                        of: changed::Of::Machine as i32,
                        id: id.to_string(),
                        gone: false,
                    }));
                }
            }
        }
    }
    for id in old.keys().filter(|id| !new.contains_key(*id)) {
        events.push(What::MachineRemoved(MachineRemoved {
            machine: id.to_string(),
        }));
    }
    for row in after.table::<CallsOff>().in_order() {
        let (machine, off) = (&row.machine, row.off());
        let told = before
            .table::<CallsOff>()
            .get(machine)
            .is_some_and(|was| was.off().times == off.times);
        if !told {
            let doing = match off.doing() {
                virtax_cluster::proto::Doing::Move => machine_called_off::Doing::Move,
                virtax_cluster::proto::Doing::Hibernation => machine_called_off::Doing::Hibernation,
                virtax_cluster::proto::Doing::Start => machine_called_off::Doing::Start,
            };
            events.push(What::MachineCalledOff(MachineCalledOff {
                machine: machine.clone(),
                doing: doing.into(),
                why: off.why.clone(),
            }));
        }
    }

    let (before_disks, after_disks): (Vec<_>, Vec<_>) = (
        before.table::<Disks>().in_order().cloned().collect(),
        after.table::<Disks>().in_order().cloned().collect(),
    );
    let (old, new) = (
        by_id_at_d6666079(&before_disks, |d| &d.id),
        by_id_at_d6666079(&after_disks, |d| &d.id),
    );
    for (id, disk) in &new {
        match old.get(id) {
            None => events.push(What::DiskCreated(DiskCreated {
                disk: id.to_string(),
            })),
            Some(was) if !was.ready && disk.ready => events.push(What::DiskReady(DiskReady {
                disk: id.to_string(),
            })),
            Some(was) if was != disk => events.push(What::Changed(Changed {
                of: changed::Of::Disk as i32,
                id: id.to_string(),
                gone: false,
            })),
            Some(_) => {}
        }
    }
    for id in old.keys().filter(|id| !new.contains_key(*id)) {
        events.push(What::DiskRemoved(DiskRemoved {
            disk: id.to_string(),
        }));
    }

    let (before_points, after_points) = (points_of(before), points_of(after));
    let (old, new) = (
        by_id_at_d6666079(&before_points, |p| &p.id),
        by_id_at_d6666079(&after_points, |p| &p.id),
    );
    for (id, point) in &new {
        match old.get(id) {
            None => events.push(What::PointCaptured(PointCaptured {
                point: id.to_string(),
                of: point.of.clone(),
            })),
            Some(was) if !was.ready && point.ready => events.push(What::PointReady(PointReady {
                point: id.to_string(),
                of: point.of.clone(),
            })),
            Some(was) if was.failed.is_none() && point.failed.is_some() => {
                events.push(What::PointFailed(PointFailed {
                    point: id.to_string(),
                    of: point.of.clone(),
                    why: point.failed.clone().unwrap_or_default(),
                }));
            }
            Some(was) if was != point => events.push(What::Changed(Changed {
                of: changed::Of::Point as i32,
                id: id.to_string(),
                gone: false,
            })),
            Some(_) => {}
        }
    }
    for (id, point) in old.iter().filter(|(id, _)| !new.contains_key(*id)) {
        events.push(What::PointRemoved(PointRemoved {
            point: id.to_string(),
            of: point.of.clone(),
        }));
    }

    let (networks_before, networks_after) = (rows::<Networks>(before), rows::<Networks>(after));
    let (old, new) = (
        by_id_at_d6666079(&networks_before, |n| &n.id),
        by_id_at_d6666079(&networks_after, |n| &n.id),
    );
    for (id, network) in &new {
        match old.get(id) {
            None => events.push(What::NetworkCreated(NetworkCreated {
                network: id.to_string(),
            })),
            Some(was) if was != network => events.push(What::Changed(Changed {
                of: changed::Of::Network as i32,
                id: id.to_string(),
                gone: false,
            })),
            Some(_) => {}
        }
    }
    for id in old.keys().filter(|id| !new.contains_key(*id)) {
        events.push(What::NetworkRemoved(NetworkRemoved {
            network: id.to_string(),
        }));
    }

    let (before_members, after_members) = (members_of(before), members_of(after));
    let (old, new) = (
        by_id_at_d6666079(&before_members, member_name),
        by_id_at_d6666079(&after_members, member_name),
    );
    for (name, member) in &new {
        match old.get(name) {
            None => events.push(What::NodeJoined(NodeJoined {
                node: name.to_string(),
            })),
            Some(was) => {
                if was.membership != member.membership {
                    events.push(What::NodeMembership(NodeMembership {
                        node: name.to_string(),
                        to: match member.membership() {
                            virtax_cluster::proto::Membership::Serving => {
                                node_membership::To::Serving
                            }
                            virtax_cluster::proto::Membership::Draining => {
                                node_membership::To::Draining
                            }
                            virtax_cluster::proto::Membership::Drained => {
                                node_membership::To::Drained
                            }
                        } as i32,
                    }));
                }
                if was.health != member.health {
                    events.push(What::NodeHealth(NodeHealth {
                        node: name.to_string(),
                        to: match member.health() {
                            virtax_cluster::proto::Health::Alive => node_health::To::Alive,
                            virtax_cluster::proto::Health::Dead => node_health::To::Dead,
                        } as i32,
                    }));
                }
                let told = was.membership != member.membership
                    || was.health != member.health
                    || was.placement != member.placement;
                if !told && was != member {
                    events.push(What::Changed(Changed {
                        of: changed::Of::Node as i32,
                        id: name.to_string(),
                        gone: false,
                    }));
                }
                if was.placement != member.placement {
                    events.push(What::NodePlacement(NodePlacement {
                        node: name.to_string(),
                        to: match member.placement() {
                            virtax_cluster::proto::Placement::Included => {
                                node_placement::To::Included
                            }
                            virtax_cluster::proto::Placement::Excluded => {
                                node_placement::To::Excluded
                            }
                        } as i32,
                    }));
                }
            }
        }
    }
    for name in old.keys().filter(|name| !new.contains_key(*name)) {
        events.push(What::NodeLeft(NodeLeft {
            node: name.to_string(),
        }));
    }

    for row in after.table::<ControlBuilds>().in_order() {
        let (name, build) = (&row.node, &row.build);
        if before
            .table::<ControlBuilds>()
            .get(name)
            .map(|was| &was.build)
            != Some(build)
        {
            events.push(What::Changed(Changed {
                of: changed::Of::Node as i32,
                id: name.clone(),
                gone: false,
            }));
        }
    }
    changes_at_d6666079(
        &mut events,
        changed::Of::Store,
        &rows::<Stores>(before),
        &rows::<Stores>(after),
        |kept| kept.store.as_ref().map_or("", |store| store.id.as_str()),
    );
    changes_at_d6666079(
        &mut events,
        changed::Of::Credential,
        &rows::<Credentials>(before),
        &rows::<Credentials>(after),
        |kept| {
            kept.credential
                .as_ref()
                .map_or("", |credential| credential.id.as_str())
        },
    );
    changes_at_d6666079(
        &mut events,
        changed::Of::Port,
        &rows::<Ports>(before),
        &rows::<Ports>(after),
        |port| &port.id,
    );
    changes_at_d6666079(
        &mut events,
        changed::Of::Gateway,
        &rows::<Gateways>(before),
        &rows::<Gateways>(after),
        |kept| {
            kept.gateway
                .as_ref()
                .map_or("", |gateway| gateway.id.as_str())
        },
    );
    changes_at_d6666079(
        &mut events,
        changed::Of::Host,
        &rows::<Hosts>(before),
        &rows::<Hosts>(after),
        |host| &host.id,
    );
    changes_at_d6666079(
        &mut events,
        changed::Of::Zone,
        &rows::<Zones>(before),
        &rows::<Zones>(after),
        |zone| &zone.id,
    );
    changes_at_d6666079(
        &mut events,
        changed::Of::Certificate,
        &rows::<Certificates>(before),
        &rows::<Certificates>(after),
        |kept| {
            kept.certificate
                .as_ref()
                .map_or("", |certificate| certificate.id.as_str())
        },
    );
    events
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.roll(100) < percent
    }

    fn id(&mut self, prefix: &str) -> String {
        format!("{prefix}_{}", self.roll(12))
    }
}

fn member(dice: &mut Dice, name: String) -> Member {
    let mut member = Member {
        node: Some(virtax_cluster::proto::Learner {
            kind: Some(virtax_cluster::proto::learner::Kind::Worker(
                virtax_cluster::proto::Worker {
                    name,
                    ..Default::default()
                },
            )),
        }),
        cpus: dice
            .chance(30)
            .then(|| u32::try_from(dice.roll(4)).expect("small")),
        ..Default::default()
    };
    member.membership = i32::try_from(dice.roll(3)).expect("small");
    member.health = i32::try_from(dice.roll(2)).expect("small");
    member.placement = Some(i32::try_from(dice.roll(2)).expect("small"));
    member
}

/// One of every kind of thing the events tell of, each list with its own
/// ids, cast by `dice`.
fn state(dice: &mut Dice) -> State {
    let mut state = State::default();
    let count = |dice: &mut Dice| dice.roll(8);
    let mut seen = std::collections::HashSet::new();
    let mut fresh = |dice: &mut Dice, prefix: &str| loop {
        let id = dice.id(prefix);
        if seen.insert(id.clone()) {
            break id;
        }
        if seen
            .iter()
            .filter(|known| known.starts_with(prefix))
            .count()
            >= 12
        {
            break format!("{prefix}_x{}", dice.roll(1_000_000));
        }
    };
    for _ in 0..count(dice) {
        let id = fresh(dice, "mch");
        let Ok(_) = state.put::<Machines>(Placed {
            id,
            on: dice.chance(70).then(|| format!("w{}", dice.roll(3))),
            phase: i32::try_from(dice.roll(4)).expect("small"),
            wanted: i32::try_from(dice.roll(4)).expect("small"),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "dsk");
        let Ok(_) = state.put::<Disks>(virtax_machine::proto::Disk {
            id,
            ready: dice.chance(50),
            size: dice.roll(3),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "pnt");
        let Ok(_) = state.put::<Points>(virtax_machine::proto::Point {
            id,
            of: format!("mch_{}", dice.roll(4)),
            ready: dice.chance(50),
            failed: dice.chance(20).then(|| String::from("why")),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "net");
        let _ = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
            id,
            range: dice.chance(50).then(|| String::from("r")),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let name = fresh(dice, "w");
        let Ok(_) = state.put::<Members>(member(dice, name));
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "prt");
        let _ = state.put::<Ports>(PublicPort {
            id,
            port: u32::try_from(dice.roll(3)).expect("small"),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "gtw");
        let _ = state.put::<Gateways>(KeptGateway {
            gateway: Some(Gateway {
                id,
                port: u32::try_from(dice.roll(3)).expect("small"),
                ..Default::default()
            }),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "hst");
        let hostname = format!("{id}.h{}", dice.roll(3));
        assert!(
            state
                .put::<Hosts>(Host {
                    id,
                    hostname,
                    ..Default::default()
                })
                .is_ok()
        );
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "zon");
        let _ = state.put::<Zones>(Zone {
            id,
            delegated: dice.chance(50),
            ..Default::default()
        });
    }
    for _ in 0..count(dice) {
        let id = fresh(dice, "crt");
        let _ = state.put::<Certificates>(KeptCertificate {
            certificate: Some(Certificate {
                id,
                state: i32::try_from(dice.roll(3)).expect("small"),
                ..Default::default()
            }),
            ..Default::default()
        });
    }
    for _ in 0..dice.roll(3) {
        let _ = state.put::<CallsOff>(CallOff::new(
            format!("mch_{}", dice.roll(4)),
            CalledOff {
                times: dice.roll(3),
                why: String::from("why"),
                ..Default::default()
            },
        ));
    }
    state
}

/// The disks of `state` changed by `dice` as `changed`'s shake changes a
/// list, with the writes a table takes: a disk changed in place, one taken
/// out, one made (which goes last whatever place the list would give it),
/// and two swapped (each taken out and put back, so both go last).
fn shake_disks(dice: &mut Dice, state: &mut State, fresh: impl Fn(&mut Dice) -> String) {
    use virtax_machine::proto::Disk;
    let listed: Vec<Disk> = state.table::<Disks>().in_order().cloned().collect();
    for disk in &listed {
        if dice.chance(15) {
            let edit = dice.roll(2);
            state.update::<Disks, _>(&disk.id, |disk| match edit {
                0 => disk.ready = !disk.ready,
                _ => disk.size += 1,
            });
        }
    }
    if !listed.is_empty() && dice.chance(25) {
        let at = usize::try_from(dice.roll(listed.len() as u64)).expect("small");
        state.delete::<Disks>(&listed[at].id);
    }
    let listed: Vec<Disk> = state.table::<Disks>().in_order().cloned().collect();
    if dice.chance(25) {
        let _ = dice.roll(listed.len() as u64 + 1);
        let Ok(_) = state.put::<Disks>(Disk {
            id: fresh(dice),
            ..Default::default()
        });
    }
    let listed: Vec<Disk> = state.table::<Disks>().in_order().cloned().collect();
    if listed.len() > 1 && dice.chance(10) {
        for _ in 0..2 {
            let at = usize::try_from(dice.roll(listed.len() as u64)).expect("small");
            if let Some(disk) = state.delete::<Disks>(&listed[at].id) {
                let Ok(_) = state.put::<Disks>(disk);
            }
        }
    }
}

/// `before` changed by `dice` as changes and their passes change a state:
/// things changed in place, made at the end or in the middle, removed, and
/// now and then a list in another order.
fn changed(dice: &mut Dice, before: &State) -> State {
    fn shake<T: Clone>(
        dice: &mut Dice,
        list: &mut Vec<T>,
        made: impl Fn(&mut Dice) -> T,
        edit: impl Fn(&mut Dice, &mut T),
    ) {
        for thing in list.iter_mut() {
            if dice.chance(15) {
                edit(dice, thing);
            }
        }
        if !list.is_empty() && dice.chance(25) {
            let at = usize::try_from(dice.roll(list.len() as u64)).expect("small");
            list.remove(at);
        }
        if dice.chance(25) {
            let at = usize::try_from(dice.roll(list.len() as u64 + 1)).expect("small");
            list.insert(at, made(dice));
        }
        if list.len() > 1 && dice.chance(10) {
            let (a, b) = (
                usize::try_from(dice.roll(list.len() as u64)).expect("small"),
                usize::try_from(dice.roll(list.len() as u64)).expect("small"),
            );
            list.swap(a, b);
        }
    }
    let mut after = before.clone();
    let fresh = |prefix: &'static str| {
        move |dice: &mut Dice| format!("{prefix}_new{}", dice.roll(1_000_000_000))
    };
    let mut machines = machines_of(&after);
    shake(
        dice,
        &mut machines,
        |dice| Placed {
            id: fresh("mch")(dice),
            ..Default::default()
        },
        |dice, machine| match dice.roll(3) {
            0 => machine.phase = i32::try_from(dice.roll(4)).expect("small"),
            1 => machine.on = dice.chance(70).then(|| format!("w{}", dice.roll(3))),
            _ => machine.wanted = (machine.wanted + 1) % 4,
        },
    );
    for machine in machines_of(&after) {
        after.delete::<Machines>(&machine.id);
    }
    for machine in machines {
        let Ok(_) = after.put::<Machines>(machine);
    }
    shake_disks(dice, &mut after, |dice| fresh("dsk")(dice));
    let mut points = points_of(&after);
    shake(
        dice,
        &mut points,
        |dice| virtax_machine::proto::Point {
            id: fresh("pnt")(dice),
            of: String::from("mch_1"),
            ..Default::default()
        },
        |dice, point| match dice.roll(3) {
            0 => point.ready = !point.ready,
            1 => point.failed = Some(String::from("failed now")),
            _ => point.of.push('x'),
        },
    );
    set_points(&mut after, points);
    let mut networks = rows::<Networks>(&after);
    shake(
        dice,
        &mut networks,
        |dice| virtax_cluster::proto::KeptNetwork {
            id: fresh("net")(dice),
            ..Default::default()
        },
        |_, network| {
            network.range = Some(String::from("other"));
        },
    );
    replace::<Networks>(&mut after, networks);
    let mut members = members_of(&after);
    shake(
        dice,
        &mut members,
        |dice| {
            let name = fresh("w")(dice);
            member(dice, name)
        },
        |dice, member| match dice.roll(4) {
            0 => member.membership = i32::try_from(dice.roll(3)).expect("small"),
            1 => member.health = i32::try_from(dice.roll(2)).expect("small"),
            2 => member.placement = Some(i32::try_from(dice.roll(2)).expect("small")),
            _ => member.cpus = Some(7),
        },
    );
    set_members(&mut after, members);
    let mut ports = rows::<Ports>(&after);
    shake(
        dice,
        &mut ports,
        |dice| PublicPort {
            id: fresh("prt")(dice),
            ..Default::default()
        },
        |_, port| port.port += 1,
    );
    replace::<Ports>(&mut after, ports);
    let mut gateways = rows::<Gateways>(&after);
    shake(
        dice,
        &mut gateways,
        |dice| KeptGateway {
            gateway: Some(Gateway {
                id: fresh("gtw")(dice),
                ..Default::default()
            }),
            ..Default::default()
        },
        |_, kept| {
            if let Some(gateway) = kept.gateway.as_mut() {
                gateway.port += 1;
            }
        },
    );
    replace::<Gateways>(&mut after, gateways);
    let mut hosts = rows::<Hosts>(&after);
    shake(
        dice,
        &mut hosts,
        |dice| Host {
            id: fresh("hst")(dice),
            ..Default::default()
        },
        |_, host| host.hostname.push('x'),
    );
    replace::<Hosts>(&mut after, hosts);
    let mut zones = rows::<Zones>(&after);
    shake(
        dice,
        &mut zones,
        |dice| Zone {
            id: fresh("zon")(dice),
            ..Default::default()
        },
        |_, zone| zone.delegated = !zone.delegated,
    );
    replace::<Zones>(&mut after, zones);
    let mut certificates = rows::<Certificates>(&after);
    shake(
        dice,
        &mut certificates,
        |dice| KeptCertificate {
            certificate: Some(Certificate {
                id: fresh("crt")(dice),
                ..Default::default()
            }),
            ..Default::default()
        },
        |_, kept| {
            if let Some(certificate) = kept.certificate.as_mut() {
                certificate.state += 1;
            }
        },
    );
    replace::<Certificates>(&mut after, certificates);
    if dice.chance(30) {
        let _ = after.put::<CallsOff>(CallOff::new(
            format!("mch_{}", dice.roll(4)),
            CalledOff {
                times: dice.roll(3),
                why: String::from("again"),
                ..Default::default()
            },
        ));
    }
    if dice.chance(20) {
        let _ = after.put::<ControlBuilds>(ControlBuild::new(
            format!("ctl-{}", dice.roll(2)),
            format!("b{}", dice.roll(3)),
        ));
    }
    after
}

/// For random pairs of states, of every kind of thing the events tell of,
/// the events are the very ones the ordered maps gave, in the same order.
#[test]
fn every_pair_of_states_gives_the_events_it_gave_before() {
    let mut dice = Dice(5);
    let (mut told, mut reordered) = (0, 0);
    for _ in 0..20_000 {
        let before = state(&mut dice);
        let after = changed(&mut dice, &before);
        let then = differences_at_d6666079(&before, &after);
        let now = differences(&before, &after);
        assert_eq!(now, then, "before {before:?}\nafter {after:?}");
        told += usize::from(!now.is_empty());
        let order = |state: &State| {
            state
                .table::<Machines>()
                .in_order()
                .map(|m| m.id.clone())
                .collect::<Vec<_>>()
        };
        let mut sorted_before = order(&before);
        sorted_before.retain(|id| order(&after).contains(id));
        let mut kept_after = order(&after);
        kept_after.retain(|id| order(&before).contains(id));
        reordered += usize::from(sorted_before != kept_after);
    }
    assert!(told > 15_000, "only {told} pairs told anything");
    assert!(
        reordered > 500,
        "only {reordered} pairs had machines in another order"
    );
}

type Thing = (String, u64);

fn id(thing: &Thing) -> &str {
    &thing.0
}

/// The pairing on its own, for lists of every length up to a few: what is
/// new, changed and gone, in the order of ids, as ordered maps found it.
#[test]
fn pairing_finds_what_ordered_maps_found() {
    let mut dice = Dice(9);
    for _ in 0..50_000 {
        let before: Vec<(String, u64)> = {
            let mut ids: Vec<String> = (0..dice.roll(6)).map(|_| dice.id("t")).collect();
            ids.sort();
            ids.dedup();
            let mut list: Vec<(String, u64)> =
                ids.into_iter().map(|id| (id, dice.roll(3))).collect();
            for at in 0..list.len() {
                let other = usize::try_from(dice.roll(list.len() as u64)).expect("small");
                if dice.chance(30) {
                    list.swap(at, other);
                }
            }
            list
        };
        let mut after = before.clone();
        for thing in &mut after {
            if dice.chance(30) {
                thing.1 += 1;
            }
        }
        if !after.is_empty() && dice.chance(40) {
            let at = usize::try_from(dice.roll(after.len() as u64)).expect("small");
            after.remove(at);
        }
        if dice.chance(40) {
            let id = dice.id("t");
            if !after.iter().any(|(known, _)| *known == id) {
                let at = usize::try_from(dice.roll(after.len() as u64 + 1)).expect("small");
                after.insert(at, (id, 0));
            }
        }
        let (old, new) = (
            by_id_at_d6666079(&before, id),
            by_id_at_d6666079(&after, id),
        );
        let changed: Vec<(&str, Option<&Thing>, &Thing)> = new
            .iter()
            .filter(|(name, now)| old.get(*name) != Some(*now))
            .map(|(name, now)| (*name, old.get(name).copied(), *now))
            .collect();
        let gone: Vec<(&str, &Thing)> = old
            .iter()
            .filter(|(name, _)| !new.contains_key(*name))
            .map(|(name, was)| (*name, *was))
            .collect();
        let paired = paired(&before, &after, id);
        assert_eq!(paired.changed, changed, "{before:?} -> {after:?}");
        assert_eq!(paired.gone, gone, "{before:?} -> {after:?}");
    }
}

/// A run of changes as a cluster applies them, compared after every change
/// with the state before it: workers join and drain, networks and disks are
/// made and removed, machines are made, run, stop and are removed.
#[test]
fn a_run_of_applied_changes_gives_the_events_it_gave_before() {
    use virtax_cluster::proto::{change::Change as Kind, reported::Reported};
    let apply = |state: &mut State, change: Kind| {
        virtax_cluster::apply::apply_to(
            state,
            virtax_cluster::proto::Change {
                change: Some(change),
            },
        )
    };
    let reported = |what: Reported| {
        Kind::Reported(virtax_cluster::proto::Reported {
            reported: Some(what),
            ..Default::default()
        })
    };
    let mut dice = Dice(3);
    let mut state = State::default();
    let mut told = 0;
    for step in 0..3_000u64 {
        let machines = state.table::<Machines>().len() as u64;
        let some_machine = |dice: &mut Dice, state: &virtax_cluster::state::State| {
            state
                .table::<Machines>()
                .in_order()
                .nth(usize::try_from(dice.roll(machines)).expect("small"))
                .map(|machine| machine.id.clone())
        };
        let changes: Vec<Kind> = match dice.roll(10) {
            0 => vec![
                Kind::Join(virtax_cluster::proto::JoinNode {
                    name: format!("w{}", dice.roll(4)),
                    at: format!("10.0.0.{}", dice.roll(200)),
                    kind: virtax_cluster::proto::NodeKind::Worker as i32,
                    applies: Some(virtax_cluster::APPLIES),
                }),
                Kind::Capacity(virtax_cluster::proto::Capacity {
                    node: format!("w{}", dice.roll(4)),
                    cpus: 100_000,
                    memory_total: 1 << 50,
                    ..Default::default()
                }),
            ],
            1 => vec![Kind::Drain(virtax_cluster::proto::DrainNode {
                node: format!("w{}", dice.roll(4)),
            })],
            2 => vec![Kind::CreateNetwork(virtax_cluster::proto::CreateNetwork {
                extern_: None,
                own: None,
                id: format!("net_{step}"),
                made: None,
                described: None,
                range: None,
            })],
            3 => vec![Kind::RemoveNetwork(virtax_cluster::proto::RemoveNetwork {
                network: format!("net_{}", dice.roll(step + 1)),
            })],
            4 | 5 => {
                let disk = format!("dsk_{step}");
                vec![
                    Kind::CreateDisk(virtax_cluster::proto::CreateDisk {
                        id: disk.clone(),
                        made: None,
                        size: 1 << 30,
                        described: None,
                        live: format!("{disk}-live"),
                        base: format!("{disk}-base"),
                    }),
                    reported(Reported::Ready(virtax_cluster::proto::ReadyDisk {
                        disk: disk.clone(),
                        size: 0,
                        says: None,
                    })),
                    Kind::CreateMachine(virtax_cluster::proto::CreateMachine {
                        id: format!("mch_{step}"),
                        made: None,
                        start: Some(virtax_machine::proto::Start {
                            from: Some(virtax_machine::proto::start::From::Efi(
                                virtax_machine::proto::FromEfi {
                                    disk,
                                    size: Some(virtax_machine::proto::Size {
                                        cpus: 1,
                                        memory: 1 << 20,
                                        most: None,
                                    }),
                                },
                            )),
                        }),
                        described: None,
                        devices: Vec::new(),
                        on: String::new(),
                    }),
                ]
            }
            6 | 7 => match some_machine(&mut dice, &state) {
                Some(machine) => vec![reported(Reported::Transition(
                    virtax_cluster::proto::Transition {
                        machine,
                        to: i32::try_from(dice.roll(4)).expect("small"),
                        on: format!("w{}", dice.roll(4)),
                    },
                ))],
                None => Vec::new(),
            },
            8 => match some_machine(&mut dice, &state) {
                Some(machine) => vec![Kind::StopMachine(virtax_cluster::proto::StopMachine {
                    machine,
                    force: true,
                    grace: 0,
                })],
                None => Vec::new(),
            },
            _ => match some_machine(&mut dice, &state) {
                Some(machine) => vec![
                    Kind::RemoveMachine(virtax_cluster::proto::RemoveMachine {
                        machine: machine.clone(),
                    }),
                    Kind::RemoveDisk(virtax_cluster::proto::RemoveDisk {
                        disk: machine.replacen("mch", "dsk", 1),
                    }),
                ],
                None => Vec::new(),
            },
        };
        for change in changes {
            let before = state.clone();
            let _ = apply(&mut state, change);
            let now = differences(&before, &state);
            assert_eq!(now, differences_at_d6666079(&before, &state), "step {step}");
            told += usize::from(!now.is_empty());
        }
    }
    assert!(told > 1_000, "only {told} changes told anything");
}

/// Points held in an order other than their ids' give the events the
/// pairing of two lists gave: what is new, ready, changed and gone.
#[test]
fn points_held_in_another_order_than_their_ids_give_the_events_paired_gave() {
    let point = |id: &str, ready: bool| virtax_machine::proto::Point {
        id: String::from(id),
        of: String::from("mch_1"),
        ready,
        ..Default::default()
    };
    let mut before = State::default();
    set_points(
        &mut before,
        vec![
            point("pnt_c", false),
            point("pnt_a", false),
            point("pnt_b", false),
        ],
    );
    let mut after = State::default();
    set_points(
        &mut after,
        vec![
            point("pnt_d", false),
            point("pnt_c", true),
            point("pnt_b", false),
        ],
    );
    let now = differences(&before, &after);
    assert_eq!(now, differences_at_d6666079(&before, &after));
    let said: Vec<&str> = now
        .iter()
        .filter_map(|what| match what {
            event::What::PointCaptured(captured) => Some(captured.point.as_str()),
            event::What::PointReady(ready) => Some(ready.point.as_str()),
            event::What::PointRemoved(removed) => Some(removed.point.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(said, ["pnt_c", "pnt_d", "pnt_a"]);
}

/// Two points changed in one change are told in the order of their ids,
/// as the pairing of two lists sorted what it gave, whatever order the
/// state holds them in.
#[test]
fn two_points_changed_in_one_change_are_told_in_the_order_of_their_ids() {
    let point = |id: &str, ready: bool| virtax_machine::proto::Point {
        id: String::from(id),
        of: String::from("mch_1"),
        ready,
        ..Default::default()
    };
    let mut before = State::default();
    set_points(
        &mut before,
        vec![
            point("pnt_c", false),
            point("pnt_b", false),
            point("pnt_a", false),
        ],
    );
    let mut after = State::default();
    set_points(
        &mut after,
        vec![
            point("pnt_c", true),
            point("pnt_b", false),
            point("pnt_a", true),
        ],
    );
    let now = differences(&before, &after);
    assert_eq!(now, differences_at_d6666079(&before, &after));
    let ready: Vec<&str> = now
        .iter()
        .filter_map(|what| match what {
            event::What::PointReady(ready) => Some(ready.point.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(ready, ["pnt_a", "pnt_c"]);
}
