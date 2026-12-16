use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::Hash;
use std::iter;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aya::maps::{Array, HashMap as Table, MapData, MapError};
use aya::programs::links::{FdLink, LinkOrder, PinnedLink};
use aya::programs::tc::{SchedClassifier, SchedClassifierLink, TcAttach, TcAttachType};
use aya::{Ebpf, EbpfError, EbpfLoader, Pod};
use tracing::{debug, info, warn};
use virtax_network_maps::{
    self as maps, Address, GENEVE_PORT, MOST_BLOCKS, MOST_NAME_SERVERS, names,
};

use crate::entries::{self, Located};
use crate::here::{self, Nodes, Watch};
use crate::netlink::{AddressChanges, Change, Kind, Netlink};
use crate::outside;
use crate::system;
use crate::{
    CardName, Connections, Edge, Error, HostKind, NetRoute, OutsideFlow, Place, Position,
    PublicFlow, Routes, Settings, TapName,
};

pub const TUNNEL: &str = "virtax-net-tun";
pub const DEVICE: &str = "virtax-net0";

const MAPS: [&str; 23] = [
    names::NETS,
    names::TAPS,
    names::HOSTS,
    names::UNDERLAYS,
    names::SERVICES,
    names::NODES,
    names::BY_NODES,
    names::BY_NODES_MADE,
    names::WIDE,
    names::WIDE_HELD,
    names::FLOWS,
    names::PUBLIC,
    names::ENTERED,
    names::OPENED,
    names::LEFT,
    names::EGRESS,
    names::SEEN,
    names::CONFIG,
    names::TRACE,
    names::ANSWERS,
    names::ANSWERED_FROM,
    names::FROM_WORKER,
    names::SEGMENTS,
];
const GONE: [&str; 2] = ["VIRTAX_REPLIES", "VIRTAX_BACK"];
pub(crate) const TAPS: &str = "taps";
pub(crate) const EDGES: &str = "edges";

#[derive(Clone, Copy, Debug)]
enum Program {
    AtTheMachine,
    FromOtherHosts,
    FromThisHost,
    AtTheEdge,
    BackOut,
}

impl Program {
    const WORKER: [Self; 3] = [Self::AtTheMachine, Self::FromOtherHosts, Self::FromThisHost];
    const EDGE: [Self; 2] = [Self::AtTheEdge, Self::BackOut];
    const PINNED: [Self; 4] = [
        Self::FromOtherHosts,
        Self::FromThisHost,
        Self::AtTheEdge,
        Self::BackOut,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::AtTheMachine => "at_the_machine",
            Self::FromOtherHosts => "from_other_hosts",
            Self::FromThisHost => "from_this_host",
            Self::AtTheEdge => "at_the_edge",
            Self::BackOut => "back_out",
        }
    }
}

/// What a carry for a machine on its way added here: what undoing it
/// removes, and nothing else.
#[derive(Debug, Default, Clone)]
pub struct Carried {
    machines: Vec<Address>,
    flows_before: std::collections::HashSet<maps::FlowKey>,
    added: Vec<(&'static str, maps::FlowKey)>,
}

impl Carried {
    /// Adds what a later carry for the same machine added.
    pub fn with(mut self, later: Carried) -> Self {
        for machine in later.machines {
            if !self.machines.contains(&machine) {
                self.machines.push(machine);
            }
        }
        self.added.extend(later.added);
        self
    }
}

/// An apply longer than this says what it spent: whoever waited for the
/// network's lock meanwhile, an arriving machine's tap among them, waited
/// for it.
const SLOW_APPLY: std::time::Duration = std::time::Duration::from_millis(5);

pub struct Network {
    settings: Settings,
    pub(crate) ebpf: Ebpf,
    pub(crate) edge: Option<Ebpf>,
    pub(crate) netlink: Netlink,
    tunnel: u32,
    device: u32,
    /// The machine each address belonged to at the last apply.
    owners: HashMap<Ipv4Addr, String>,
    /// The nets here that let nothing out because their rules cannot be
    /// carried out, as the last apply left them.
    pub(crate) shut: crate::shut::Shut,
    /// Each tap set up here since this network was opened, and what for: the
    /// device it was set up on and the address its net carries. A tap asked
    /// for again as it was set up is left as it is.
    tapped: HashMap<TapName, Tapped>,
    /// The programs' drops by reason, as last asked.
    dropped: Vec<u64>,
    /// The nodes' and this host's own addresses, as the programs see them.
    nodes: Arc<Mutex<Nodes>>,
    /// The addresses the outside card's translation was last written for:
    /// every net the routes name, wherever it is. A move changes none of
    /// them, so a move's applies write nothing; none until the first write,
    /// and none again after a write that failed.
    translated: Option<BTreeSet<Ipv4Addr>>,
    /// How many times the translation was written, for the tests.
    pub(crate) translations: u64,
    _watch: Watch,
}

/// What the packet programs counted over a while.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Counted {
    /// The packets dropped, by the reason's name.
    pub dropped: Vec<(&'static str, u64)>,
    /// The answers carried back through the ingress node instead of leaving
    /// from this worker, by the reason's name: delivered, not dropped.
    pub carried_back: Vec<(&'static str, u64)>,
}

/// What a tap was set up as: the device's index, its program attached to
/// that device's ingress and its entry in the taps' map, for `address`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Tapped {
    index: u32,
    address: Ipv4Addr,
}

/// The addresses whose connections are to be forgotten once `routes` apply
/// over `before`: those that no longer have a net in the routes, and those
/// whose net now belongs to another machine. An owner nobody named is
/// never taken for a change.
pub(crate) fn no_longer_theirs(
    before: &HashMap<Ipv4Addr, String>,
    routes: &[NetRoute],
) -> Vec<Ipv4Addr> {
    let now: HashMap<Ipv4Addr, &str> = routes
        .iter()
        .map(|net| (net.address, net.owner.as_str()))
        .collect();
    let mut gone: Vec<Ipv4Addr> = before
        .iter()
        .filter(|(address, owner)| match now.get(*address) {
            None => true,
            Some(now) => !now.is_empty() && !owner.is_empty() && now != owner,
        })
        .map(|(address, _)| *address)
        .collect();
    gone.sort();
    gone
}

impl Network {
    pub fn open(settings: Settings) -> Result<Self, Error> {
        if settings.name_servers.len() > MOST_NAME_SERVERS {
            return Err(Error::NameServers(settings.name_servers.len()));
        }
        if settings.answered_from.len() > MOST_BLOCKS {
            return Err(Error::AnsweredFrom(settings.answered_from.len()));
        }
        if !settings.addresses.holds_host(settings.gateway) {
            return Err(Error::Gateway {
                gateway: settings.gateway,
                addresses: settings.addresses,
            });
        }
        let mut netlink = Netlink::open()?;
        system::look_at_the_host();
        let tunnel = device(&mut netlink, TUNNEL, Kind::Tunnel { port: GENEVE_PORT })?;
        system::unchecked(TUNNEL);
        let device = device(&mut netlink, DEVICE, Kind::Dummy)?;
        netlink.set(
            device,
            Change::Hardware(maps::hardware(settings.gateway.octets())),
        )?;
        netlink.add_address(device, settings.gateway)?;

        let taps = settings.pins.join(TAPS);
        std::fs::create_dir_all(&taps).map_err(|source| Error::File {
            action: "making",
            path: taps,
            source,
        })?;
        if !system::is_bpf(&settings.pins)? {
            return Err(Error::NotBpf(settings.pins));
        }
        let ebpf = load(&settings.pins, crate::programs(), &Program::WORKER)?;
        let changes = AddressChanges::subscribe()?;
        let here = netlink.every_address()?;
        let nodes = Arc::new(Mutex::new(Nodes::open(&settings.pins, &here)?));
        info!(
            addresses = here.addresses.len(),
            ranges = here.ranges.len(),
            "the host's own addresses are kept from the machines before any program is attached"
        );
        let watch = Watch::start(Arc::clone(&nodes), changes);
        let mut network = Self {
            ebpf,
            edge: None,
            netlink,
            tunnel,
            device,
            settings,
            owners: HashMap::new(),
            shut: crate::shut::Shut::default(),
            tapped: HashMap::new(),
            dropped: Vec::new(),
            nodes,
            translated: None,
            translations: 0,
            _watch: watch,
        };
        network.configure()?;
        attach(
            &mut network.ebpf,
            Program::FromOtherHosts,
            Hook::new(tunnel, TcAttachType::Ingress, Order::Last),
            &network.settings.pins.join(Program::FromOtherHosts.name()),
        )?;
        attach(
            &mut network.ebpf,
            Program::FromThisHost,
            Hook::new(device, TcAttachType::Egress, Order::Last),
            &network.settings.pins.join(Program::FromThisHost.name()),
        )?;
        if let Some(outside) = &network.settings.outside {
            outside::keep(&outside.card)?;
        }
        network.edge = match network.settings.edges.as_slice() {
            [] => {
                take_the_edge_away(&network.settings.pins)?;
                None
            }
            edges => Some(open_edge(&network.settings.pins, edges, tunnel)?),
        };
        info!(pins = %network.settings.pins.display(), tunnel, device, "the network is open");
        Ok(network)
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    fn configure(&mut self) -> Result<(), Error> {
        let mut name_servers = [[0; 4]; MOST_NAME_SERVERS];
        for (slot, server) in name_servers.iter_mut().zip(&self.settings.name_servers) {
            *slot = server.octets();
        }
        let config = maps::Config {
            gateway: self.settings.gateway.octets(),
            mask: self.settings.addresses.mask().octets(),
            this: self.settings.this.octets(),
            underlay: self.settings.underlay.octets(),
            tunnel: self.tunnel,
            device: self.device,
            mtu: self.settings.mtu,
            servers: u8::try_from(self.settings.name_servers.len())
                .map_err(|_| Error::NameServers(self.settings.name_servers.len()))?,
            flags: 0,
            name_servers,
        };
        let failed = |source| Error::Map {
            name: names::CONFIG,
            source,
        };
        let map = self
            .ebpf
            .map_mut(names::CONFIG)
            .ok_or(Error::NoMap(names::CONFIG))?;
        let mut array: Array<&mut MapData, maps::Config> = Array::try_from(map).map_err(failed)?;
        array.set(0, &config, 0).map_err(failed)?;
        let answered_from = entries::blocks(&self.settings.answered_from)
            .ok_or(Error::AnsweredFrom(self.settings.answered_from.len()))?;
        let failed = |source| Error::Map {
            name: names::ANSWERED_FROM,
            source,
        };
        let map = self
            .ebpf
            .map_mut(names::ANSWERED_FROM)
            .ok_or(Error::NoMap(names::ANSWERED_FROM))?;
        let mut array: Array<&mut MapData, maps::Blocks> = Array::try_from(map).map_err(failed)?;
        array.set(0, &answered_from, 0).map_err(failed)?;
        let gone = self.forget_answers_outside()?;
        if gone > 0 {
            info!(
                gone,
                "answers kept under public addresses no longer in this worker's ranges whose answers leave from it go back through the ingress node"
            );
        }
        Ok(())
    }

    /// Forgets every flow's answers kept under a public address outside this
    /// worker's ranges whose answers leave from it, and says how many: the
    /// map outlives the program, and the ranges may have shrunk since.
    fn forget_answers_outside(&mut self) -> Result<usize, Error> {
        let failed = |source| Error::Map {
            name: names::ANSWERS,
            source,
        };
        let mut answers = table::<maps::FlowKey, maps::Back>(&mut self.ebpf, names::ANSWERS)?;
        let outside: Vec<maps::FlowKey> = answers
            .iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(failed)?
            .into_iter()
            .filter(|(_, public)| {
                let address = Ipv4Addr::from(public.address);
                !self
                    .settings
                    .answered_from
                    .iter()
                    .any(|block| block.contains(address))
            })
            .map(|(key, _)| key)
            .collect();
        for key in &outside {
            let _ = answers.remove(key);
        }
        Ok(outside.len())
    }

    /// Has tap `name` carry the net of `address`: the device made when it is
    /// not there, set up, its program attached and its entry in the taps'
    /// map. A tap set up here as asked, on the device that is there now, is
    /// left as it is: nothing is set or attached again. A tap set up here on
    /// a device that is gone since has that device's entry taken away.
    pub fn tap(&mut self, name: &TapName, address: Ipv4Addr) -> Result<u32, Error> {
        let started = std::time::Instant::now();
        let there = system::index(name.as_str());
        if let Some(tapped) = self.tapped.get(name)
            && tapped.address == address
            && there == Some(tapped.index)
        {
            system::unchecked(name.as_str());
            info!(tap = %name, index = tapped.index, %address, took_us = started.elapsed().as_micros(), "the tap carries its net as it was set up: nothing is done again");
            return Ok(tapped.index);
        }
        if let Some(before) = self.tapped.remove(name)
            && there != Some(before.index)
        {
            match table::<u32, maps::Tap>(&mut self.ebpf, names::TAPS)?.remove(&before.index) {
                Ok(()) | Err(MapError::KeyNotFound) => {}
                Err(source) => {
                    return Err(Error::Map {
                        name: names::TAPS,
                        source,
                    });
                }
            }
        }
        if there.is_none() {
            system::make_tap(name)?;
        }
        let index = system::index(name.as_str()).ok_or_else(|| Error::NoTap(name.clone()))?;
        system::unchecked(name.as_str());
        let made = started.elapsed();
        self.netlink.set(
            index,
            Change::Hardware(maps::hardware(self.settings.gateway.octets())),
        )?;
        self.netlink.set(index, Change::Mtu(self.settings.mtu))?;
        quiet(&mut self.netlink, index);
        self.netlink.set(index, Change::Up)?;
        let set = started.elapsed();
        let pin = self.settings.pins.join(TAPS).join(name.as_str());
        attach(
            &mut self.ebpf,
            Program::AtTheMachine,
            Hook::new(index, TcAttachType::Ingress, Order::Last),
            &pin,
        )?;
        table::<u32, maps::Tap>(&mut self.ebpf, names::TAPS)?
            .insert(
                &index,
                &maps::Tap {
                    address: address.octets(),
                },
                0,
            )
            .map_err(|source| Error::Map {
                name: names::TAPS,
                source,
            })?;
        self.tapped.insert(name.clone(), Tapped { index, address });
        let attached = started.elapsed();
        info!(
            tap = %name,
            index,
            %address,
            made = there.is_none(),
            made_us = made.as_micros(),
            netlink_us = set.saturating_sub(made).as_micros(),
            attach_us = attached.saturating_sub(set).as_micros(),
            "the tap carries its net"
        );
        Ok(index)
    }

    /// Lets each queue of tap `name` hold `frames` frames unread before it
    /// drops what arrives: what a machine on its way waits for.
    pub fn lengthen(&mut self, name: &TapName, frames: u32) -> Result<(), Error> {
        let index = system::index(name.as_str()).ok_or_else(|| Error::NoTap(name.clone()))?;
        self.netlink.set(index, Change::QueueLength(frames))?;
        info!(tap = %name, frames, "the tap's queues hold more");
        Ok(())
    }

    pub fn untap(&mut self, name: &TapName) -> Result<(), Error> {
        self.tapped.remove(name);
        if let Some(index) = system::index(name.as_str()) {
            let removed = table::<u32, maps::Tap>(&mut self.ebpf, names::TAPS)?.remove(&index);
            match removed {
                Ok(()) | Err(MapError::KeyNotFound) => {}
                Err(source) => {
                    return Err(Error::Map {
                        name: names::TAPS,
                        source,
                    });
                }
            }
            self.netlink.remove(index)?;
        }
        unpin(&self.settings.pins.join(TAPS).join(name.as_str()))?;
        info!(tap = %name, "the tap is gone");
        Ok(())
    }

    fn locate(place: &Place) -> Result<Located, Error> {
        match place {
            Place::Here { tap } => system::index(tap.as_str())
                .map(|tap| Located::Here { tap })
                .ok_or_else(|| Error::NoTap(tap.clone())),
            Place::On { worker } => Ok(Located::There { worker: *worker }),
        }
    }

    /// The outside card and the nets its translation was last written for:
    /// what a look at the host, outside the network's lock, compares the
    /// host's table with. None without an outside card or a write yet.
    pub fn outside_written(&self) -> Option<(CardName, BTreeSet<Ipv4Addr>)> {
        let outside = self.settings.outside.as_ref()?;
        Some((outside.card.clone(), self.translated.clone()?))
    }

    /// Writes the outside card's table and its translation again, for the
    /// nets last written: after the host lost them behind the worker.
    pub fn outside_again(&mut self) -> Result<(), Error> {
        let (Some(outside), Some(nets)) = (&self.settings.outside, &self.translated) else {
            return Ok(());
        };
        outside::keep(&outside.card)?;
        self.translations += 1;
        outside::translate(nets.iter().copied())
    }

    pub fn apply(&mut self, routes: &Routes) -> Result<(), Error> {
        let started = std::time::Instant::now();
        if self.edge.is_none() && !routes.public.is_empty() {
            return Err(Error::NoEdge);
        }
        let public = entries::public_ports(&routes.public)?;
        let mut nets = HashMap::new();
        let mut located_nets = Vec::new();
        let mut untapped = None;
        for net in &routes.nets {
            let address = net.address.octets();
            let located = match Self::locate(&net.place) {
                Ok(located) => located,
                Err(Error::NoTap(tap)) => {
                    untapped.get_or_insert(tap);
                    continue;
                }
                Err(error) => return Err(error),
            };
            nets.insert(
                address,
                entries::net(entries::number(&net.network), located, net.at, false),
            );
            located_nets.push(net);
        }
        let (egresses, closed) = entries::egresses(located_nets);
        self.shut.say(&closed);
        let this = maps::Host {
            underlay: self.settings.underlay.octets(),
            kind: maps::host::THIS,
            _pad: [0; 3],
        };
        let mut hosts = HashMap::from([(self.settings.this.octets(), this)]);
        for host in &routes.hosts {
            let kind = match host.kind {
                _ if host.address == self.settings.this => maps::host::THIS,
                HostKind::Worker => maps::host::WORKER,
                HostKind::Ingress => maps::host::INGRESS,
            };
            hosts.insert(
                host.address.octets(),
                maps::Host {
                    underlay: host.underlay.octets(),
                    kind,
                    _pad: [0; 3],
                },
            );
        }
        let underlays: HashMap<Address, maps::Host> =
            hosts.values().map(|host| (host.underlay, *host)).collect();
        let services: HashMap<Address, u8> = iter::once(self.settings.gateway)
            .chain(routes.services.iter().copied())
            .map(|address| (address.octets(), 1))
            .collect();
        bring(&mut self.ebpf, names::NETS, &nets, entries::replaces)?;
        let gone = no_longer_theirs(&self.owners, &routes.nets);
        if !gone.is_empty() {
            let forgotten = self.forget_connections_of(&gone)?;
            info!(addresses = ?gone, forgotten, "the connections of addresses that left their machine are forgotten");
        }
        self.owners = routes
            .nets
            .iter()
            .filter(|net| !net.owner.is_empty())
            .map(|net| (net.address, net.owner.clone()))
            .collect();
        bring(&mut self.ebpf, names::EGRESS, &egresses, entries::always)?;
        bring(&mut self.ebpf, names::HOSTS, &hosts, entries::always)?;
        bring(
            &mut self.ebpf,
            names::UNDERLAYS,
            &underlays,
            entries::always,
        )?;
        bring(&mut self.ebpf, names::SERVICES, &services, entries::always)?;
        let nodes: HashSet<Address> = routes
            .nodes
            .iter()
            .map(Ipv4Addr::octets)
            .chain(hosts.keys().copied())
            .collect();
        here::lock(&self.nodes).nodes(nodes)?;
        if let Some(edge) = &mut self.edge {
            let from_worker = entries::from_worker(&routes.public, &self.settings.answered_from);
            bring(edge, names::FROM_WORKER, &from_worker, entries::always)?;
            let segments = entries::segments(&routes.public, &self.settings.largest_segments);
            bring(edge, names::SEGMENTS, &segments, entries::always)?;
            bring(edge, names::PUBLIC, &public, entries::always)?;
        }

        let mapped = started.elapsed();
        let routed: HashMap<Ipv4Addr, ()> = self
            .netlink
            .routes(self.device)?
            .into_iter()
            .map(|address| (address, ()))
            .collect();
        let wanted: HashMap<Ipv4Addr, ()> =
            routes.nets.iter().map(|net| (net.address, ())).collect();
        let changes = entries::changes(&routed, &wanted, entries::always);
        for (address, ()) in &changes.put {
            self.netlink
                .add_route(self.device, *address, self.settings.this)?;
        }
        for address in &changes.remove {
            self.netlink.remove_route(self.device, *address)?;
        }
        debug!(
            added = changes.put.len(),
            removed = changes.remove.len(),
            "routes to the nets"
        );

        let held: HashMap<Ipv4Addr, ()> = self
            .netlink
            .addresses(self.device)?
            .into_iter()
            .map(|address| (address, ()))
            .collect();
        let wanted: HashMap<Ipv4Addr, ()> = iter::once(self.settings.gateway)
            .chain(routes.services.iter().copied())
            .map(|address| (address, ()))
            .collect();
        let changes = entries::changes(&held, &wanted, entries::always);
        for (address, ()) in &changes.put {
            self.netlink.add_address(self.device, *address)?;
        }
        for address in &changes.remove {
            self.netlink.remove_address(self.device, *address)?;
        }
        debug!(
            added = changes.put.len(),
            removed = changes.remove.len(),
            "addresses of the host services"
        );
        let linked = started.elapsed();
        if self.settings.outside.is_some() {
            let nets: BTreeSet<Ipv4Addr> = routes.nets.iter().map(|net| net.address).collect();
            if self.translated.as_ref() != Some(&nets) {
                self.translated = None;
                self.translations += 1;
                outside::translate(nets.iter().copied())?;
                self.translated = Some(nets);
            }
        }
        let took = started.elapsed();
        if took > SLOW_APPLY {
            info!(
                took_us = took.as_micros(),
                maps_us = mapped.as_micros(),
                netlink_us = linked.saturating_sub(mapped).as_micros(),
                nft_us = took.saturating_sub(linked).as_micros(),
                "an apply took long, and held the network's lock as long: its maps, its routes and addresses, its nft"
            );
        }
        match untapped {
            Some(tap) => Err(Error::NoTap(tap)),
            None => Ok(()),
        }
    }

    pub fn moved(&mut self, address: Ipv4Addr, place: &Place, at: Position) -> Result<(), Error> {
        let located = Self::locate(place)?;
        let failed = |source| Error::Map {
            name: names::NETS,
            source,
        };
        let mut nets = table::<Address, maps::Net>(&mut self.ebpf, names::NETS)?;
        let network = match nets.get(&address.octets(), 0) {
            Ok(net) => net.network,
            Err(MapError::KeyNotFound) => return Err(Error::NoNet(address)),
            Err(source) => return Err(failed(source)),
        };
        let entry = entries::net(network, located, at, true);
        nets.insert(&address.octets(), &entry, 0).map_err(failed)?;
        info!(%address, ?place, at = at.0, "the net moved");
        Ok(())
    }

    /// Forgets every connection this worker keeps for the machines at
    /// `addresses`: its public flows, the flows it opened, and those left
    /// behind. Says how many entries went.
    pub fn forget_connections_of(&mut self, addresses: &[Ipv4Addr]) -> Result<usize, Error> {
        let machines: Vec<Address> = addresses.iter().map(Ipv4Addr::octets).collect();
        Ok(
            forget_in::<maps::Through>(&mut self.ebpf, names::FLOWS, &machines)?
                + forget_in::<maps::Back>(&mut self.ebpf, names::ANSWERS, &machines)?
                + forget_in::<u64>(&mut self.ebpf, names::OPENED, &machines)?
                + forget_in::<maps::Left>(&mut self.ebpf, names::LEFT, &machines)?,
        )
    }

    /// What the packet programs counted since this was last asked: what
    /// they dropped, by the reason's name, only the reasons that dropped
    /// any, and apart from it the answers they carried back through the
    /// ingress node though it named a public port, which are delivered and
    /// not dropped. The first answer is everything since the programs were
    /// loaded.
    pub fn drops_since(&mut self) -> Counted {
        let most = virtax_network_maps::reason::MOST;
        let mut now = vec![0_u64; most as usize];
        for ebpf in std::iter::once(&self.ebpf).chain(self.edge.as_ref()) {
            let Some(map) = ebpf.map(names::DROPS) else {
                continue;
            };
            let Ok(counts) = aya::maps::PerCpuArray::<_, u64>::try_from(map) else {
                continue;
            };
            for (reason, total) in (0..most).zip(now.iter_mut()) {
                if let Ok(values) = counts.get(&reason, 0) {
                    *total += values.iter().sum::<u64>();
                }
            }
        }
        let before = std::mem::replace(&mut self.dropped, now);
        let mut counted = Counted::default();
        for (reason, total) in self.dropped.iter().enumerate() {
            let since = total.saturating_sub(before.get(reason).copied().unwrap_or(0));
            let Ok(reason) = u32::try_from(reason) else {
                continue;
            };
            let named = (maps::reason::name(reason), since);
            match reason {
                _ if since == 0 => {}
                _ if maps::reason::CARRIED_BACK.contains(&reason) => {
                    counted.carried_back.push(named);
                }
                _ => counted.dropped.push(named),
            }
        }
        counted
    }

    pub fn connections(&mut self, address: Ipv4Addr) -> Result<Connections, Error> {
        let machine = address.octets();
        let now = system::monotonic();
        let answers: HashMap<maps::FlowKey, maps::Back> =
            entries_of::<maps::Back>(&mut self.ebpf, names::ANSWERS, machine)?
                .into_iter()
                .collect();
        let public = entries_of::<maps::Through>(&mut self.ebpf, names::FLOWS, machine)?
            .into_iter()
            .filter_map(|(key, through)| {
                Some(PublicFlow {
                    flow: entries::flow(&key)?,
                    ingress: Ipv4Addr::from(through.ingress),
                    answers: answers.get(&key).map(|public| {
                        SocketAddrV4::new(public.address.into(), u16::from_be_bytes(public.port))
                    }),
                })
            })
            .collect();
        let card_of = self.settings.underlay;
        let mut outside: Vec<OutsideFlow> =
            entries_of::<u64>(&mut self.ebpf, names::OPENED, machine)?
                .into_iter()
                .filter_map(|(key, last)| {
                    Some(OutsideFlow {
                        flow: entries::flow(&key)?,
                        card_of,
                        idle: now.saturating_sub(Duration::from_nanos(last)),
                        left: None,
                    })
                })
                .collect();
        outside.extend(
            entries_of::<maps::Left>(&mut self.ebpf, names::LEFT, machine)?
                .into_iter()
                .filter_map(|(key, left)| {
                    let until = Duration::from_nanos(left.until);
                    Some(OutsideFlow {
                        flow: entries::flow(&key)?,
                        card_of: Ipv4Addr::from(left.worker),
                        idle: Duration::ZERO,
                        left: Some(until.checked_sub(now).filter(|left| !left.is_zero())?),
                    })
                }),
        );
        Ok(Connections { public, outside })
    }

    pub fn carry(&mut self, connections: &Connections, left_behind: Duration) -> Result<(), Error> {
        self.carry_for(&[], connections, left_behind).map(drop)
    }

    /// Carries `connections` here for a machine at `addresses` that is on
    /// its way, and says what that added: the public flows the machine had
    /// here before, and each outside flow this carry made here and that was
    /// not here already. [`Network::uncarry`] undoes exactly that.
    pub fn carry_for(
        &mut self,
        addresses: &[Ipv4Addr],
        connections: &Connections,
        left_behind: Duration,
    ) -> Result<Carried, Error> {
        let mut carried = Carried {
            machines: addresses.iter().map(|address| address.octets()).collect(),
            ..Carried::default()
        };
        for machine in &carried.machines {
            carried.flows_before.extend(
                entries_of::<maps::Through>(&mut self.ebpf, names::FLOWS, *machine)?
                    .into_iter()
                    .map(|(key, _)| key),
            );
        }
        let now = system::monotonic();
        {
            let mut flows = table::<maps::FlowKey, maps::Through>(&mut self.ebpf, names::FLOWS)?;
            for public in &connections.public {
                let through = maps::Through {
                    ingress: public.ingress.octets(),
                };
                flows
                    .insert(&entries::flow_key(&public.flow), &through, 0)
                    .map_err(|source| Error::Map {
                        name: names::FLOWS,
                        source,
                    })?;
            }
        }
        let refused = self.carry_answers(&connections.public)?;
        let this = self.settings.underlay;
        for outside in &connections.outside {
            let key = entries::flow_key(&outside.flow);
            let left = outside.left.unwrap_or(left_behind).min(left_behind);
            if outside.idle >= left_behind || left.is_zero() {
                continue;
            }
            if outside.card_of == this {
                let last = now.saturating_sub(outside.idle);
                let mut opened = table::<maps::FlowKey, u64>(&mut self.ebpf, names::OPENED)?;
                if matches!(opened.get(&key, 0), Err(MapError::KeyNotFound)) {
                    carried.added.push((names::OPENED, key));
                }
                opened
                    .insert(&key, &nanos(last), 0)
                    .map_err(|source| Error::Map {
                        name: names::OPENED,
                        source,
                    })?;
                continue;
            }
            let entry = maps::Left {
                worker: outside.card_of.octets(),
                _pad: [0; 4],
                until: nanos(now + left),
            };
            let mut lefts = table::<maps::FlowKey, maps::Left>(&mut self.ebpf, names::LEFT)?;
            if matches!(lefts.get(&key, 0), Err(MapError::KeyNotFound)) {
                carried.added.push((names::LEFT, key));
            }
            lefts.insert(&key, &entry, 0).map_err(|source| Error::Map {
                name: names::LEFT,
                source,
            })?;
        }
        info!(
            public = connections.public.len(),
            outside = connections.outside.len(),
            refused,
            added = carried.added.len(),
            left_behind = left_behind.as_secs(),
            "connections carried"
        );
        Ok(carried)
    }

    /// Has the carried public flows whose answers left from the worker they
    /// come from leave from this one, under the same public port, where that
    /// port's address lies in this worker's own ranges whose answers leave
    /// from the worker; the others' answers go back through the ingress
    /// node. Says how many that refused.
    fn carry_answers(&mut self, public: &[PublicFlow]) -> Result<usize, Error> {
        let mut answers = table::<maps::FlowKey, maps::Back>(&mut self.ebpf, names::ANSWERS)?;
        let mut refused = 0;
        for flow in public {
            let key = entries::flow_key(&flow.flow);
            let ours = flow.answers.filter(|under| {
                self.settings
                    .answered_from
                    .iter()
                    .any(|block| block.contains(*under.ip()))
            });
            let done = match ours {
                Some(under) => answers.insert(&key, &entries::back(under), 0),
                None => {
                    refused += usize::from(flow.answers.is_some());
                    match answers.get(&key, 0) {
                        Ok(_) => answers.remove(&key),
                        Err(_) => Ok(()),
                    }
                }
            };
            done.map_err(|source| Error::Map {
                name: names::ANSWERS,
                source,
            })?;
        }
        if refused > 0 {
            warn!(
                refused,
                "carried answers under public addresses in none of this worker's ranges whose answers leave from it go back through the ingress node"
            );
        }
        Ok(refused)
    }

    /// Undoes what `carried` says a carry added, for a machine that does not
    /// come after all: every public flow of its addresses that was not here
    /// before the carry, whether carried or entered since by packets that
    /// waited here, and each outside flow the carry made. What the machine
    /// left here from an earlier stay stays. Says how many were removed.
    pub fn uncarry(&mut self, carried: &Carried) -> Result<usize, Error> {
        let mut removed = 0;
        let mut public = Vec::new();
        for machine in &carried.machines {
            public.extend(
                entries_of::<maps::Through>(&mut self.ebpf, names::FLOWS, *machine)?
                    .into_iter()
                    .map(|(key, _)| key)
                    .filter(|key| !carried.flows_before.contains(key)),
            );
        }
        {
            let mut flows = table::<maps::FlowKey, maps::Through>(&mut self.ebpf, names::FLOWS)?;
            for key in &public {
                removed += usize::from(flows.remove(key).is_ok());
            }
        }
        {
            let mut answers = table::<maps::FlowKey, maps::Back>(&mut self.ebpf, names::ANSWERS)?;
            for key in &public {
                let _ = answers.remove(key);
            }
        }
        for (name, key) in &carried.added {
            let gone = match *name {
                names::OPENED => table::<maps::FlowKey, u64>(&mut self.ebpf, name)?.remove(key),
                _ => table::<maps::FlowKey, maps::Left>(&mut self.ebpf, name)?.remove(key),
            };
            removed += usize::from(gone.is_ok());
        }
        info!(
            removed,
            "what was carried for a machine that does not come is undone"
        );
        Ok(removed)
    }

    pub fn seen(&mut self) -> Result<Vec<(Ipv4Addr, Duration)>, Error> {
        let taps: Vec<Address> = table::<u32, maps::Tap>(&mut self.ebpf, names::TAPS)?
            .iter()
            .map(|entry| entry.map(|(_, tap)| tap.address))
            .collect::<Result<_, _>>()
            .map_err(|source| Error::Map {
                name: names::TAPS,
                source,
            })?;
        let seen = table::<Address, u64>(&mut self.ebpf, names::SEEN)?;
        let now = system::monotonic();
        let mut ago = Vec::with_capacity(taps.len());
        for address in taps {
            match seen.get(&address, 0) {
                Ok(at) => ago.push((
                    Ipv4Addr::from(address),
                    now.saturating_sub(Duration::from_nanos(at)),
                )),
                Err(MapError::KeyNotFound) => {}
                Err(source) => {
                    return Err(Error::Map {
                        name: names::SEEN,
                        source,
                    });
                }
            }
        }
        Ok(ago)
    }

    pub fn remove(mut self) -> Result<(), Error> {
        let taps = self.settings.pins.join(TAPS);
        let pinned = std::fs::read_dir(&taps).map_err(|source| Error::File {
            action: "reading",
            path: taps.clone(),
            source,
        })?;
        for entry in pinned {
            let entry = entry.map_err(|source| Error::File {
                action: "reading",
                path: taps.clone(),
                source,
            })?;
            match entry.file_name().to_str().map(str::parse::<TapName>) {
                Some(Ok(tap)) => self.untap(&tap)?,
                _ => unpin(&entry.path())?,
            }
        }
        if self.settings.outside.is_some() {
            outside::remove()?;
        }
        self.netlink.remove(self.tunnel)?;
        self.netlink.remove(self.device)?;
        detach_the_edge(&self.settings.pins)?;
        for program in Program::PINNED {
            unpin(&self.settings.pins.join(program.name()))?;
        }
        for name in MAPS.iter().chain(&GONE) {
            unpin(&self.settings.pins.join(name))?;
        }
        for directory in [&taps, &self.settings.pins] {
            std::fs::remove_dir(directory).map_err(|source| Error::File {
                action: "removing",
                path: directory.clone(),
                source,
            })?;
        }
        info!(pins = %self.settings.pins.display(), "the network is removed");
        Ok(())
    }
}

fn load(pins: &Path, object: &[u8], programs: &[Program]) -> Result<Ebpf, Error> {
    for name in GONE {
        unpin(&pins.join(name))?;
    }
    let paths: Vec<(&str, PathBuf)> = MAPS.iter().map(|name| (*name, pins.join(name))).collect();
    let mut replaced = Vec::new();
    let mut ebpf = loop {
        let mut loader = EbpfLoader::new();
        for (name, path) in &paths {
            loader.map_pin_path(name, path.as_path());
        }
        match loader.load(object) {
            Ok(ebpf) => break ebpf,
            Err(EbpfError::MapError(MapError::IncompatiblePinnedMap {
                name,
                property,
                expected,
                actual,
            })) if !replaced.contains(&name) => {
                warn!(
                    map = name,
                    property, expected, actual, "a pinned map of another layout: made anew"
                );
                unpin(&pins.join(&name))?;
                replaced.push(name);
            }
            Err(source) => return Err(Error::Load(source)),
        }
    };
    for program in programs {
        classifier(&mut ebpf, *program)?
            .load()
            .map_err(|source| Error::Program {
                name: program.name(),
                source,
            })?;
    }
    Ok(ebpf)
}

fn open_edge(pins: &Path, edges: &[Edge], tunnel: u32) -> Result<Ebpf, Error> {
    let cards = edges
        .iter()
        .map(|edge| {
            system::index(edge.card.as_str())
                .map(|index| (&edge.card, index))
                .ok_or_else(|| Error::NoDevice(edge.card.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    system::look_at_the_tunnel(TUNNEL);
    let mut edge = load(pins, crate::edge_programs(), &Program::EDGE)?;
    attach(
        &mut edge,
        Program::BackOut,
        Hook::new(tunnel, TcAttachType::Ingress, Order::First),
        &pins.join(Program::BackOut.name()),
    )?;
    let directory = pins.join(EDGES);
    std::fs::create_dir_all(&directory).map_err(|source| Error::File {
        action: "making",
        path: directory.clone(),
        source,
    })?;
    for (card, index) in &cards {
        attach(
            &mut edge,
            Program::AtTheEdge,
            Hook::new(*index, TcAttachType::Ingress, Order::Last),
            &directory.join(edge_pin(card)),
        )?;
        info!(%card, index, tunnel, "the edge carries the public ports that arrive on the card");
    }
    system::detach(&pins.join(Program::AtTheEdge.name()))?;
    for pin in pinned_in(&directory)? {
        let kept = pin
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| cards.iter().any(|(card, _)| edge_pin(card) == name));
        if !kept {
            system::detach(&pin)?;
            info!(pin = %pin.display(), "the edge left a card no longer given");
        }
    }
    Ok(edge)
}

pub(crate) fn edge_pin(card: &CardName) -> String {
    card.as_str().replace('.', ":")
}

fn pinned_in(directory: &Path) -> Result<Vec<PathBuf>, Error> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(Error::File {
                action: "reading",
                path: directory.to_owned(),
                source,
            });
        }
    };
    entries
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .map_err(|source| Error::File {
                    action: "reading",
                    path: directory.to_owned(),
                    source,
                })
        })
        .collect()
}

fn detach_the_edge(pins: &Path) -> Result<(), Error> {
    for program in Program::EDGE {
        system::detach(&pins.join(program.name()))?;
    }
    let directory = pins.join(EDGES);
    for pin in pinned_in(&directory)? {
        system::detach(&pin)?;
    }
    match std::fs::remove_dir(&directory) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(Error::File {
            action: "removing",
            path: directory,
            source,
        }),
    }
}

fn take_the_edge_away(pins: &Path) -> Result<(), Error> {
    detach_the_edge(pins)?;
    for name in [names::PUBLIC, names::ENTERED] {
        let path = pins.join(name);
        if path.exists() {
            unpin(&path)?;
            info!(map = name, "no edge: unpinned");
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Order {
    First,
    Last,
}

impl Order {
    fn link(self) -> LinkOrder {
        match self {
            Self::First => LinkOrder::first(),
            Self::Last => LinkOrder::last(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Hook {
    index: u32,
    kind: TcAttachType,
    order: Order,
}

impl Hook {
    const fn new(index: u32, kind: TcAttachType, order: Order) -> Self {
        Self { index, kind, order }
    }

    fn holds(self, program: Program, link: &FdLink, pin: &Path) -> Result<bool, Error> {
        let id = link
            .info()
            .map_err(|source| Error::Link {
                path: pin.to_owned(),
                source,
            })?
            .program_id();
        let (_, attached) =
            SchedClassifier::query_tcx(self.index, self.kind).map_err(|source| Error::Program {
                name: program.name(),
                source,
            })?;
        Ok(attached.iter().any(|program| program.id() == id))
    }
}

fn pinned(program: Program, hook: Hook, pin: &Path) -> Result<Option<FdLink>, Error> {
    if !pin.exists() {
        return Ok(None);
    }
    let link = PinnedLink::from_pin(pin)
        .map_err(|source| Error::Link {
            path: pin.to_owned(),
            source,
        })?
        .unpin()
        .map_err(|source| Error::File {
            action: "unpinning",
            path: pin.to_owned(),
            source,
        })?;
    if hook.holds(program, &link, pin)? {
        return Ok(Some(link));
    }
    warn!(
        program = program.name(),
        index = hook.index,
        "the pinned link is not on this device: attaching anew"
    );
    Ok(None)
}

fn attach(ebpf: &mut Ebpf, program: Program, hook: Hook, pin: &Path) -> Result<(), Error> {
    let link = pinned(program, hook, pin)?;
    let classifier = classifier(ebpf, program)?;
    let failed = |source| Error::Program {
        name: program.name(),
        source,
    };
    let index = hook.index;
    let replaced = match link {
        Some(link) => {
            let replaced = SchedClassifierLink::try_from(link)
                .map_err(aya::programs::ProgramError::from)
                .and_then(|link| classifier.attach_to_link(link));
            match replaced {
                Ok(id) => {
                    debug!(
                        program = program.name(),
                        index, "the pinned link now runs the loaded program"
                    );
                    Some(id)
                }
                Err(error) => {
                    warn!(program = program.name(), index, error = %error, "the pinned link could not take the program: attaching anew");
                    None
                }
            }
        }
        None => None,
    };
    let id = match replaced {
        Some(id) => id,
        None => classifier
            .attach(
                index,
                TcAttach::Tcx {
                    attach_type: hook.kind,
                    order: hook.order.link(),
                },
            )
            .map_err(failed)?,
    };
    let link = FdLink::try_from(classifier.take_link(id).map_err(failed)?).map_err(|source| {
        Error::Link {
            path: pin.to_owned(),
            source,
        }
    })?;
    link.pin(pin).map_err(|source| Error::Pin {
        path: pin.to_owned(),
        source,
    })?;
    Ok(())
}

fn quiet(netlink: &mut Netlink, index: u32) {
    if let Err(error) = netlink.set(index, Change::NoIpv6) {
        warn!(index, error = %error, "the device keeps making IPv6 addresses of its own");
    }
}

fn device(netlink: &mut Netlink, name: &str, kind: Kind) -> Result<u32, Error> {
    let made = netlink.make(name, kind)?;
    let index = system::index(name).ok_or_else(|| Error::NoDevice(name.to_owned()))?;
    quiet(netlink, index);
    netlink.set(index, Change::Up)?;
    match made {
        true => info!(device = name, index, "made"),
        false => debug!(device = name, index, "kept"),
    }
    Ok(index)
}

fn classifier(ebpf: &mut Ebpf, program: Program) -> Result<&mut SchedClassifier, Error> {
    ebpf.program_mut(program.name())
        .ok_or(Error::NoProgram(program.name()))?
        .try_into()
        .map_err(|source| Error::Program {
            name: program.name(),
            source,
        })
}

pub(crate) fn table<'a, K: Pod, V: Pod>(
    ebpf: &'a mut Ebpf,
    name: &'static str,
) -> Result<Table<&'a mut MapData, K, V>, Error> {
    let map = ebpf.map_mut(name).ok_or(Error::NoMap(name))?;
    Table::try_from(map).map_err(|source| Error::Map { name, source })
}

fn bring<K, V>(
    ebpf: &mut Ebpf,
    name: &'static str,
    wanted: &HashMap<K, V>,
    replaces: impl Fn(&V, &V) -> bool,
) -> Result<(), Error>
where
    K: Pod + Eq + Hash,
    V: Pod + PartialEq,
{
    let failed = |source| Error::Map { name, source };
    let mut map = table::<K, V>(ebpf, name)?;
    let current: HashMap<K, V> = map.iter().collect::<Result<_, _>>().map_err(failed)?;
    let changes = entries::changes(&current, wanted, replaces);
    for (key, value) in &changes.put {
        map.insert(key, value, 0).map_err(failed)?;
    }
    for key in &changes.remove {
        match map.remove(key) {
            Ok(()) | Err(MapError::KeyNotFound) => {}
            Err(source) => return Err(failed(source)),
        }
    }
    debug!(
        map = name,
        put = changes.put.len(),
        removed = changes.remove.len(),
        "brought up to date"
    );
    Ok(())
}

fn nanos(at: Duration) -> u64 {
    u64::try_from(at.as_nanos()).unwrap_or(u64::MAX)
}

/// Removes every entry of map `name` whose machine is one of `machines`;
/// says how many.
fn forget_in<V: Pod>(
    ebpf: &mut Ebpf,
    name: &'static str,
    machines: &[Address],
) -> Result<usize, Error> {
    let mut table = table::<maps::FlowKey, V>(ebpf, name)?;
    let mut keys = Vec::new();
    for entry in table.keys() {
        match entry {
            Ok(key) if machines.contains(&key.machine) => keys.push(key),
            Ok(_) | Err(MapError::KeyNotFound) => {}
            Err(source) => return Err(Error::Map { name, source }),
        }
    }
    let mut forgotten = 0;
    for key in &keys {
        match table.remove(key) {
            Ok(()) => forgotten += 1,
            Err(MapError::KeyNotFound) => {}
            Err(source) => return Err(Error::Map { name, source }),
        }
    }
    Ok(forgotten)
}

fn entries_of<V: Pod>(
    ebpf: &mut Ebpf,
    name: &'static str,
    machine: Address,
) -> Result<Vec<(maps::FlowKey, V)>, Error> {
    let table = table::<maps::FlowKey, V>(ebpf, name)?;
    let mut found = Vec::new();
    for entry in table.iter() {
        match entry {
            Ok((key, value)) if key.machine == machine => found.push((key, value)),
            Ok(_) | Err(MapError::KeyNotFound) => {}
            Err(source) => return Err(Error::Map { name, source }),
        }
    }
    Ok(found)
}

fn unpin(path: &Path) -> Result<(), Error> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(Error::File {
            action: "removing",
            path: path.to_owned(),
            source,
        }),
    }
}

#[cfg(test)]
#[path = "owners_tests.rs"]
mod owners_tests;
