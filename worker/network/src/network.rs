use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::Hash;
use std::io::ErrorKind;
use std::iter;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aya::maps::lpm_trie::{Key, LpmTrie};
use aya::maps::{Array, HashMap as Table, MapData, MapError};
use aya::programs::links::{FdLink, LinkOrder, PinnedLink};
use aya::programs::tc::{SchedClassifier, SchedClassifierLink, TcAttach, TcAttachType};
use aya::{Ebpf, EbpfError, EbpfLoader, Pod};
use tracing::{debug, error, info, warn};
use virtax_network_maps::{
    self as maps, Address, GENEVE_PORT, MOST_BLOCKS, MOST_NAME_SERVERS, VXLAN_PORT, names,
};

use crate::entries::{self, Located};
use crate::here::{self, Nodes, Watch};
use crate::netlink::{AddressChanges, Change, Kind, Netlink};
use crate::system;
use crate::{
    CardName, ConnectedRoute, Connections, Edge, Endpoint, Error, HostKind, NetRoute, OutsideFlow,
    Place, Position, PublicFlow, Routes, Scope, Settings, TapName, Vni,
};
use crate::{boundary, naming, outside};

pub const TUNNEL: &str = "virtax-net-tun";
pub const DEVICE: &str = "virtax-net0";
pub const FABRIC_TUNNEL: &str = "virtax-net-fab";

const MAPS: [&str; 34] = [
    names::NAMES_DEVICES,
    names::NAMES_SCOPES,
    names::NETS,
    names::TAPS,
    names::SCOPED_NETS,
    names::SCOPED_TAPS,
    names::SCOPED_SEEN,
    names::SCOPED_EGRESS,
    names::SCOPES,
    names::RANGES,
    names::FABRIC,
    virtax_fabric_maps::LEARNED,
    virtax_fabric_maps::ENDPOINTS,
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
/// A single node's maps, which the worker's programs read: pinned where
/// `single-node up` pinned them, or the worker's own elsewhere.
const SINGLE_NODE_MAPS: [&str; 2] = [names::SINGLE_NODE_CONFIG, names::SINGLE_NODE_PORTS];
const GONE: [&str; 2] = ["VIRTAX_REPLIES", "VIRTAX_BACK"];
pub(crate) const TAPS: &str = "taps";
/// Where the links of the devices for names are pinned, each by its device's
/// name.
pub(crate) const NAMES: &str = "names";
pub(crate) const EDGES: &str = "edges";

#[derive(Clone, Copy, Debug)]
pub(crate) enum Program {
    AtTheMachine,
    AtTheConnectedMachine,
    FromTheFabric,
    FromTheNames,
    FromOtherHosts,
    FromThisHost,
    AtTheEdge,
    BackOut,
    ToTheIngress,
    FromTheIngress,
}

impl Program {
    const WORKER: [Self; 3] = [Self::AtTheMachine, Self::FromOtherHosts, Self::FromThisHost];
    const EDGE: [Self; 2] = [Self::AtTheEdge, Self::BackOut];
    const CONNECTED: [Self; 3] = [
        Self::AtTheConnectedMachine,
        Self::FromTheFabric,
        Self::FromTheNames,
    ];
    const PINNED: [Self; 5] = [
        Self::FromTheFabric,
        Self::FromOtherHosts,
        Self::FromThisHost,
        Self::AtTheEdge,
        Self::BackOut,
    ];

    /// The program at the tap of a net of `scope`.
    const fn at_the_tap(scope: Scope) -> Self {
        match scope {
            Scope::Cluster => Self::AtTheMachine,
            Scope::Evpn(_) => Self::AtTheConnectedMachine,
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::AtTheMachine => "at_the_machine",
            Self::AtTheConnectedMachine => "at_the_connected_machine",
            Self::FromTheFabric => "from_the_fabric",
            Self::FromTheNames => "from_the_names",
            Self::FromOtherHosts => "from_other_hosts",
            Self::FromThisHost => "from_this_host",
            Self::AtTheEdge => "at_the_edge",
            Self::BackOut => "back_out",
            Self::ToTheIngress => "to_the_ingress",
            Self::FromTheIngress => "from_the_ingress",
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
    /// The lock on the pin directory, held for the network's life: a second
    /// network over the same directory would take this one's programs away.
    _held: std::fs::File,
    pub(crate) ebpf: Ebpf,
    pub(crate) edge: Option<Ebpf>,
    pub(crate) netlink: Netlink,
    tunnel: u32,
    device: u32,
    /// Whether the kernel took the programs for nets of connected networks:
    /// without them this worker carries the cluster's own nets alone.
    connected: bool,
    /// The tunnel device to the fabric, when this host is an endpoint of one
    /// and the programs for it were taken.
    fabric: Option<u32>,
    /// The indexes of the cards named as links to the fabric, as the rules
    /// for the links were last written with.
    fabric_links: Vec<u32>,
    /// Whether the last try to write the links' rules again failed: the
    /// routes are then to be applied again even when they did not change.
    links_unwritten: bool,
    /// The devices for names this program has made or taken and given its
    /// program, by their routed networks.
    names_made: BTreeMap<Vni, u32>,
    /// Whether the devices for names left from an earlier run were looked
    /// for: once, after which the host's devices are listed only while a
    /// routed network has a net here or a device for names is the worker's.
    names_swept: bool,
    /// The machine each address belonged to at the last apply.
    owners: HashMap<Ipv4Addr, String>,
    /// The addresses that left their machine, whose connections are still to
    /// be forgotten: walked by the worker outside the network's lock.
    to_forget: Arc<Mutex<Marks>>,
    /// Whether the connections the maps kept from before this program
    /// started were swept: those of no machine the first apply names.
    swept: bool,
    /// Whether the sweep may run: once the worker's view has this program's
    /// own report, so that its routes name every machine that ran here.
    may_sweep: bool,
    /// The nets here that let nothing out because their rules cannot be
    /// carried out, as the last apply left them.
    pub(crate) shut: crate::shut::Shut,
    /// Each tap set up here since this network was opened, and what for: the
    /// device it was set up on and the address its net carries. A tap asked
    /// for again as it was set up is left as it is.
    tapped: HashMap<TapName, Tapped>,
    /// The names of `tapped`, shared with the worker so that it tells which
    /// taps are made without taking the network's lock.
    taps_here: Arc<Mutex<BTreeSet<TapName>>>,
    /// Whether the next pass must apply though the routes are the same but
    /// for their positions: the links' rules were not written, or a move's
    /// entry waits for the state to catch up. Read without the lock.
    again: Arc<std::sync::atomic::AtomicBool>,
    /// What the connected networks' part of the last apply wrote, with
    /// positions set aside: an apply that would write the same skips it.
    connected_applied: Option<ConnectedApplied>,
    /// How many applies wrote the connected networks' part, for the tests.
    pub(crate) connected_writes: u64,
    /// How many entries the last apply left in each of the maps of the
    /// routes: what a look compares the maps with.
    written: Vec<(&'static str, usize)>,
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
    /// A test's way to have every link update refused.
    #[cfg(test)]
    pub(crate) refuse_updates: bool,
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

/// The addresses whose connections are to be forgotten outside the lock:
/// marked as their machine leaves, and being walked once a job took them,
/// until it has finished with them.
#[derive(Debug, Default)]
pub struct Marks {
    pub pending: BTreeSet<Ipv4Addr>,
    pub walking: BTreeSet<Ipv4Addr>,
}

/// What the connected networks' part of an apply wrote, positions set
/// aside: the scopes, the scoped nets and their rules, the routed networks
/// with a net or a tap here (what the devices for names follow) and the
/// connected networks' ranges.
#[derive(Debug, PartialEq)]
struct ConnectedApplied {
    scopes: HashMap<u32, u8>,
    scoped: HashMap<maps::Scoped, maps::Net>,
    scoped_egresses: HashMap<maps::Scoped, maps::Egress>,
    here: BTreeSet<Vni>,
    tapped: BTreeSet<Vni>,
    connected: Vec<ConnectedRoute>,
}

/// What a tap was set up as: the device's index, its program attached to
/// that device's ingress and its entry in the taps' map, for `address`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Tapped {
    index: u32,
    scope: Scope,
    address: Ipv4Addr,
}

/// A tap of a machine that ran on through the worker's restart, as the
/// worker found it: the tap's name, and its net's scope and address.
#[derive(Debug, Clone)]
pub struct FoundTap {
    pub tap: TapName,
    pub scope: Scope,
    pub address: Ipv4Addr,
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
        Self::open_with(settings, crate::programs())
    }

    pub(crate) fn open_with(settings: Settings, object: &[u8]) -> Result<Self, Error> {
        if settings.name_servers.len() > MOST_NAME_SERVERS {
            return Err(Error::NameServers(settings.name_servers.len()));
        }
        if settings.answered_from.len() > MOST_BLOCKS {
            return Err(Error::AnsweredFrom(settings.answered_from.len()));
        }
        if settings.single_node.is_some() && !settings.answered_from.is_empty() {
            return Err(Error::AnsweredFromOnASingleNode);
        }
        if !settings.addresses.holds_host(settings.gateway) {
            return Err(Error::Gateway {
                gateway: settings.gateway,
                addresses: settings.addresses,
            });
        }
        let held = hold_the_pins(&settings.pins)?;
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

        for directory in [TAPS, NAMES] {
            let path = settings.pins.join(directory);
            std::fs::create_dir_all(&path).map_err(|source| Error::File {
                action: "making",
                path,
                source,
            })?;
        }
        if !system::is_bpf(&settings.pins)? {
            return Err(Error::NotBpf(settings.pins));
        }
        let mut ebpf = load(
            &settings.pins,
            object,
            &Program::WORKER,
            settings.single_node.as_deref(),
        )?;
        let connected = match Program::CONNECTED.iter().try_for_each(|program| {
            classifier(&mut ebpf, *program)?
                .load()
                .map_err(|source| Error::Program {
                    name: program.name(),
                    source,
                })
        }) {
            Ok(()) => true,
            Err(error) => {
                error!(error = %error, "the kernel refused a program for nets of connected networks: this worker carries the cluster's own nets and no net of a connected network");
                false
            }
        };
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
            _held: held,
            ebpf,
            edge: None,
            netlink,
            tunnel,
            device,
            connected,
            fabric: None,
            fabric_links: Vec::new(),
            links_unwritten: false,
            names_made: BTreeMap::new(),
            names_swept: false,
            settings,
            owners: HashMap::new(),
            to_forget: Arc::default(),
            swept: false,
            may_sweep: false,
            shut: crate::shut::Shut::default(),
            tapped: HashMap::new(),
            taps_here: Arc::default(),
            again: Arc::default(),
            connected_applied: None,
            connected_writes: 0,
            written: Vec::new(),
            dropped: Vec::new(),
            nodes,
            translated: None,
            translations: 0,
            _watch: watch,
            #[cfg(test)]
            refuse_updates: false,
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
        network.fabric = network.open_fabric()?;
        if let Some(outside) = &network.settings.outside {
            outside::keep(outside)?;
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

    /// Puts this build's program on the tap of every machine that ran on
    /// through the worker's restart, as `found` says them: their entries in
    /// the taps' maps first (made anew empty when a build changed their
    /// layout), then the program in each tap's pinned link, updated in place
    /// so that no packet of the machine meets a tap with no program. A tap
    /// this network set up itself has its program already. A pinned tap that
    /// no machine found has, or whose entry or link cannot be written, keeps
    /// the program it had, said as an error: a running machine's tap is
    /// never left without one.
    pub fn take_the_taps(&mut self, found: &[FoundTap]) {
        let pinned = match pinned_in(&self.settings.pins.join(TAPS)) {
            Ok(pinned) => pinned,
            Err(error) => {
                error!(error = %error, "the taps' pins cannot be read: every running machine keeps the program it had");
                return;
            }
        };
        for pin in pinned {
            let Some(name) = pin.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if self.tapped.keys().any(|tapped| tapped.as_str() == name) {
                continue;
            }
            let Some(index) = system::index(name) else {
                continue;
            };
            let Some(tap) = found.iter().find(|tap| tap.tap.as_str() == name) else {
                error!(
                    tap = name,
                    index, "no machine found running has this tap: it keeps the program it had"
                );
                continue;
            };
            if matches!(tap.scope, Scope::Evpn(_)) && !self.connected {
                error!(
                    tap = name,
                    index,
                    "the tap carries a net of a connected network, whose program the kernel refused: it keeps the program it had"
                );
                continue;
            }
            if let Err(error) = self.enter_tap(index, tap.scope, tap.address) {
                error!(tap = name, index, error = %error, "the tap's entry cannot be written: it keeps the program it had");
                continue;
            }
            let program = Program::at_the_tap(tap.scope);
            match self.update(
                program,
                Hook::new(index, TcAttachType::Ingress, Order::Last),
                &pin,
            ) {
                Ok(()) => {
                    self.tapped.insert(
                        tap.tap.clone(),
                        Tapped {
                            index,
                            scope: tap.scope,
                            address: tap.address,
                        },
                    );
                    info!(
                        tap = name,
                        index,
                        program = program.name(),
                        "the tap of a machine that ran on runs this worker's program"
                    );
                }
                Err(error) => {
                    error!(tap = name, index, error = %error, "the tap's link cannot take this worker's program: it keeps the program it had");
                }
            }
        }
        self.share_taps();
    }

    /// Puts `program` in the link pinned at `pin`, in place: the link is
    /// opened and left pinned, so that whatever fails, the device keeps the
    /// program it had.
    fn update(&mut self, program: Program, hook: Hook, pin: &Path) -> Result<(), Error> {
        #[cfg(test)]
        if self.refuse_updates {
            return Err(Error::Link {
                path: pin.to_owned(),
                source: aya::programs::links::LinkError::InvalidLink,
            });
        }
        let link = FdLink::from(PinnedLink::from_pin(pin).map_err(|source| Error::Link {
            path: pin.to_owned(),
            source,
        })?);
        if !hook.holds(program, &link, pin)? {
            return Err(Error::NoDevice(format!(
                "{} is pinned for another device than {}",
                pin.display(),
                hook.index
            )));
        }
        let classifier = classifier(&mut self.ebpf, program)?;
        let failed = |source| Error::Program {
            name: program.name(),
            source,
        };
        let id = SchedClassifierLink::try_from(link)
            .map_err(aya::programs::ProgramError::from)
            .and_then(|link| classifier.attach_to_link(link))
            .map_err(failed)?;
        // The pin holds the link: this handle on it is let go, not detached.
        drop(classifier.take_link(id).map_err(failed)?);
        Ok(())
    }

    /// Writes the entry of the tap at `index` for its net's `scope` and
    /// `address`, and takes away one in the other scope's map.
    fn enter_tap(&mut self, index: u32, scope: Scope, address: Ipv4Addr) -> Result<(), Error> {
        match scope {
            Scope::Cluster => {
                forget::<u32, maps::Scoped>(&mut self.ebpf, names::SCOPED_TAPS, &index)?;
            }
            Scope::Evpn(_) => forget::<u32, maps::Tap>(&mut self.ebpf, names::TAPS, &index)?,
        }
        match scope {
            Scope::Cluster => table::<u32, maps::Tap>(&mut self.ebpf, names::TAPS)?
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
                }),
            Scope::Evpn(vni) => table::<u32, maps::Scoped>(&mut self.ebpf, names::SCOPED_TAPS)?
                .insert(
                    &index,
                    &maps::Scoped {
                        vni: vni.get(),
                        address: address.octets(),
                    },
                    0,
                )
                .map_err(|source| Error::Map {
                    name: names::SCOPED_TAPS,
                    source,
                }),
        }
    }

    /// The tunnel device to the fabric, made and given its program when this
    /// host is an endpoint and the programs for connected networks were
    /// taken; taken away otherwise. One that cannot be made leaves the worker
    /// carrying the cluster's own nets and none of a connected network. The
    /// programs are told either way.
    fn open_fabric(&mut self) -> Result<Option<u32>, Error> {
        let pin = self.settings.pins.join(Program::FromTheFabric.name());
        let made = match (self.settings.endpoint.clone(), self.connected) {
            (Some(endpoint), true) => match self.make_fabric(&pin, &endpoint) {
                Ok(device) => {
                    info!(device, endpoint = %endpoint.address, links = ?endpoint.links, "this host is an endpoint of the fabric");
                    Some((device, endpoint))
                }
                Err(error) => {
                    error!(error = %error, "the tunnel to the fabric could not be made: nothing is sent into the fabric or taken from it");
                    None
                }
            },
            (Some(_), false) => {
                warn!(
                    "this host is an endpoint of the fabric, but the kernel refused the programs for it: nothing is sent into the fabric or taken from it"
                );
                None
            }
            (None, _) => None,
        };
        if made.is_none() {
            // A fabric made before left its tunnel or its pin, and its rules;
            // a host that never had one is left alone, nft not run at all.
            // The rules go first, while the tunnel or the pin still says a
            // fabric was here: a stop after them leaves the tunnel or the pin,
            // so the next start sees it and takes the rest away.
            let had = system::index(FABRIC_TUNNEL).is_some() || pin.exists();
            if had {
                boundary::remove()?;
            }
            if let Some(index) = system::index(FABRIC_TUNNEL) {
                self.netlink.remove(index)?;
            }
            unpin(&pin)?;
        }
        let fabric = match &made {
            Some((device, endpoint)) => maps::Fabric {
                device: *device,
                endpoint: endpoint.address.octets(),
                router: endpoint.router,
                _pad: [0; 2],
            },
            None => maps::Fabric {
                device: 0,
                endpoint: [0; 4],
                router: [0; 6],
                _pad: [0; 2],
            },
        };
        let failed = |source| Error::Map {
            name: names::FABRIC,
            source,
        };
        let map = self
            .ebpf
            .map_mut(names::FABRIC)
            .ok_or(Error::NoMap(names::FABRIC))?;
        let mut array: Array<&mut MapData, maps::Fabric> = Array::try_from(map).map_err(failed)?;
        array.set(0, &fabric, 0).map_err(failed)?;
        Ok(made.map(|(device, _)| device))
    }

    /// Makes the tunnel to the fabric, or keeps the one there when it is
    /// made as asked: the host's links kept for the fabric's own first, and
    /// its program attached before it is brought up, so that nothing from the
    /// fabric enters the host without either.
    fn make_fabric(&mut self, pin: &Path, endpoint: &Endpoint) -> Result<u32, Error> {
        if endpoint.links.is_empty() {
            return Err(Error::NoLinks);
        }
        let indexes = links_now(&endpoint.links);
        boundary::keep(endpoint.address, &endpoint.links, &indexes)?;
        boundary::look_at_the_hosts_rules();
        self.fabric_links = indexes;
        let kind = Kind::Fabric { port: VXLAN_PORT };
        if let Some(index) = system::index(FABRIC_TUNNEL)
            && !self.netlink.is_made_as(index, kind)?
        {
            warn!(
                index,
                "the tunnel to the fabric is not made as asked: made anew"
            );
            self.netlink.remove(index)?;
        }
        self.netlink.make(FABRIC_TUNNEL, kind)?;
        let index = system::index(FABRIC_TUNNEL).ok_or(Error::FabricPort)?;
        quiet(&mut self.netlink, index);
        attach(
            &mut self.ebpf,
            Program::FromTheFabric,
            Hook::new(index, TcAttachType::Ingress, Order::Last),
            pin,
        )?;
        self.netlink.set(index, Change::Up)?;
        Ok(index)
    }

    /// Whether the routes are to be applied again though they did not
    /// change: the last try to write the links' rules again failed.
    pub fn wants_again(&self) -> bool {
        self.again.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// Whether tap `name` carries a net here: from the moment it is set up
    /// for its machine until it is taken away.
    pub fn is_tapped(&self, name: &TapName) -> bool {
        self.tapped.contains_key(name)
    }

    /// The names of the taps made, as a set the caller reads without the
    /// network's lock; kept as taps are made and taken away.
    pub fn taps_here(&self) -> Arc<Mutex<BTreeSet<TapName>>> {
        Arc::clone(&self.taps_here)
    }

    /// Whether the next pass must apply whatever the routes: read without
    /// the network's lock.
    pub fn again(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.again)
    }

    /// What of the last apply is no longer on the host, if anything: a map
    /// of the routes holding another number of entries than it left (one
    /// emptied behind the worker), a card named as a link to the fabric that
    /// the links' rules were not written for (one remade), or a device for
    /// names that is gone. Each pass applied everything before passes
    /// applied only what changed, which mended these by the way; a look
    /// asks this instead.
    pub fn drifted(&mut self) -> Result<Option<String>, Error> {
        for (name, written) in self.written.clone() {
            let there = match name {
                names::NETS => count::<Address, maps::Net>(&mut self.ebpf, name)?,
                names::EGRESS => count::<Address, maps::Egress>(&mut self.ebpf, name)?,
                names::HOSTS => count::<Address, maps::Host>(&mut self.ebpf, name)?,
                names::SERVICES => count::<Address, u8>(&mut self.ebpf, name)?,
                names::SCOPED_NETS => count::<maps::Scoped, maps::Net>(&mut self.ebpf, name)?,
                names::SCOPED_EGRESS => count::<maps::Scoped, maps::Egress>(&mut self.ebpf, name)?,
                _ => written,
            };
            if there != written {
                return Ok(Some(format!(
                    "the map {name} holds {there} entries where the last apply left {written}"
                )));
            }
        }
        if let (Some(_), Some(endpoint)) = (self.fabric, &self.settings.endpoint)
            && let Some(card) = endpoint.links.iter().find(|link| {
                system::index(link.as_str())
                    .is_some_and(|index| !self.fabric_links.contains(&index))
            })
        {
            return Ok(Some(format!(
                "the link {card} is a card the links' rules were not written for"
            )));
        }
        for (vni, index) in &self.names_made {
            if system::index(&naming::device(*vni)) != Some(*index) {
                return Ok(Some(format!(
                    "the device for names of routed network {vni} is gone"
                )));
            }
        }
        Ok(None)
    }

    /// Has the next pass apply everything, the connected networks' part
    /// too, whatever the routes: after drifted() found something.
    pub fn redo(&mut self) {
        self.connected_applied = None;
        self.again.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn share_taps(&self) {
        if let Ok(mut here) = self.taps_here.lock() {
            *here = self.tapped.keys().cloned().collect();
        }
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
    pub fn tap(&mut self, name: &TapName, scope: Scope, address: Ipv4Addr) -> Result<u32, Error> {
        if let Scope::Evpn(vni) = scope
            && !self.connected
        {
            return Err(Error::NoConnectedScopes { vni, address });
        }
        let started = std::time::Instant::now();
        let there = system::index(name.as_str());
        if let Some(tapped) = self.tapped.get(name)
            && tapped.address == address
            && tapped.scope == scope
            && there == Some(tapped.index)
        {
            system::unchecked(name.as_str());
            let index = tapped.index;
            info!(tap = %name, index, ?scope, %address, took_us = started.elapsed().as_micros(), "the tap carries its net as it was set up: nothing is done again");
            self.names_with(name, scope)?;
            return Ok(index);
        }
        if let Some(before) = self.tapped.remove(name)
            && there != Some(before.index)
        {
            self.share_taps();
            self.forget_tap(before.index)?;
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
            Program::at_the_tap(scope),
            Hook::new(index, TcAttachType::Ingress, Order::Last),
            &pin,
        )?;
        self.enter_tap(index, scope, address)?;
        self.tapped.insert(
            name.clone(),
            Tapped {
                index,
                scope,
                address,
            },
        );
        self.share_taps();
        self.point_at(scope, address, index)?;
        // A pass with the same routes applies nothing: this one must, so that
        // whatever else was written for the tap's old index is written anew.
        self.again.store(true, std::sync::atomic::Ordering::SeqCst);
        let attached = started.elapsed();
        info!(
            tap = %name,
            index,
            ?scope,
            %address,
            made = there.is_none(),
            made_us = made.as_micros(),
            netlink_us = set.saturating_sub(made).as_micros(),
            attach_us = attached.saturating_sub(set).as_micros(),
            "the tap carries its net"
        );
        // The device for names of a routed network comes with the first tap
        // of it here, not with the apply that places a net here: a machine
        // that moves here is tapped as it is expected, and the switch's
        // apply then finds the device made.
        self.names_with(name, scope)?;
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

    /// Takes device `index` out of both maps of taps.
    /// Points the net at `address` on this worker at the tap of `index`, at
    /// once: a machine stopped and started again, woken, moved back or whose
    /// net is plugged in again comes back with the same address on a new tap,
    /// and its routes, the same as before, would leave the net written for
    /// the tap that is gone until something else changes.
    fn point_at(&mut self, scope: Scope, address: Ipv4Addr, index: u32) -> Result<(), Error> {
        let pointed = |net: maps::Net| {
            (net.kind == maps::place::HERE && net.place != index).then_some(maps::Net {
                place: index,
                ..net
            })
        };
        match scope {
            Scope::Cluster => {
                let mut nets = table::<Address, maps::Net>(&mut self.ebpf, names::NETS)?;
                let key = address.octets();
                if let Some(net) = nets.get(&key, 0).ok().and_then(pointed) {
                    nets.insert(&key, &net, 0).map_err(|source| Error::Map {
                        name: names::NETS,
                        source,
                    })?;
                    info!(%address, index, "the net is pointed at its new tap");
                }
            }
            Scope::Evpn(vni) => {
                let mut nets =
                    table::<maps::Scoped, maps::Net>(&mut self.ebpf, names::SCOPED_NETS)?;
                let key = maps::Scoped {
                    vni: vni.get(),
                    address: address.octets(),
                };
                if let Some(net) = nets.get(&key, 0).ok().and_then(pointed) {
                    nets.insert(&key, &net, 0).map_err(|source| Error::Map {
                        name: names::SCOPED_NETS,
                        source,
                    })?;
                    info!(%address, index, vni = vni.get(), "the net is pointed at its new tap");
                }
            }
        }
        Ok(())
    }

    fn forget_tap(&mut self, index: u32) -> Result<(), Error> {
        forget::<u32, maps::Tap>(&mut self.ebpf, names::TAPS, &index)?;
        forget::<u32, maps::Scoped>(&mut self.ebpf, names::SCOPED_TAPS, &index)
    }

    /// Has a device for names for each routed network of `here`, those with a
    /// net on this worker, and for no other: made with the first net, taken
    /// away after the last. The maps say which device is which routed
    /// network's, for those that are the worker's own and have its program.
    /// Has a device for names for each routed network of `here` or of a tap
    /// here: made with the first tap of it (see [`Network::tap`]) or the
    /// first net placed here, and taken away once neither is left.
    fn bring_names(&mut self, here: &BTreeSet<Vni>) -> Result<(), Error> {
        let mut wanted = here.clone();
        wanted.extend(
            self.tapped
                .values()
                .filter_map(|tapped| match tapped.scope {
                    Scope::Evpn(vni) => Some(vni),
                    Scope::Cluster => None,
                }),
        );
        let here = &wanted;
        if !self.connected || (self.names_swept && here.is_empty() && self.names_made.is_empty()) {
            return Ok(());
        }
        let there = naming::there(&mut self.netlink)?;
        self.names_swept = true;
        let (_, stale) = naming::changes(here, &there);
        for (vni, index) in stale {
            naming::remove(
                &mut self.netlink,
                vni,
                index,
                &self.settings.pins.join(NAMES),
            )?;
            self.names_made.remove(&vni);
        }
        self.names_made
            .retain(|vni, index| there.get(vni) == Some(index) && here.contains(vni));
        for vni in here {
            if !self.names_made.contains_key(vni) {
                self.make_names(*vni);
            }
        }
        self.write_names()
    }

    /// Has the device for names of the routed network of `scope` with a tap
    /// of it, `name`: made when the worker has none for it, or when the one
    /// it made is no longer the host's device of that name (taken away from
    /// outside), not waiting for the next apply.
    fn names_with(&mut self, name: &TapName, scope: Scope) -> Result<(), Error> {
        // Result kept for the callers' ? : nothing here fails a tap.
        let Scope::Evpn(vni) = scope else {
            return Ok(());
        };
        if !self.connected {
            return Ok(());
        }
        let there = system::index(&naming::device(vni));
        if let Some(made) = self.names_made.get(&vni).copied() {
            if there == Some(made) {
                return Ok(());
            }
            warn!(%vni, "the device for names of a routed network is gone from the host: it is made again");
            self.names_made.remove(&vni);
        }
        let started = std::time::Instant::now();
        self.make_names(vni);
        // Names never fail a tap, nor so a move: what cannot be written now
        // is written by the next apply, which says it if it fails again.
        if let Err(error) = self.write_names() {
            warn!(%vni, error = %error, "which device answers names of a routed network is not written yet: the next apply writes it");
        }
        info!(tap = %name, %vni, took_us = started.elapsed().as_micros(), "the device for names of a routed network is made with a tap of it here");
        Ok(())
    }

    /// Makes the device for names of `vni`, or takes the worker's own that
    /// is there, and gives it its program: named in `names_made` once it is
    /// ready. One that cannot be made is said, and its names go unanswered.
    fn make_names(&mut self, vni: Vni) {
        let pin = self.settings.pins.join(NAMES).join(naming::device(vni));
        let ebpf = &mut self.ebpf;
        let made = naming::make(
            &mut self.netlink,
            vni,
            maps::hardware(self.settings.gateway.octets()),
            self.settings.mtu,
            |index| {
                attach(
                    ebpf,
                    Program::FromTheNames,
                    Hook::new(index, TcAttachType::Egress, Order::Last),
                    &pin,
                )
            },
        );
        match made {
            Ok(naming::Made::Ready(index)) => {
                self.names_made.insert(vni, index);
            }
            Ok(naming::Made::NotOurs) => {}
            Err(error) => {
                error!(%vni, error = %error, "the device for names of a routed network with a net here could not be made: its names are not answered here");
            }
        }
    }

    /// Writes which device for names is which routed network's, as
    /// `names_made` has them.
    fn write_names(&mut self) -> Result<(), Error> {
        let devices: HashMap<u32, u32> = self
            .names_made
            .iter()
            .map(|(vni, index)| (vni.get(), *index))
            .collect();
        let scopes: HashMap<u32, u32> = devices.iter().map(|(vni, index)| (*index, *vni)).collect();
        bring(
            &mut self.ebpf,
            names::NAMES_DEVICES,
            &devices,
            entries::always,
        )?;
        bring(
            &mut self.ebpf,
            names::NAMES_SCOPES,
            &scopes,
            entries::always,
        )
    }

    /// Has the ranges of the connected networks be what `connected` says.
    fn bring_ranges(&mut self, connected: &[ConnectedRoute]) -> Result<(), Error> {
        let failed = |source| Error::Map {
            name: names::RANGES,
            source,
        };
        let map = self
            .ebpf
            .map_mut(names::RANGES)
            .ok_or(Error::NoMap(names::RANGES))?;
        let mut ranges: LpmTrie<&mut MapData, maps::Range, u64> =
            LpmTrie::try_from(map).map_err(failed)?;
        let wanted: HashMap<(u32, maps::Range), u64> = connected
            .iter()
            .map(|connected| {
                let range = maps::Range {
                    vni: connected.vni.get(),
                    address: connected.range.address().octets(),
                };
                (
                    (32 + u32::from(connected.range.prefix()), range),
                    entries::number(&connected.network),
                )
            })
            .collect();
        let held: Vec<(u32, maps::Range)> = ranges
            .keys()
            .map(|key| key.map(|key| (key.prefix_len(), key.data())))
            .collect::<Result<_, _>>()
            .map_err(failed)?;
        for ((length, range), network) in &wanted {
            ranges
                .insert(&Key::new(*length, *range), network, 0)
                .map_err(failed)?;
        }
        for (length, range) in held.iter().filter(|key| !wanted.contains_key(key)) {
            match ranges.remove(&Key::new(*length, *range)) {
                Ok(()) | Err(MapError::KeyNotFound) => {}
                Err(source) => return Err(failed(source)),
            }
        }
        Ok(())
    }

    /// Forgets when a net of a connected network was last seen, for every
    /// such net but those of `kept`.
    fn forget_seen_but(&mut self, kept: &HashMap<maps::Scoped, maps::Net>) -> Result<(), Error> {
        let seen: Vec<maps::Scoped> =
            table::<maps::Scoped, u64>(&mut self.ebpf, names::SCOPED_SEEN)?
                .keys()
                .collect::<Result<_, _>>()
                .map_err(|source| Error::Map {
                    name: names::SCOPED_SEEN,
                    source,
                })?;
        for at in seen.iter().filter(|at| !kept.contains_key(at)) {
            forget::<maps::Scoped, u64>(&mut self.ebpf, names::SCOPED_SEEN, at)?;
        }
        Ok(())
    }

    pub fn untap(&mut self, name: &TapName) -> Result<(), Error> {
        if let Some(Tapped {
            scope: Scope::Evpn(vni),
            address,
            ..
        }) = self.tapped.remove(name)
        {
            let at = maps::Scoped {
                vni: vni.get(),
                address: address.octets(),
            };
            forget::<maps::Scoped, u64>(&mut self.ebpf, names::SCOPED_SEEN, &at)?;
        }
        // The next pass applies, though the routes are the same: a routed
        // network may need no device for names any more, and whatever was
        // written for the tap's index is written anew.
        self.again.store(true, std::sync::atomic::Ordering::SeqCst);
        self.share_taps();
        if let Some(index) = system::index(name.as_str()) {
            self.forget_tap(index)?;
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

    /// Writes the rules for the links again when the cards named as links
    /// are not the ones they were written with: renamed, or made anew. A
    /// card that was a link stays one by its index for as long as it is
    /// there, whatever it is called now, so a renamed link never passes
    /// anything on.
    pub(crate) fn keep_the_links(&mut self) -> Result<(), Error> {
        let (Some(_), Some(endpoint)) = (self.fabric, &self.settings.endpoint) else {
            return Ok(());
        };
        let named = links_now(&endpoint.links);
        let kept = self
            .fabric_links
            .iter()
            .copied()
            .filter(|index| system::name(*index).is_some() && !named.contains(index));
        let mut now: Vec<u32> = named.iter().copied().chain(kept).collect();
        now.sort_unstable();
        if now != self.fabric_links {
            boundary::keep(endpoint.address, &endpoint.links, &now)?;
            info!(before = ?self.fabric_links, now = ?now, "the links to the fabric are other cards than they were: their rules are written again");
            self.fabric_links = now;
        }
        Ok(())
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
        outside::keep(outside)?;
        self.translations += 1;
        outside::translate(nets.iter().copied())
    }

    pub fn apply(&mut self, routes: &Routes) -> Result<(), Error> {
        let started = std::time::Instant::now();
        self.links_unwritten = match self.keep_the_links() {
            Ok(()) => false,
            Err(error) => {
                error!(error = %error, "the rules for the links to the fabric are not written again: they stand as they were, closed to the cards they were written for, and the routes are applied all the same, and tried again at the next pass");
                true
            }
        };
        if self.edge.is_none() && !routes.public.is_empty() {
            return Err(Error::NoEdge);
        }
        let public = entries::public_ports(&routes.public)?;
        let mut nets = HashMap::new();
        let mut scoped = HashMap::new();
        let mut scoped_egresses = HashMap::new();
        let mut scoped_closed = Vec::new();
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
            let located = self.never_here_by_another(located);
            let entry = entries::net(entries::number(&net.network), located, net.at, false);
            match net.scope {
                Scope::Cluster => {
                    nets.insert(address, entry);
                    located_nets.push(net);
                }
                Scope::Evpn(vni) => {
                    let at = maps::Scoped {
                        vni: vni.get(),
                        address,
                    };
                    scoped.insert(at, entry);
                    let egress = entries::egress(net.address, &net.egress).unwrap_or_else(|why| {
                        scoped_closed.push(entries::Closed { net, why });
                        entries::closed()
                    });
                    scoped_egresses.insert(at, egress);
                }
            }
        }
        let (egresses, mut closed) = entries::egresses(located_nets);
        closed.append(&mut scoped_closed);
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
        let own: Vec<NetRoute> = routes
            .nets
            .iter()
            .filter(|net| net.scope == Scope::Cluster)
            .cloned()
            .collect();
        let gone = no_longer_theirs(&self.owners, &own);
        // An address another machine has now is forgotten at once: its new
        // owner's connections cannot be told from the old one's later. One
        // that no machine has is marked, and its connections are walked and
        // forgotten outside the lock (forget_connection), never once a new
        // owner has it.
        let (passed_on, left): (Vec<Ipv4Addr>, Vec<Ipv4Addr>) = gone.iter().partition(|address| {
            own.iter()
                .any(|net| net.address == **address && !net.owner.is_empty())
        });
        let owned: BTreeSet<Ipv4Addr> = own
            .iter()
            .filter(|net| !net.owner.is_empty())
            .map(|net| net.address)
            .collect();
        // An address marked, or being walked, that a machine has again is
        // forgotten at once as well: the walk would keep every connection
        // of it, the old machine's with the new one's.
        let mut at_once = passed_on;
        if let Ok(mut marks) = self.to_forget.lock() {
            let again: Vec<Ipv4Addr> = marks
                .pending
                .iter()
                .chain(&marks.walking)
                .filter(|address| owned.contains(address))
                .copied()
                .collect();
            for address in &again {
                marks.pending.remove(address);
                marks.walking.remove(address);
            }
            at_once.extend(again);
            marks.pending.extend(left.iter().copied());
        }
        at_once.sort_unstable();
        at_once.dedup();
        if !at_once.is_empty() {
            let forgotten = self.forget_connections_of(&at_once)?;
            info!(addresses = ?at_once, forgotten, "the connections of addresses another machine has now are forgotten");
        }
        if !left.is_empty() {
            debug!(addresses = ?left, "the connections of addresses that left their machine are to be forgotten");
        }
        // The maps outlive the program, and marks do not: what they keep of
        // a machine the first apply does not name is forgotten once, here.
        if self.may_sweep && !self.swept {
            let swept = self.forget_connections_but(&owned)?;
            self.swept = true;
            if swept > 0 {
                info!(
                    swept,
                    "the connections kept from before this program started of machines no longer here are forgotten"
                );
            }
        }
        self.owners = own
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
        let wanted: HashMap<Ipv4Addr, ()> = own.iter().map(|net| (net.address, ())).collect();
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
            // The cluster's own nets alone: a net of a connected network never
            // leaves by the outside card. Written only when they change, so a
            // move's apply, which changes no address, runs no nft.
            let nets: BTreeSet<Ipv4Addr> = own.iter().map(|net| net.address).collect();
            if self.translated.as_ref() != Some(&nets) {
                self.translated = None;
                self.translations += 1;
                outside::translate(nets.iter().copied())?;
                self.translated = Some(nets);
            }
        }
        let translated_at = started.elapsed();
        let here: BTreeSet<Vni> = routes
            .nets
            .iter()
            .filter(|net| matches!(net.place, Place::Here { .. }))
            .filter_map(|net| match net.scope {
                Scope::Evpn(vni) => Some(vni),
                Scope::Cluster => None,
            })
            .collect();
        let scopes: HashMap<u32, u8> = routes
            .connected
            .iter()
            .map(|connected| (connected.vni.get(), 1))
            .collect();
        let applied = ConnectedApplied {
            scopes: scopes.clone(),
            scoped: scoped
                .iter()
                .map(|(at, net)| (*at, maps::Net { at: 0, ..*net }))
                .collect(),
            scoped_egresses: scoped_egresses.clone(),
            here: here.clone(),
            tapped: self
                .tapped
                .values()
                .filter_map(|tapped| match tapped.scope {
                    Scope::Evpn(vni) => Some(vni),
                    Scope::Cluster => None,
                })
                .collect(),
            connected: routes.connected.clone(),
        };
        // What the connected networks need is written only when it is not
        // what the last apply wrote: an apply that changes none of it, as
        // most do, spends nothing on it.
        // A moved scoped entry waits for an apply of the state that has it
        // there, which only bringing the scoped nets gives: while one waits,
        // the connected part is written whatever else is the same.
        let scoped_pending = moved_pending::<maps::Scoped>(&mut self.ebpf, names::SCOPED_NETS)?;
        if scoped_pending || self.connected_applied.as_ref() != Some(&applied) {
            self.connected_applied = None;
            self.connected_writes += 1;
            // The scopes before their nets: a net of a scope not yet known
            // is dropped as of no scope, by what comes from the fabric for it.
            bring(&mut self.ebpf, names::SCOPES, &scopes, entries::always)?;
            bring(
                &mut self.ebpf,
                names::SCOPED_NETS,
                &scoped,
                entries::replaces,
            )?;
            bring(
                &mut self.ebpf,
                names::SCOPED_EGRESS,
                &scoped_egresses,
                entries::always,
            )?;
            self.forget_seen_but(&scoped)?;
            self.bring_names(&here)?;
            self.bring_ranges(&routes.connected)?;
            self.connected_applied = Some(applied);
        }
        self.written = vec![
            (names::NETS, nets.len()),
            (names::EGRESS, egresses.len()),
            (names::HOSTS, hosts.len()),
            (names::SERVICES, services.len()),
            (names::SCOPED_NETS, scoped.len()),
            (names::SCOPED_EGRESS, scoped_egresses.len()),
        ];
        let pending = moved_pending::<Address>(&mut self.ebpf, names::NETS)?
            || moved_pending::<maps::Scoped>(&mut self.ebpf, names::SCOPED_NETS)?;
        // Until the start's sweep has run, every pass applies: the view's
        // following comes with no change of route, and an address freed
        // before the stop and given out again later would keep its old
        // owner's connections if the sweep waited for that change.
        self.again.store(
            self.links_unwritten || pending || !self.swept,
            std::sync::atomic::Ordering::SeqCst,
        );
        let took = started.elapsed();
        if took > SLOW_APPLY {
            info!(
                took_us = took.as_micros(),
                maps_us = mapped.as_micros(),
                netlink_us = linked.saturating_sub(mapped).as_micros(),
                nft_us = translated_at.saturating_sub(linked).as_micros(),
                connected_us = took.saturating_sub(translated_at).as_micros(),
                "an apply took long, and held the network's lock as long: its maps, its routes and addresses, its nft, its connected networks' maps and devices for names"
            );
        }
        match untapped {
            Some(tap) => Err(Error::NoTap(tap)),
            None => Ok(()),
        }
    }

    pub fn moved(
        &mut self,
        scope: Scope,
        address: Ipv4Addr,
        place: &Place,
        at: Position,
    ) -> Result<(), Error> {
        let located = match Self::locate(place)? {
            Located::There { worker }
                if worker == self.settings.underlay || worker == self.settings.this =>
            {
                return Err(Error::MovedHere(address));
            }
            located => located,
        };
        match scope {
            Scope::Cluster => {
                moved_in::<Address>(&mut self.ebpf, names::NETS, address.octets(), located, at)
            }
            Scope::Evpn(vni) => moved_in(
                &mut self.ebpf,
                names::SCOPED_NETS,
                maps::Scoped {
                    vni: vni.get(),
                    address: address.octets(),
                },
                located,
                at,
            ),
        }
        .map_err(|error| match error {
            MovedError::NoNet => Error::NoNet(address),
            MovedError::Map(error) => error,
        })?;
        // Its entry waits for the state to catch up, which only an apply
        // brings: the next passes apply until none waits.
        self.again.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Scope::Evpn(_) = scope {
            self.connected_applied = None;
        }
        info!(?scope, %address, ?place, at = at.0, "the net moved");
        Ok(())
    }

    /// Where a net is, as an entry may say it: never on another worker at
    /// this worker's own address, which would send its packets back here
    /// for good. A net said to be there is here at no tap, and so reached by
    /// nothing until its tap is set.
    fn never_here_by_another(&self, located: Located) -> Located {
        match located {
            Located::There { worker }
                if worker == self.settings.underlay || worker == self.settings.this =>
            {
                warn!(%worker, "a net said to be on another worker at this worker's own address is kept as on no worker");
                Located::Nowhere
            }
            located => located,
        }
    }

    /// Forgets every connection this worker keeps for the machines at
    /// `addresses`: its public flows, the flows it opened, and those left
    /// behind. Says how many entries went.
    /// The addresses that left their machine whose connections are still to
    /// be forgotten, as a set the caller takes without the network's lock.
    pub fn to_forget(&self) -> Arc<Mutex<Marks>> {
        Arc::clone(&self.to_forget)
    }

    /// Forgets one connection the programs keep, `key` of the map `map`,
    /// unless its machine's address has an owner again: a forget that runs
    /// late never takes a new owner's connections. Whether it forgot it.
    pub fn forget_connection(&mut self, map: &str, key: maps::FlowKey) -> Result<bool, Error> {
        if self.owners.contains_key(&Ipv4Addr::from(key.machine)) {
            return Ok(false);
        }
        let removed = match map {
            names::FLOWS => forget_one::<maps::Through>(&mut self.ebpf, names::FLOWS, &key)?,
            names::ANSWERS => forget_one::<maps::Back>(&mut self.ebpf, names::ANSWERS, &key)?,
            names::OPENED => forget_one::<u64>(&mut self.ebpf, names::OPENED, &key)?,
            names::LEFT => forget_one::<maps::Left>(&mut self.ebpf, names::LEFT, &key)?,
            _ => false,
        };
        Ok(removed)
    }

    /// Lets the next apply sweep the connections kept from before this
    /// program of machines it does not name: once the worker's view follows
    /// the cluster (it has this program's own report).
    pub fn may_sweep(&mut self) {
        self.may_sweep = true;
    }

    /// Forgets every connection of a machine whose address is not one of
    /// `kept`.
    fn forget_connections_but(&mut self, kept: &BTreeSet<Ipv4Addr>) -> Result<usize, Error> {
        let machines: Vec<Address> = [names::FLOWS, names::ANSWERS, names::OPENED, names::LEFT]
            .into_iter()
            .map(|name| machines_in(&mut self.ebpf, name))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .filter(|machine| !kept.contains(&Ipv4Addr::from(*machine)))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if machines.is_empty() {
            return Ok(0);
        }
        let addresses: Vec<Ipv4Addr> = machines.into_iter().map(Ipv4Addr::from).collect();
        self.forget_connections_of(&addresses)
    }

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

    pub fn seen(&mut self) -> Result<Vec<(Scope, Ipv4Addr, Duration)>, Error> {
        let taps: Vec<Address> = table::<u32, maps::Tap>(&mut self.ebpf, names::TAPS)?
            .iter()
            .map(|entry| entry.map(|(_, tap)| tap.address))
            .collect::<Result<_, _>>()
            .map_err(|source| Error::Map {
                name: names::TAPS,
                source,
            })?;
        let scoped: Vec<maps::Scoped> =
            table::<u32, maps::Scoped>(&mut self.ebpf, names::SCOPED_TAPS)?
                .iter()
                .map(|entry| entry.map(|(_, tap)| tap))
                .collect::<Result<_, _>>()
                .map_err(|source| Error::Map {
                    name: names::SCOPED_TAPS,
                    source,
                })?;
        let now = system::monotonic();
        let ago = |at: u64| now.saturating_sub(Duration::from_nanos(at));
        let mut seen = Vec::with_capacity(taps.len() + scoped.len());
        let own = table::<Address, u64>(&mut self.ebpf, names::SEEN)?;
        for address in taps {
            if let Some(at) = last_seen(&own, &address, names::SEEN)? {
                seen.push((Scope::Cluster, Ipv4Addr::from(address), ago(at)));
            }
        }
        let others = table::<maps::Scoped, u64>(&mut self.ebpf, names::SCOPED_SEEN)?;
        for tap in scoped {
            if let Some(at) = last_seen(&others, &tap, names::SCOPED_SEEN)?
                && let Ok(vni) = Vni::new(tap.vni)
            {
                seen.push((Scope::Evpn(vni), Ipv4Addr::from(tap.address), ago(at)));
            }
        }
        Ok(seen)
    }

    pub fn remove(mut self) -> Result<(), Error> {
        let names_pins = self.settings.pins.join(NAMES);
        for (vni, index) in naming::there(&mut self.netlink)? {
            naming::remove(&mut self.netlink, vni, index, &names_pins)?;
        }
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
        if let Some(fabric) = self.fabric {
            self.netlink.remove(fabric)?;
            boundary::remove()?;
        }
        self.netlink.remove(self.device)?;
        detach_the_edge(&self.settings.pins)?;
        for program in Program::PINNED {
            unpin(&self.settings.pins.join(program.name()))?;
        }
        for name in MAPS.iter().chain(&GONE) {
            unpin(&self.settings.pins.join(name))?;
        }
        // A single node's maps are the worker's own only when it has no
        // single node: otherwise they are `single-node down`'s to take.
        if self.settings.single_node.is_none() {
            for name in SINGLE_NODE_MAPS {
                unpin(&self.settings.pins.join(name))?;
            }
        }
        for directory in [&taps, &names_pins, &self.settings.pins] {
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

/// The maps the host's speaker also makes, pins and writes: a worker never
/// unpins them, since the speaker would go on writing the one it holds.
const SPEAKERS: [&str; 2] = [virtax_fabric_maps::LEARNED, virtax_fabric_maps::ENDPOINTS];

/// How many times a load starts again over a map pinned meanwhile: once is
/// enough unless the pin is taken away and made again in between.
const PIN_RACES: u32 = 3;

/// Whether `error` is a pin refused because one is there already: the
/// speaker pinned that map between the loader's look and its pin.
fn pinned_meanwhile(error: &MapError) -> bool {
    matches!(
        error,
        MapError::PinError {
            error: aya::pin::PinError::SyscallError(syscall),
            ..
        } if syscall.io_error.raw_os_error() == Some(libc::EEXIST)
    )
}

/// How long a network waits for another to let go of its pin directory, as
/// the program it replaces ends: an upgrade or a restart of the same node.
#[cfg(not(test))]
const PINS_WAIT: Duration = Duration::from_secs(10);
#[cfg(test)]
const PINS_WAIT: Duration = Duration::from_millis(500);

/// Takes the pin directory, made when it is not there, for this network
/// alone: two networks over one directory take each other's programs away
/// with no error (one with no edge detaches the other's). The lock goes with
/// the process, a crash too. One held by another is waited for a moment, as
/// the program it replaces ends, and is then refused, naming the directory.
fn hold_the_pins(pins: &Path) -> Result<std::fs::File, Error> {
    std::fs::create_dir_all(pins).map_err(|source| Error::File {
        action: "making",
        path: pins.to_owned(),
        source,
    })?;
    let directory = std::fs::File::open(pins).map_err(|source| Error::File {
        action: "opening",
        path: pins.to_owned(),
        source,
    })?;
    let started = std::time::Instant::now();
    let mut said = false;
    loop {
        // SAFETY: flock takes a descriptor that stays open across the call and touches no memory.
        let locked = unsafe {
            libc::flock(
                std::os::fd::AsRawFd::as_raw_fd(&directory),
                libc::LOCK_EX | libc::LOCK_NB,
            )
        };
        if locked == 0 {
            return Ok(directory);
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::WouldBlock {
            return Err(Error::File {
                action: "locking",
                path: pins.to_owned(),
                source: error,
            });
        }
        if started.elapsed() >= PINS_WAIT {
            return Err(Error::PinsHeld {
                path: pins.to_owned(),
            });
        }
        if !std::mem::replace(&mut said, true) {
            info!(pins = %pins.display(), "another network holds the pin directory: waited for, as a program it replaces ends");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn load(
    pins: &Path,
    object: &[u8],
    programs: &[Program],
    single_node: Option<&Path>,
) -> Result<Ebpf, Error> {
    for name in GONE {
        unpin(&pins.join(name))?;
    }
    let mut paths: Vec<(&str, PathBuf)> =
        MAPS.iter().map(|name| (*name, pins.join(name))).collect();
    for name in SINGLE_NODE_MAPS {
        paths.push((name, single_node.unwrap_or(pins).join(name)));
    }
    let mut replaced = Vec::new();
    let mut raced = 0;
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
            })) if SPEAKERS.contains(&name.as_str()) => {
                return Err(Error::SpeakersMap {
                    map: name,
                    property,
                    expected,
                    actual,
                });
            }
            Err(EbpfError::MapError(MapError::IncompatiblePinnedMap {
                name,
                property,
                expected,
                actual,
            })) if single_node.is_some() && SINGLE_NODE_MAPS.contains(&name.as_str()) => {
                return Err(Error::SingleNodeMap {
                    map: name,
                    property,
                    expected,
                    actual,
                });
            }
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
            Err(EbpfError::MapError(error)) if pinned_meanwhile(&error) && raced < PIN_RACES => {
                info!(%error, "a map was pinned by the speaker as it was made here: the pinned one is taken");
                raced += 1;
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
    let mut edge = load(pins, crate::edge_programs(), &Program::EDGE, None)?;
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
pub(crate) enum Order {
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
pub(crate) struct Hook {
    index: u32,
    kind: TcAttachType,
    order: Order,
}

impl Hook {
    pub(crate) const fn new(index: u32, kind: TcAttachType, order: Order) -> Self {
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

pub(crate) fn attach(
    ebpf: &mut Ebpf,
    program: Program,
    hook: Hook,
    pin: &Path,
) -> Result<(), Error> {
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

pub(crate) fn classifier(ebpf: &mut Ebpf, program: Program) -> Result<&mut SchedClassifier, Error> {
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

/// The indexes of the cards that have the links' names now, in order.
fn links_now(links: &[CardName]) -> Vec<u32> {
    let mut indexes: Vec<u32> = links
        .iter()
        .filter_map(|link| system::index(link.as_str()))
        .collect();
    indexes.sort_unstable();
    indexes
}

fn forget<K: Pod, V: Pod>(ebpf: &mut Ebpf, name: &'static str, key: &K) -> Result<(), Error> {
    match table::<K, V>(ebpf, name)?.remove(key) {
        Ok(()) | Err(MapError::KeyNotFound) => Ok(()),
        Err(MapError::SyscallError(failed)) if failed.io_error.kind() == ErrorKind::NotFound => {
            Ok(())
        }
        Err(source) => Err(Error::Map { name, source }),
    }
}

fn last_seen<K: Pod>(
    seen: &Table<&mut MapData, K, u64>,
    key: &K,
    name: &'static str,
) -> Result<Option<u64>, Error> {
    match seen.get(key, 0) {
        Ok(at) => Ok(Some(at)),
        Err(MapError::KeyNotFound) => Ok(None),
        Err(source) => Err(Error::Map { name, source }),
    }
}

enum MovedError {
    NoNet,
    Map(Error),
}

/// How many entries the map `name` holds.
fn count<K: Pod, V: Pod>(ebpf: &mut Ebpf, name: &'static str) -> Result<usize, Error> {
    let map = table::<K, V>(ebpf, name)?;
    let mut count = 0;
    for key in map.keys() {
        key.map_err(|source| Error::Map { name, source })?;
        count += 1;
    }
    Ok(count)
}

/// Whether an entry of the nets map `name` was moved (a move's redirect)
/// and still waits for an apply of the state that has it there.
fn moved_pending<K: Pod>(ebpf: &mut Ebpf, name: &'static str) -> Result<bool, Error> {
    let nets = table::<K, maps::Net>(ebpf, name)?;
    for entry in nets.iter() {
        let (_, net) = entry.map_err(|source| Error::Map { name, source })?;
        if net.moved != 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

fn moved_in<K: Pod>(
    ebpf: &mut Ebpf,
    name: &'static str,
    key: K,
    located: Located,
    at: Position,
) -> Result<(), MovedError> {
    let failed = |source| MovedError::Map(Error::Map { name, source });
    let mut nets = table::<K, maps::Net>(ebpf, name).map_err(MovedError::Map)?;
    let network = match nets.get(&key, 0) {
        Ok(net) => net.network,
        Err(MapError::KeyNotFound) => return Err(MovedError::NoNet),
        Err(source) => return Err(failed(source)),
    };
    let entry = entries::net(network, located, at, true);
    nets.insert(&key, &entry, 0).map_err(failed)
}

fn nanos(at: Duration) -> u64 {
    u64::try_from(at.as_nanos()).unwrap_or(u64::MAX)
}

/// Removes every entry of map `name` whose machine is one of `machines`;
/// says how many.
/// The addresses of the machines map `name` keeps connections of.
fn machines_in(ebpf: &mut Ebpf, name: &'static str) -> Result<BTreeSet<Address>, Error> {
    let found = match name {
        names::FLOWS => keys_of::<maps::Through>(ebpf, name)?,
        names::ANSWERS => keys_of::<maps::Back>(ebpf, name)?,
        names::OPENED => keys_of::<u64>(ebpf, name)?,
        _ => keys_of::<maps::Left>(ebpf, name)?,
    };
    Ok(found.into_iter().map(|key| key.machine).collect())
}

fn keys_of<V: Pod>(ebpf: &mut Ebpf, name: &'static str) -> Result<Vec<maps::FlowKey>, Error> {
    let map = table::<maps::FlowKey, V>(ebpf, name)?;
    let mut keys = Vec::new();
    for key in map.keys() {
        match key {
            Ok(key) => keys.push(key),
            Err(MapError::KeyNotFound) => {}
            Err(source) => return Err(Error::Map { name, source }),
        }
    }
    Ok(keys)
}

fn forget_one<V: Pod>(
    ebpf: &mut Ebpf,
    name: &'static str,
    key: &maps::FlowKey,
) -> Result<bool, Error> {
    let mut map = table::<maps::FlowKey, V>(ebpf, name)?;
    match map.remove(key) {
        Ok(()) => Ok(true),
        Err(MapError::KeyNotFound) => Ok(false),
        Err(source) => Err(Error::Map { name, source }),
    }
}

/// The connections the programs keep of the machines at `addresses`, read
/// from the pinned maps under `pins` by a caller that holds no lock of the
/// network's: each with the map it is in.
pub fn connections_of(
    pins: &Path,
    addresses: &BTreeSet<Ipv4Addr>,
) -> Result<Vec<(&'static str, maps::FlowKey)>, Error> {
    let machines: BTreeSet<Address> = addresses.iter().map(Ipv4Addr::octets).collect();
    let mut found = Vec::new();
    keys_in::<maps::Through>(pins, names::FLOWS, &machines, &mut found)?;
    keys_in::<maps::Back>(pins, names::ANSWERS, &machines, &mut found)?;
    keys_in::<u64>(pins, names::OPENED, &machines, &mut found)?;
    keys_in::<maps::Left>(pins, names::LEFT, &machines, &mut found)?;
    Ok(found)
}

fn keys_in<V: Pod>(
    pins: &Path,
    name: &'static str,
    machines: &BTreeSet<Address>,
    found: &mut Vec<(&'static str, maps::FlowKey)>,
) -> Result<(), Error> {
    let failed = |source| Error::Map { name, source };
    let data = MapData::from_pin(pins.join(name)).map_err(failed)?;
    let map = aya::maps::Map::from_map_data(data).map_err(failed)?;
    let table: Table<MapData, maps::FlowKey, V> = Table::try_from(map).map_err(failed)?;
    for key in table.keys() {
        match key {
            Ok(key) if machines.contains(&key.machine) => found.push((name, key)),
            Ok(_) | Err(MapError::KeyNotFound) => {}
            Err(source) => return Err(failed(source)),
        }
    }
    Ok(())
}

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

#[cfg(test)]
mod pin_race_tests {
    use super::pinned_meanwhile;

    fn refused(errno: i32) -> aya::maps::MapError {
        aya::maps::MapError::PinError {
            name: Some(String::from("fabric_learned")),
            error: aya::pin::PinError::SyscallError(aya::sys::SyscallError {
                call: "BPF_OBJ_PIN",
                io_error: std::io::Error::from_raw_os_error(errno),
            }),
        }
    }

    #[test]
    fn a_pin_refused_as_there_already_is_one_taken_and_no_other_refusal() {
        assert!(pinned_meanwhile(&refused(libc::EEXIST)));
        assert!(!pinned_meanwhile(&refused(libc::EPERM)));
    }
}
