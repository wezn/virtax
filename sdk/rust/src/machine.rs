//! A machine as the control API tells it, and what a machine is made of.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, SystemTime};

use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

use crate::ids::{DiskId, MachineId, NetworkId, NodeName, PointId, StoreId};
use crate::units::Bytes;
use crate::wire;
use crate::words::words;

words! {
    /// The phase a machine is in, or is wanted in.
    Phase, "phase" {
        /// It is not running, and holds no memory: it boots again when started.
        Stopped => "stopped",
        /// It runs on a worker.
        Running => "running",
        /// It keeps its memory on its worker and does nothing until it is resumed.
        Paused => "paused",
        /// Its memory is put away in the pool and it uses no worker until it is woken.
        Hibernated => "hibernated",
    }
}

impl Phase {
    pub(crate) fn from_wire(phase: model::Phase) -> Self {
        match phase {
            model::Phase::Stopped => Self::Stopped,
            model::Phase::Running => Self::Running,
            model::Phase::Paused => Self::Paused,
            model::Phase::Hibernated => Self::Hibernated,
        }
    }

    pub(crate) fn wire(self) -> model::Phase {
        match self {
            Self::Stopped => model::Phase::Stopped,
            Self::Running => model::Phase::Running,
            Self::Paused => model::Phase::Paused,
            Self::Hibernated => model::Phase::Hibernated,
        }
    }
}

words! {
    /// How a machine boots.
    Kind, "kind" {
        /// virtax's kernel and init, running a command much like a container, from an OCI image's files.
        Oci => "oci",
        /// Through firmware, like any computer, from a disk that brings its own system.
        Efi => "efi",
    }
}

impl Kind {
    pub(crate) fn from_wire(kind: model::Kind) -> Self {
        match kind {
            model::Kind::Oci => Self::Oci,
            model::Kind::Efi => Self::Efi,
        }
    }

    pub(crate) fn wire(self) -> model::Kind {
        match self {
            Self::Oci => model::Kind::Oci,
            Self::Efi => model::Kind::Efi,
        }
    }
}

words! {
    /// What happens when an oci machine's command ends.
    WhenItEnds, "choice of what happens when the command ends" {
        /// The machine stops.
        Stop => "stop",
        /// init starts the command again in the same machine.
        Restart => "restart",
        /// init starts the command again only when it failed.
        RestartOnFailure => "restart-on-failure",
    }
}

impl WhenItEnds {
    fn from_wire(when: model::WhenItEnds) -> Self {
        match when {
            model::WhenItEnds::Stop => Self::Stop,
            model::WhenItEnds::Restart => Self::Restart,
            model::WhenItEnds::RestartOnFailure => Self::RestartOnFailure,
        }
    }

    pub(crate) fn wire(self) -> model::WhenItEnds {
        match self {
            Self::Stop => model::WhenItEnds::Stop,
            Self::Restart => model::WhenItEnds::Restart,
            Self::RestartOnFailure => model::WhenItEnds::RestartOnFailure,
        }
    }
}

words! {
    /// What a machine was doing when it was called off.
    Doing, "thing a machine does" {
        /// Moving to another worker.
        Move => "move",
        /// Hibernating.
        Hibernation => "hibernation",
        /// Starting.
        Start => "start",
    }
}

impl Doing {
    pub(crate) fn from_wire(doing: cluster::Doing) -> Self {
        match doing {
            cluster::Doing::Move => Self::Move,
            cluster::Doing::Hibernation => Self::Hibernation,
            cluster::Doing::Start => Self::Start,
        }
    }
}

/// How far a machine can be grown while it runs: a limit on its processors, its memory, or both.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Most {
    /// The most processors; any number the worker has when not given.
    pub cpus: Option<u32>,
    /// The most memory; whatever the worker can give when not given.
    pub memory: Option<Bytes>,
}

impl Most {
    /// No limit yet: add one with [`Most::cpus`] and [`Most::memory`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// At most this many processors.
    #[must_use]
    pub fn cpus(mut self, cpus: u32) -> Self {
        self.cpus = Some(cpus);
        self
    }

    /// At most this much memory.
    #[must_use]
    pub fn memory(mut self, memory: Bytes) -> Self {
        self.memory = Some(memory);
        self
    }

    pub(crate) fn from_wire(most: model::Most) -> Self {
        Self {
            cpus: (most.cpus > 0).then_some(most.cpus),
            memory: (most.memory > 0).then_some(Bytes::new(most.memory)),
        }
    }

    pub(crate) fn wire(self, at: &str) -> Result<model::MostGiven, crate::Error> {
        Ok(model::MostGiven {
            cpus: self.cpus,
            memory: self
                .memory
                .map(|memory| memory.sent(&format!("{at}.memory")))
                .transpose()?,
        })
    }
}

impl fmt::Display for Most {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.cpus, self.memory) {
            (Some(cpus), Some(memory)) => write!(f, "{cpus} processors and {memory}"),
            (Some(cpus), None) => write!(f, "{cpus} processors"),
            (None, Some(memory)) => write!(f, "{memory}"),
            (None, None) => f.write_str("no limit"),
        }
    }
}

/// The processors and memory a machine starts with, and how far it may be grown. [`Size::default`] is 1 processor and
/// 1 GiB of memory, as `vx machine create` gives a machine; set either with [`Size::cpus`] or [`Size::memory`] and the
/// other keeps its default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Size {
    /// Processors.
    pub cpus: u32,
    /// Memory.
    pub memory: Bytes,
    /// How far it may be grown while it runs; as far as its worker allows when not given.
    pub most: Option<Most>,
}

impl Size {
    /// This many processors and this much memory.
    #[must_use]
    pub fn new(cpus: u32, memory: Bytes) -> Self {
        Self {
            cpus,
            memory,
            most: None,
        }
    }

    /// This many processors.
    #[must_use]
    pub fn cpus(mut self, cpus: u32) -> Self {
        self.cpus = cpus;
        self
    }

    /// This much memory.
    #[must_use]
    pub fn memory(mut self, memory: Bytes) -> Self {
        self.memory = memory;
        self
    }

    /// Never grown past this.
    #[must_use]
    pub fn most(mut self, most: Most) -> Self {
        self.most = Some(most);
        self
    }

    pub(crate) fn wire(self, at: &str) -> Result<model::Size, crate::Error> {
        Ok(model::Size {
            cpus: self.cpus,
            memory: self.memory.sent(&format!("{at}.memory"))?,
            most: self
                .most
                .map(|most| most.wire(&format!("{at}.most")))
                .transpose()?,
        })
    }
}

impl Default for Size {
    fn default() -> Self {
        Self::new(1, Bytes::gib(1))
    }
}

words! {
    /// Whether a rule lets traffic out or keeps it in.
    Action, "action" {
        /// It may leave.
        Allow => "allow",
        /// It may not leave.
        Deny => "deny",
    }
}

words! {
    /// The protocol a rule is about.
    Protocol, "protocol" {
        /// TCP.
        Tcp => "tcp",
        /// UDP.
        Udp => "udp",
        /// ICMP.
        Icmp => "icmp",
    }
}

/// One port, or a span of ports from one to another, both included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ports {
    /// One port.
    One(u16),
    /// From the first to the last, both included.
    Span(u16, u16),
}

/// What a machine may send to the outside through a net, judged by where it goes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Rule {
    /// Whether what matches may leave.
    pub action: Action,
    /// Where it goes, as an address block such as `10.0.0.0/8`.
    pub to: String,
    /// Only this protocol; every protocol when not given.
    pub protocol: Option<Protocol>,
    /// Only these ports; every port when empty.
    pub ports: Vec<Ports>,
}

impl Rule {
    /// Lets what goes to `to` leave.
    #[must_use]
    pub fn allow(to: impl Into<String>) -> Self {
        Self {
            action: Action::Allow,
            to: to.into(),
            protocol: None,
            ports: Vec::new(),
        }
    }

    /// Keeps what goes to `to` in.
    #[must_use]
    pub fn deny(to: impl Into<String>) -> Self {
        Self {
            action: Action::Deny,
            ..Self::allow(to)
        }
    }

    /// Only for this protocol.
    #[must_use]
    pub fn protocol(mut self, protocol: Protocol) -> Self {
        self.protocol = Some(protocol);
        self
    }

    /// Only for this port or span of ports; several add up.
    #[must_use]
    pub fn ports(mut self, ports: Ports) -> Self {
        self.ports.push(ports);
        self
    }

    fn from_wire(rule: model::Rule) -> Result<Self, crate::Error> {
        Ok(Self {
            action: match rule.action() {
                model::rule::Action::Allow => Action::Allow,
                model::rule::Action::Deny => Action::Deny,
            },
            protocol: rule.protocol.map(|_| match rule.protocol() {
                model::rule::Protocol::Tcp => Protocol::Tcp,
                model::rule::Protocol::Udp => Protocol::Udp,
                model::rule::Protocol::Icmp => Protocol::Icmp,
            }),
            to: rule.to,
            ports: rule
                .ports
                .into_iter()
                .filter_map(|ports| ports.port_or_range)
                .map(|ports| match ports {
                    model::port_or_range::PortOrRange::Port(port) => {
                        Ok(Ports::One(wire::port("rules.ports", port)?))
                    }
                    model::port_or_range::PortOrRange::Ports(span) => Ok(Ports::Span(
                        wire::port("rules.ports.from", span.from)?,
                        wire::port("rules.ports.to", span.to)?,
                    )),
                })
                .collect::<Result<_, crate::Error>>()?,
        })
    }

    fn wire(self) -> model::Rule {
        model::Rule {
            action: match self.action {
                Action::Allow => model::rule::Action::Allow,
                Action::Deny => model::rule::Action::Deny,
            }
            .into(),
            to: self.to,
            protocol: self.protocol.map(|protocol| {
                match protocol {
                    Protocol::Tcp => model::rule::Protocol::Tcp,
                    Protocol::Udp => model::rule::Protocol::Udp,
                    Protocol::Icmp => model::rule::Protocol::Icmp,
                }
                .into()
            }),
            ports: self
                .ports
                .into_iter()
                .map(|ports| model::PortOrRange {
                    port_or_range: Some(match ports {
                        Ports::One(port) => {
                            model::port_or_range::PortOrRange::Port(u32::from(port))
                        }
                        Ports::Span(from, to) => {
                            model::port_or_range::PortOrRange::Ports(model::PortRange {
                                from: u32::from(from),
                                to: u32::from(to),
                            })
                        }
                    }),
                })
                .collect(),
        }
    }
}

/// What a machine may send to the outside through a net.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Egress {
    /// Everything.
    #[default]
    Everything,
    /// Nothing.
    Nothing,
    /// What the rules say: they are tried in order and the first that matches decides; what none matches may leave.
    Rules(Vec<Rule>),
}

impl Egress {
    /// A net's egress as the cluster keeps it. One that says nothing, which
    /// an older build could keep, is shown as what a worker does with it:
    /// nothing.
    fn from_wire(egress: Option<model::Egress>) -> Result<Self, crate::Error> {
        Ok(match egress.map(|egress| egress.egress) {
            None | Some(Some(model::egress::Egress::Everything(true))) => Self::Everything,
            Some(None | Some(model::egress::Egress::Everything(false))) => Self::Nothing,
            Some(Some(model::egress::Egress::Rules(rules))) => Self::Rules(
                rules
                    .rules
                    .into_iter()
                    .map(Rule::from_wire)
                    .collect::<Result<_, _>>()?,
            ),
        })
    }

    pub(crate) fn wire(self) -> model::Egress {
        model::Egress {
            egress: Some(match self {
                Self::Everything => model::egress::Egress::Everything(true),
                Self::Nothing => model::egress::Egress::Everything(false),
                Self::Rules(rules) => model::egress::Egress::Rules(model::Rules {
                    rules: rules.into_iter().map(Rule::wire).collect(),
                }),
            }),
        }
    }
}

/// A disk a machine has, under a name of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Block {
    /// Its name in the machine; `boot` is the disk the machine starts from.
    pub name: String,
    /// The disk.
    pub disk: DiskId,
    /// Where an oci machine mounts the disk's file system.
    pub mount_at: Option<String>,
}

impl Block {
    /// The disk, under this name in the machine.
    #[must_use]
    pub fn new(name: impl Into<String>, disk: impl Into<DiskId>) -> Self {
        Self {
            name: name.into(),
            disk: disk.into(),
            mount_at: None,
        }
    }

    /// An oci machine mounts the disk's file system here.
    #[must_use]
    pub fn mount_at(mut self, path: impl Into<String>) -> Self {
        self.mount_at = Some(path.into());
        self
    }

    /// Whether this is the disk the machine starts from.
    #[must_use]
    pub fn is_boot(&self) -> bool {
        self.name == "boot"
    }
}

/// A machine's way onto a network, under a name of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Net {
    /// Its name in the machine.
    pub name: String,
    /// The network.
    pub network: NetworkId,
    /// Its address; one is picked when a net is asked for without.
    pub address: Option<String>,
    /// What the machine may send to the outside through it.
    pub egress: Egress,
    /// The names it is found by on its network.
    pub names: Vec<String>,
}

impl Net {
    /// A net on the network, under this name in the machine.
    #[must_use]
    pub fn new(name: impl Into<String>, network: impl Into<NetworkId>) -> Self {
        Self {
            name: name.into(),
            network: network.into(),
            address: None,
            egress: Egress::Everything,
            names: Vec::new(),
        }
    }

    /// With this address, which has to be free.
    #[must_use]
    pub fn address(mut self, address: impl Into<String>) -> Self {
        self.address = Some(address.into());
        self
    }

    /// Sending to the outside only as this says.
    #[must_use]
    pub fn egress(mut self, egress: Egress) -> Self {
        self.egress = egress;
        self
    }

    /// Found on its network by this name too; several add up.
    #[must_use]
    pub fn found_as(mut self, name: impl Into<String>) -> Self {
        self.names.push(name.into());
        self
    }
}

/// A block or a net of a machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Device {
    /// A disk.
    Block(Block),
    /// A way onto a network.
    Net(Net),
}

impl Device {
    /// Its name in the machine.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Block(block) => &block.name,
            Self::Net(net) => &net.name,
        }
    }

    pub(crate) fn from_wire(device: model::Device) -> Result<Option<Self>, crate::Error> {
        let Some(kind) = device.kind else {
            return Ok(None);
        };
        Ok(Some(match kind {
            model::device::Kind::Block(block) => Self::Block(Block {
                name: block.name,
                disk: block.disk.into(),
                mount_at: block.mount_at,
            }),
            model::device::Kind::Net(net) => Self::Net(Net {
                name: net.name,
                network: net.network.into(),
                address: net.address,
                egress: Egress::from_wire(net.egress)?,
                names: net.names,
            }),
        }))
    }

    pub(crate) fn wire(self) -> model::Device {
        model::Device {
            kind: Some(match self {
                Self::Block(block) => model::device::Kind::Block(model::BlockDevice {
                    name: block.name,
                    disk: block.disk.into(),
                    mount_at: block.mount_at,
                }),
                Self::Net(net) => model::device::Kind::Net(model::NetDevice {
                    name: net.name,
                    network: net.network.into(),
                    address: net.address,
                    egress: Some(net.egress.wire()),
                    names: net.names,
                    scope: None,
                }),
            }),
        }
    }
}

impl From<Block> for Device {
    fn from(block: Block) -> Self {
        Self::Block(block)
    }
}

impl From<Net> for Device {
    fn from(net: Net) -> Self {
        Self::Net(net)
    }
}

/// What a machine is made of now.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Shape {
    /// Processors.
    pub cpus: u32,
    /// Memory.
    pub memory: Bytes,
    /// How far it may be grown.
    pub most: Option<Most>,
    /// How it boots.
    pub kind: Kind,
    /// Every device, the boot disk among them.
    pub devices: Vec<Device>,
}

impl Shape {
    /// Its blocks, the boot disk among them.
    pub fn blocks(&self) -> impl Iterator<Item = &Block> {
        self.devices.iter().filter_map(|device| match device {
            Device::Block(block) => Some(block),
            Device::Net(_) => None,
        })
    }

    /// Its nets.
    pub fn nets(&self) -> impl Iterator<Item = &Net> {
        self.devices.iter().filter_map(|device| match device {
            Device::Net(net) => Some(net),
            Device::Block(_) => None,
        })
    }

    pub(crate) fn from_wire(shape: model::Shape) -> Result<Self, crate::Error> {
        Ok(Self {
            cpus: shape.cpus,
            memory: Bytes::new(shape.memory),
            kind: Kind::from_wire(shape.kind()),
            most: shape.most.map(Most::from_wire),
            devices: shape
                .devices
                .into_iter()
                .filter_map(|device| Device::from_wire(device).transpose())
                .collect::<Result<_, _>>()?,
        })
    }
}

/// A secret, by the store it is kept in and its name there. Its value never leaves the cluster.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct SecretRef {
    /// The store.
    pub store: StoreId,
    /// Its name in the store.
    pub name: String,
}

impl SecretRef {
    /// The secret of this name in the store.
    #[must_use]
    pub fn new(store: impl Into<StoreId>, name: impl Into<String>) -> Self {
        Self {
            store: store.into(),
            name: name.into(),
        }
    }

    pub(crate) fn wire(self) -> model::SecretRef {
        model::SecretRef {
            store: self.store.into(),
            name: self.name,
        }
    }
}

impl fmt::Display for SecretRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.store, self.name)
    }
}

/// The value of a variable in a machine's environment: written out, or a secret the machine is given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnvValue {
    /// This text.
    Text(String),
    /// The secret's value, which only the machine sees.
    Secret(SecretRef),
}

impl From<&str> for EnvValue {
    fn from(text: &str) -> Self {
        Self::Text(text.to_owned())
    }
}

impl From<String> for EnvValue {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<SecretRef> for EnvValue {
    fn from(secret: SecretRef) -> Self {
        Self::Secret(secret)
    }
}

impl EnvValue {
    fn from_wire(value: model::EnvValue) -> Option<Self> {
        Some(match value.env_value? {
            model::env_value::EnvValue::Value(text) => Self::Text(text),
            model::env_value::EnvValue::Secret(secret) => {
                Self::Secret(SecretRef::new(secret.store, secret.name))
            }
        })
    }

    pub(crate) fn wire(self) -> model::EnvValue {
        model::EnvValue {
            env_value: Some(match self {
                Self::Text(text) => model::env_value::EnvValue::Value(text),
                Self::Secret(secret) => model::env_value::EnvValue::Secret(secret.wire()),
            }),
        }
    }
}

/// A secret written into a file inside a machine.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SecretFile {
    /// Where the file is.
    pub path: String,
    /// The secret it holds.
    pub secret: SecretRef,
    /// Its mode, such as `0o400`.
    pub mode: Option<u32>,
    /// Whose file it is, by name or number.
    pub user: Option<String>,
}

impl SecretFile {
    /// The secret, written to this path.
    #[must_use]
    pub fn new(path: impl Into<String>, secret: SecretRef) -> Self {
        Self {
            path: path.into(),
            secret,
            mode: None,
            user: None,
        }
    }

    /// With this mode, such as `0o400`.
    #[must_use]
    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = Some(mode);
        self
    }

    /// Owned by this user, by name or number.
    #[must_use]
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.user = Some(user.into());
        self
    }

    fn wire(self) -> model::SecretFile {
        model::SecretFile {
            path: self.path,
            secret: Some(self.secret.wire()),
            mode: self.mode,
            user: self.user,
        }
    }
}

/// What a machine's command is given besides its arguments: variables, whole stores of secrets, and secret files.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Environment {
    /// Its variables.
    pub env: BTreeMap<String, EnvValue>,
    /// Stores whose every secret becomes a variable of the same name.
    pub env_from: Vec<StoreId>,
    /// Secrets written into files.
    pub files: Vec<SecretFile>,
}

impl Environment {
    /// Nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// With this variable.
    #[must_use]
    pub fn env(mut self, name: impl Into<String>, value: impl Into<EnvValue>) -> Self {
        self.env.insert(name.into(), value.into());
        self
    }

    /// With every secret of the store as a variable.
    #[must_use]
    pub fn env_from(mut self, store: impl Into<StoreId>) -> Self {
        self.env_from.push(store.into());
        self
    }

    /// With this secret file.
    #[must_use]
    pub fn file(mut self, file: SecretFile) -> Self {
        self.files.push(file);
        self
    }

    fn from_wire(environment: model::Environment) -> Self {
        Self {
            env: environment
                .env
                .into_iter()
                .filter_map(|(name, value)| Some((name, EnvValue::from_wire(value)?)))
                .collect(),
            env_from: environment
                .env_from
                .into_iter()
                .map(StoreId::from)
                .collect(),
            files: environment
                .files
                .into_iter()
                .map(|file| SecretFile {
                    path: file.path,
                    secret: {
                        let secret = file.secret.unwrap_or_default();
                        SecretRef::new(secret.store, secret.name)
                    },
                    mode: file.mode,
                    user: file.user,
                })
                .collect(),
        }
    }

    pub(crate) fn wire(self) -> model::Environment {
        model::Environment {
            env: self
                .env
                .into_iter()
                .map(|(name, value)| (name, value.wire()))
                .collect(),
            env_from: self.env_from.into_iter().map(String::from).collect(),
            files: self.files.into_iter().map(SecretFile::wire).collect(),
        }
    }
}

/// A guest service a machine uses, with the configuration it is given.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct UsesService {
    /// The service, by the name the cluster's configuration gives it.
    pub service: String,
    /// Its configuration for this machine, as JSON.
    pub config: Option<String>,
}

impl UsesService {
    /// The service, with no configuration of its own.
    #[must_use]
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
            config: None,
        }
    }

    /// With this configuration, as JSON.
    #[must_use]
    pub fn config(mut self, json: impl Into<String>) -> Self {
        self.config = Some(json.into());
        self
    }

    pub(crate) fn from_wire(uses: model::UsesService) -> Self {
        Self {
            service: uses.service,
            config: uses.config,
        }
    }

    pub(crate) fn wire(self) -> model::UsesService {
        model::UsesService {
            service: self.service,
            config: self.config,
        }
    }
}

/// What an oci machine runs: whatever is not given comes from its boot disk's image.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Run {
    /// In place of what the image says to run first.
    pub command: Vec<String>,
    /// In place of the image's own arguments.
    pub args: Vec<String>,
    /// The directory it runs in.
    pub workdir: Option<String>,
    /// The user it runs as, by name or number.
    pub user: Option<String>,
    /// What happens when the command ends.
    pub when_it_ends: Option<WhenItEnds>,
    /// The signal that asks the command to end when the machine is stopped, such as `TERM`.
    pub stop_signal: Option<String>,
}

impl Run {
    pub(crate) fn wire(self) -> model::Run {
        model::Run {
            command: self.command,
            args: self.args,
            workdir: self.workdir,
            user: self.user,
            when_it_ends: self.when_it_ends.map(|when| when.wire().into()),
            stop_signal: self.stop_signal,
        }
    }
}

/// What an oci machine runs and is given.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Inside {
    /// What it runs.
    pub run: Run,
    /// What it is given.
    pub environment: Environment,
    /// The guest services it uses.
    pub services: Vec<UsesService>,
}

impl Inside {
    pub(crate) fn from_wire(inside: model::Inside) -> Self {
        let run = inside.run.unwrap_or_default();
        Self {
            run: Run {
                when_it_ends: run
                    .when_it_ends
                    .map(|_| WhenItEnds::from_wire(run.when_it_ends())),
                command: run.command,
                args: run.args,
                workdir: run.workdir,
                user: run.user,
                stop_signal: run.stop_signal,
            },
            environment: Environment::from_wire(inside.environment.unwrap_or_default()),
            services: inside
                .services
                .into_iter()
                .map(UsesService::from_wire)
                .collect(),
        }
    }

    pub(crate) fn wire(self) -> model::Inside {
        model::Inside {
            run: Some(self.run.wire()),
            environment: Some(self.environment.wire()),
            services: self.services.into_iter().map(UsesService::wire).collect(),
        }
    }
}

/// How an oci machine's command last ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ended {
    /// It exited with this code.
    Code(i32),
    /// It was ended by this signal.
    Signal(String),
}

/// The last move, hibernation or start of a machine that was called off.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CalledOff {
    /// What was called off.
    pub doing: Doing,
    /// Why, in the cluster's own words.
    pub why: String,
    /// When.
    pub at: Option<SystemTime>,
}

/// A machine, as the cluster has it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Machine {
    /// Its id.
    pub id: MachineId,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was made.
    pub made: Option<SystemTime>,
    /// What it is made of now.
    pub shape: Shape,
    /// For an oci machine: what it runs and is given, with what its image says filled in.
    pub inside: Option<Inside>,
    /// How an oci machine's command last ended, if it has.
    pub ended: Option<Ended>,
    /// The worker it is on; none while it is stopped or hibernated.
    pub on: Option<NodeName>,
    /// The phase it is in: the machine's, not its command's. With `when_it_ends` set to start the command again, a
    /// command that keeps failing leaves the machine running, and only what it writes says how it goes.
    pub phase: Phase,
    /// The phase it is wanted in.
    pub wanted: Phase,
    /// The point it carries on from when it next starts.
    pub from: Option<PointId>,
    /// Why it is not yet as it is wanted, in words, when that is known.
    pub waiting: Option<String>,
    /// The worker it is being moved to.
    pub moving: Option<NodeName>,
    /// The worker it came from, from the change that moved it to the worker it is on until that worker says it
    /// runs or is paused there: that worker still holds it still, and it may still be brought back
    /// ([`MachineHandle::back`](crate::MachineHandle::back)).
    pub arriving: Option<NodeName>,
    /// While it is moving, when the move asked for a span of its own: the longest it may be held still for the switch.
    pub held_still_at_most: Option<Duration>,
    /// While it is wanted stopped and the stop was not forced: how long it is given to shut down by itself.
    pub gently: Option<Duration>,
    /// The last move, hibernation or start of it that was called off.
    pub called_off: Option<CalledOff>,
}

impl Machine {
    pub(crate) fn from_wire(placed: cluster::Placed) -> Result<Self, crate::Error> {
        Ok(Self {
            phase: Phase::from_wire(placed.phase()),
            wanted: Phase::from_wire(placed.wanted()),
            id: placed.id.into(),
            name: placed.name,
            labels: wire::labels(placed.labels),
            tags: placed.tags,
            made: wire::time(placed.made.as_ref()),
            shape: Shape::from_wire(placed.shape.unwrap_or_default())?,
            inside: placed.inside.map(Inside::from_wire),
            ended: placed.ended.map(|ended| match ended {
                cluster::placed::Ended::Code(code) => Ended::Code(code),
                cluster::placed::Ended::Signal(signal) => Ended::Signal(signal),
            }),
            on: placed.on.and_then(wire::some).map(NodeName::from),
            from: placed.from.and_then(wire::some).map(PointId::from),
            waiting: placed.waiting.and_then(wire::some),
            moving: placed.moving.and_then(wire::some).map(NodeName::from),
            arriving: placed
                .arriving
                .map(|arriving| NodeName::from(arriving.from)),
            held_still_at_most: placed.held_still_at_most.map(Duration::from_millis),
            gently: placed.gently.map(Duration::from_secs),
            called_off: placed.called_off.map(|off| CalledOff {
                doing: Doing::from_wire(off.doing()),
                at: wire::time(off.at.as_ref()),
                why: off.why,
            }),
        })
    }
}

/// What a machine is now wanted to be, as a call that changes its phase answers.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Wanted {
    /// The machine.
    pub machine: MachineId,
    /// The phase it is now wanted in.
    pub wanted: Phase,
    /// With a stop that is not forced: how long a running machine is given to shut down by itself.
    pub gently: Option<Duration>,
}

impl Wanted {
    pub(crate) fn from_wire(wanted: cluster::Wanted) -> Self {
        Self {
            wanted: Phase::from_wire(wanted.wanted()),
            machine: wanted.machine.into(),
            gently: wanted.gently.map(Duration::from_secs),
        }
    }
}
