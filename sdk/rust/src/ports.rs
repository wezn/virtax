//! Ranges of outside addresses, and the public ports given out from them.

use std::collections::BTreeMap;
use std::time::SystemTime;

use virtax_client::api::{port as api, range as ranges_api};
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

use crate::Error;
use crate::client::Client;
use crate::ids::{MachineId, NodeName, PortId, RangeName};
use crate::machine::Ports;
use crate::wire::{self, Describing, Matching, describing, matching, sends};
use crate::words::words;

words! {
    /// What a range's addresses are for.
    RangeUse, "use of a range" {
        /// Public ports: each of its addresses' ports is given out on its own.
        Ports => "ports",
        /// Hosts: names in DNS that ingress nodes take in on ports 80 and 443.
        Hosts => "hosts",
    }
}

words! {
    /// The protocol of a public port. A TCP port and a UDP port of the same number are two ports.
    PortProtocol, "protocol of a port" {
        /// TCP.
        Tcp => "tcp",
        /// UDP.
        Udp => "udp",
    }
}

impl PortProtocol {
    fn from_wire(protocol: cluster::Protocol) -> Self {
        match protocol {
            cluster::Protocol::Tcp => Self::Tcp,
            cluster::Protocol::Udp => Self::Udp,
        }
    }

    fn wire(self) -> cluster::Protocol {
        match self {
            Self::Tcp => cluster::Protocol::Tcp,
            Self::Udp => cluster::Protocol::Udp,
        }
    }
}

/// An address of a range and the ingress node that holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Held {
    /// The address.
    pub address: String,
    /// The ingress node that holds it.
    pub by: NodeName,
}

/// A range of outside addresses, as the cluster's configuration has it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Range {
    /// Its name.
    pub name: RangeName,
    /// What its addresses are for.
    pub used_for: RangeUse,
    /// Its addresses, as address blocks.
    pub blocks: Vec<String>,
    /// Which ingress node holds each of its addresses; an address no node holds is missing.
    pub held: Vec<Held>,
    /// In a range for ports: the spans of ports given out on its addresses, and no others; every port when empty.
    pub only: Vec<Ports>,
}

impl Range {
    fn from_wire(range: cluster::Range) -> Result<Self, Error> {
        Ok(Self {
            used_for: match range.r#use() {
                cluster::RangeUse::Ports => RangeUse::Ports,
                cluster::RangeUse::Hosts => RangeUse::Hosts,
            },
            name: range.name.into(),
            blocks: range.blocks,
            held: range
                .held
                .into_iter()
                .map(|held| Held {
                    address: held.address,
                    by: held.by.into(),
                })
                .collect(),
            only: range
                .only
                .into_iter()
                .map(|span| {
                    Ok(Ports::Span(
                        wire::port("only.from", span.from)?,
                        wire::port("only.to", span.to)?,
                    ))
                })
                .collect::<Result<_, Error>>()?,
        })
    }
}

/// A port of one of a machine's nets: where a public port sends what arrives at it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Target {
    /// The machine.
    pub machine: MachineId,
    /// The net of the machine, by its name.
    pub net: String,
    /// The port on that net.
    pub port: u16,
}

impl Target {
    /// This port of the machine's net of this name.
    #[must_use]
    pub fn new(machine: impl Into<MachineId>, net: impl Into<String>, port: u16) -> Self {
        Self {
            machine: machine.into(),
            net: net.into(),
            port,
        }
    }

    fn wire(self) -> cluster::Target {
        cluster::Target {
            machine: self.machine.into(),
            net: self.net,
            port: u32::from(self.port),
        }
    }
}

/// One port of one outside address, for one protocol, given out to a caller.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PublicPort {
    /// Its id.
    pub id: PortId,
    /// The range its address is in.
    pub range: RangeName,
    /// Its outside address.
    pub address: String,
    /// Its number.
    pub port: u16,
    /// Its protocol.
    pub protocol: PortProtocol,
    /// Where what arrives at it goes; with none it is dropped.
    pub to: Option<Target>,
    /// Who may reach it, by address block; everyone when empty.
    pub from: Vec<String>,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was given out.
    pub made: Option<SystemTime>,
}

impl PublicPort {
    fn from_wire(given: cluster::PublicPort) -> Result<Self, Error> {
        Ok(Self {
            protocol: PortProtocol::from_wire(given.protocol()),
            id: given.id.into(),
            range: given.range.into(),
            address: given.address,
            port: wire::port("port", given.port)?,
            to: given
                .to
                .map(|to| {
                    Ok::<_, Error>(Target {
                        machine: to.machine.into(),
                        net: to.net,
                        port: wire::port("to.port", to.port)?,
                    })
                })
                .transpose()?,
            from: given.from,
            name: given.name,
            labels: wire::labels(given.labels),
            tags: given.tags,
            made: wire::time(given.made.as_ref()),
        })
    }
}

/// The blocks, or none when there are none: everyone may connect.
fn blocks<B: Into<String>>(blocks: impl IntoIterator<Item = B>) -> Option<model::AddressBlocks> {
    let blocks: Vec<String> = blocks.into_iter().map(Into::into).collect();
    (!blocks.is_empty()).then_some(model::AddressBlocks { blocks })
}

impl Client {
    /// The cluster's ranges of outside addresses.
    #[must_use]
    pub fn ranges(&self) -> Ranges {
        Ranges {
            client: self.clone(),
        }
    }

    /// Giving out and finding public ports.
    #[must_use]
    pub fn ports(&self) -> PublicPorts {
        PublicPorts {
            client: self.clone(),
        }
    }

    /// One public port, by its id.
    #[must_use]
    pub fn port(&self, id: impl Into<PortId>) -> PortHandle {
        PortHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// The cluster's ranges: [`Client::ranges`]. They are configuration, not something a caller makes.
#[derive(Clone, Debug)]
pub struct Ranges {
    client: Client,
}

impl Ranges {
    /// One range.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchRange`](crate::Missing::NoSuchRange) when there is none of this name.
    pub async fn get(&self, name: impl Into<RangeName>) -> Result<Range, Error> {
        let request = ranges_api::GetRequest {
            range: name.into().into(),
        };
        let range = self.client.services.range.clone().get(request).await?;
        Range::from_wire(range.into_inner())
    }

    /// Every range.
    ///
    /// # Errors
    ///
    /// When the control API cannot answer.
    pub async fn list(&self) -> Result<Vec<Range>, Error> {
        let list = self
            .client
            .services
            .range
            .clone()
            .list(ranges_api::ListRequest {})
            .await?;
        list.into_inner()
            .ranges
            .into_iter()
            .map(Range::from_wire)
            .collect()
    }
}

/// Giving out and finding public ports: [`Client::ports`].
#[derive(Clone, Debug)]
pub struct PublicPorts {
    client: Client,
}

impl PublicPorts {
    /// Gives out a port of an address of a range for ports. The address and the port are picked unless given, and what
    /// arrives at it is dropped until [`Allocate::to`] or [`PortHandle::point`] says where it goes.
    pub fn allocate(&self, range: impl Into<RangeName>, protocol: PortProtocol) -> Allocate {
        Allocate {
            client: self.client.clone(),
            request: api::AllocateRequest {
                range: range.into().into(),
                protocol: protocol.wire().into(),
                ..Default::default()
            },
            described: Describing::default(),
        }
    }

    /// One public port.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPort`](crate::Missing::NoSuchPort) when there is none of this id.
    pub async fn get(&self, id: impl Into<PortId>) -> Result<PublicPort, Error> {
        let request = api::GetRequest {
            port: id.into().into(),
        };
        let given = self.client.services.port.clone().get(request).await?;
        PublicPort::from_wire(given.into_inner())
    }

    /// Every public port, or fewer when the list is narrowed.
    pub fn list(&self) -> ListPorts {
        ListPorts {
            client: self.client.clone(),
            request: api::ListRequest::default(),
            matching: Matching::default(),
        }
    }
}

/// One public port: [`Client::port`].
#[derive(Clone, Debug)]
pub struct PortHandle {
    client: Client,
    id: PortId,
}

impl PortHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &PortId {
        &self.id
    }

    /// The port as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPort`](crate::Missing::NoSuchPort) when there is none of this id.
    pub async fn get(&self) -> Result<PublicPort, Error> {
        self.client.ports().get(&self.id).await
    }

    /// Changes its name, labels or tags.
    pub fn update(&self) -> UpdatePort {
        UpdatePort {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Sends what arrives at it to this port of a machine from now on, or drops it when `to` is `None`.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPort`](crate::Missing::NoSuchPort) when there is none of this id, and
    /// [`Conflict::NetConnected`](crate::Conflict::NetConnected) when the net is on a connected network, which the outside reaches through its
    /// fabric.
    pub async fn point(&self, to: Option<Target>) -> Result<PublicPort, Error> {
        let request = api::PointRequest {
            port: self.id.clone().into(),
            to: to.map(Target::wire),
        };
        let given = self.client.services.port.clone().point(request).await?;
        PublicPort::from_wire(given.into_inner())
    }

    /// Lets only these address blocks reach it from now on; everyone when there are none.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPort`](crate::Missing::NoSuchPort) when there is none of this id.
    pub async fn allow<B: Into<String>>(
        &self,
        from: impl IntoIterator<Item = B>,
    ) -> Result<PublicPort, Error> {
        let request = api::AllowRequest {
            port: self.id.clone().into(),
            from: blocks(from),
        };
        let given = self.client.services.port.clone().allow(request).await?;
        PublicPort::from_wire(given.into_inner())
    }

    /// Gives the port back: nothing arrives at it any more.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPort`](crate::Missing::NoSuchPort) when there is none of this id.
    pub async fn release(&self) -> Result<PortId, Error> {
        let request = api::ReleaseRequest {
            port: self.id.clone().into(),
        };
        let released = self.client.services.port.clone().release(request).await?;
        Ok(released.into_inner().released.into())
    }
}

/// Gives out a public port: [`PublicPorts::allocate`].
#[derive(Clone, Debug)]
#[must_use = "no port is given out until this is awaited"]
pub struct Allocate {
    client: Client,
    request: api::AllocateRequest,
    described: Describing,
}

impl Allocate {
    /// Sends what arrives at it to this port of a machine. A port is never pointed at a net of a connected network: the
    /// port is then refused with [`Conflict::NetConnected`](crate::Conflict::NetConnected).
    pub fn to(mut self, to: Target) -> Self {
        self.request.to = Some(to.wire());
        self
    }

    /// On this address of the range.
    pub fn address(mut self, address: impl Into<String>) -> Self {
        self.request.address = Some(address.into());
        self
    }

    /// This port, or a port within this span.
    pub fn port(mut self, port: Ports) -> Self {
        self.request.port = Some(model::PortOrRange {
            port_or_range: Some(match port {
                Ports::One(one) => model::port_or_range::PortOrRange::Port(u32::from(one)),
                Ports::Span(from, to) => {
                    model::port_or_range::PortOrRange::Ports(model::PortRange {
                        from: u32::from(from),
                        to: u32::from(to),
                    })
                }
            }),
        });
        self
    }

    /// Lets only these address blocks reach it; everyone unless given.
    pub fn from<B: Into<String>>(mut self, from: impl IntoIterator<Item = B>) -> Self {
        self.request.from = blocks(from);
        self
    }

    describing!();
}

sends!(Allocate => PublicPort, |this| {
    let mut request = this.request;
    request.described = this.described.wire();
    let given = this.client.services.port.clone().allocate(request).await?;
    PublicPort::from_wire(given.into_inner())
});

/// Changes a public port's name, labels or tags: [`PortHandle::update`].
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdatePort {
    client: Client,
    id: PortId,
    described: Describing,
}

impl UpdatePort {
    describing!();
}

sends!(UpdatePort => PublicPort, |this| {
    let request = api::UpdateRequest {
        port: this.id.into(),
        described: this.described.wire(),
    };
    let given = this.client.services.port.clone().update(request).await?;
    PublicPort::from_wire(given.into_inner())
});

/// Lists public ports: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListPorts {
    client: Client,
    request: api::ListRequest,
    matching: Matching,
}

impl ListPorts {
    /// Only those of this range.
    pub fn range(mut self, range: impl Into<RangeName>) -> Self {
        self.request.range = Some(range.into().into());
        self
    }

    /// Only those that send to this machine.
    pub fn machine(mut self, machine: impl Into<MachineId>) -> Self {
        self.request.machine = Some(machine.into().into());
        self
    }

    matching!();
}

sends!(ListPorts => Vec<PublicPort>, |this| {
    let mut request = this.request;
    request.matching = this.matching.wire();
    let list = this.client.services.port.clone().list(request).await?;
    list.into_inner()
        .ports
        .into_iter()
        .map(PublicPort::from_wire)
        .collect()
});
