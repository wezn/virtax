//! Hosts: names in DNS the outside reaches a machine by, through the ingress nodes.

use std::collections::BTreeMap;
use std::time::SystemTime;

use virtax_client::api::host as api;
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

use crate::Error;
use crate::client::Client;
use crate::ids::{CertificateId, HostId, IssuerName, MachineId, ZoneId};
use crate::wire::{self, Describing, Matching, describing, matching, sends};
use crate::words::words;

words! {
    /// What an ingress node does with a host's connections.
    HostMode, "mode of a host" {
        /// It ends TLS, and speaks HTTP to the machine; HTTP on port 80 is sent on to HTTPS.
        Http => "http",
        /// It ends TLS, and passes what is inside to the machine.
        Tls => "tls",
        /// It passes TLS through to the machine, which ends it: the host has no certificate.
        Pass => "pass",
    }
}

impl HostMode {
    fn from_wire(mode: cluster::Mode) -> Self {
        match mode {
            cluster::Mode::Http => Self::Http,
            cluster::Mode::Tls => Self::Tls,
            cluster::Mode::Pass => Self::Pass,
        }
    }

    fn wire(self) -> cluster::Mode {
        match self {
            Self::Http => cluster::Mode::Http,
            Self::Tls => cluster::Mode::Tls,
            Self::Pass => cluster::Mode::Pass,
        }
    }
}

/// A port of a machine, on the address of its first net: where a host sends its connections.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct HostTarget {
    /// The machine.
    pub machine: MachineId,
    /// The port.
    pub port: u16,
}

impl HostTarget {
    /// This port of the machine.
    #[must_use]
    pub fn new(machine: impl Into<MachineId>, port: u16) -> Self {
        Self {
            machine: machine.into(),
            port,
        }
    }

    fn wire(self) -> cluster::HostTarget {
        cluster::HostTarget {
            machine: self.machine.into(),
            port: u32::from(self.port),
        }
    }
}

/// Who keeps a host's name in DNS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostDns {
    /// The name is in one of the cluster's zones, and the cluster keeps its records.
    Cluster {
        /// The zone.
        zone: ZoneId,
    },
    /// The name is in no zone of the cluster: whoever owns it points it at these addresses.
    Owner {
        /// The addresses for hosts.
        addresses: Vec<String>,
    },
}

/// The certificate a host shows: one already made, or one its issuer gets for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CertificateChoice {
    /// This certificate, which has to cover the host's name.
    Certificate(CertificateId),
    /// A certificate this issuer gets for the host's name.
    Issuer(IssuerName),
}

impl From<CertificateId> for CertificateChoice {
    fn from(certificate: CertificateId) -> Self {
        Self::Certificate(certificate)
    }
}

impl From<IssuerName> for CertificateChoice {
    fn from(issuer: IssuerName) -> Self {
        Self::Issuer(issuer)
    }
}

impl CertificateChoice {
    fn wire(self) -> api::CertificateChoice {
        api::CertificateChoice {
            choice: Some(match self {
                Self::Certificate(certificate) => {
                    api::certificate_choice::Choice::Certificate(certificate.into())
                }
                Self::Issuer(issuer) => api::certificate_choice::Choice::Issuer(issuer.into()),
            }),
        }
    }
}

/// A host, as the cluster has it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Host {
    /// Its id.
    pub id: HostId,
    /// The name in DNS the outside reaches it by.
    pub hostname: String,
    /// What the ingress node does with its connections.
    pub mode: HostMode,
    /// Where it sends its connections; none once the machine it pointed at has been removed.
    pub to: Option<HostTarget>,
    /// The certificate the ingress node shows; a pass host has none.
    pub certificate: Option<CertificateId>,
    /// Who may connect, by address block; everyone when empty.
    pub from: Vec<String>,
    /// Whether each connection to the machine starts with the PROXY protocol's header, version 2.
    pub proxy_protocol: Option<bool>,
    /// Whether a connection that arrives while its machine is hibernated wakes the machine.
    pub wakes: bool,
    /// Who keeps its name in DNS.
    pub dns: Option<HostDns>,
    /// Whether the name resolves, from the outside, to the addresses for hosts.
    pub resolves: bool,
    /// Whether it takes connections: its name resolves and its certificate is issued.
    pub ready: bool,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was made.
    pub made: Option<SystemTime>,
}

impl Host {
    fn from_wire(host: cluster::Host) -> Result<Self, Error> {
        Ok(Self {
            mode: HostMode::from_wire(host.mode()),
            id: host.id.into(),
            hostname: host.hostname,
            wakes: host.wakes,
            to: host
                .to
                .map(|to| {
                    Ok::<_, Error>(HostTarget {
                        machine: to.machine.into(),
                        port: wire::port("to.port", to.port)?,
                    })
                })
                .transpose()?,
            certificate: host.certificate.map(CertificateId::from),
            from: host.from,
            proxy_protocol: host.proxy_protocol,
            dns: host.dns.map(|dns| match dns {
                cluster::host::Dns::Cluster(by) => HostDns::Cluster {
                    zone: by.zone.into(),
                },
                cluster::host::Dns::Owner(by) => HostDns::Owner {
                    addresses: by.addresses,
                },
            }),
            resolves: host.resolves,
            ready: host.ready,
            name: host.name,
            labels: wire::labels(host.labels),
            tags: host.tags,
            made: wire::time(host.made.as_ref()),
        })
    }
}

/// The blocks, or none when there are none: everyone may connect.
fn blocks<B: Into<String>>(blocks: impl IntoIterator<Item = B>) -> Option<model::AddressBlocks> {
    let blocks: Vec<String> = blocks.into_iter().map(Into::into).collect();
    (!blocks.is_empty()).then_some(model::AddressBlocks { blocks })
}

impl Client {
    /// Making and finding hosts.
    #[must_use]
    pub fn hosts(&self) -> Hosts {
        Hosts {
            client: self.clone(),
        }
    }

    /// One host, by its id.
    #[must_use]
    pub fn host(&self, id: impl Into<HostId>) -> HostHandle {
        HostHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// Making and finding hosts: [`Client::hosts`].
#[derive(Clone, Debug)]
pub struct Hosts {
    client: Client,
}

impl Hosts {
    /// A new host for the name in DNS, sending its connections to `to`, or nowhere when `to` is none: it then
    /// answers as for a machine that does not answer until it is pointed at one (under the cluster's second rules).
    /// It shows the configuration's default issuer's certificate unless told otherwise; it answers at once, and
    /// [`HostHandle::ready`] answers once it takes connections. A host is never pointed at a machine whose first net is
    /// on a connected network: it is then refused with [`Conflict::NetConnected`](crate::Conflict::NetConnected).
    pub fn create(
        &self,
        hostname: impl Into<String>,
        to: impl Into<Option<HostTarget>>,
    ) -> CreateHost {
        CreateHost {
            client: self.client.clone(),
            request: api::CreateRequest {
                hostname: hostname.into(),
                to: to.into().map(|to| to.wire()),
                ..Default::default()
            },
            described: Describing::default(),
        }
    }

    /// One host.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id.
    pub async fn get(&self, id: impl Into<HostId>) -> Result<Host, Error> {
        let request = api::GetRequest {
            host: id.into().into(),
        };
        let host = self.client.services.host.clone().get(request).await?;
        Host::from_wire(host.into_inner())
    }

    /// Every host, or fewer when the list is narrowed.
    pub fn list(&self) -> ListHosts {
        ListHosts {
            client: self.client.clone(),
            request: api::ListRequest::default(),
            matching: Matching::default(),
        }
    }
}

/// One host: [`Client::host`].
#[derive(Clone, Debug)]
pub struct HostHandle {
    client: Client,
    id: HostId,
}

impl HostHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &HostId {
        &self.id
    }

    async fn answered(
        &self,
        call: impl Future<Output = Result<tonic::Response<cluster::Host>, tonic::Status>>,
    ) -> Result<Host, Error> {
        Host::from_wire(call.await?.into_inner())
    }

    /// The host as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id.
    pub async fn get(&self) -> Result<Host, Error> {
        self.client.hosts().get(&self.id).await
    }

    /// Changes its name, labels or tags.
    pub fn update(&self) -> UpdateHost {
        UpdateHost {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Sends its connections to another port of a machine from now on, or nowhere when `to` is none: the
    /// connections to where it pointed before are cut (under the cluster's second rules).
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id, and
    /// [`Conflict::NetConnected`](crate::Conflict::NetConnected) when the machine's first net is on a connected network: a host is never pointed
    /// at such a machine.
    pub async fn point(&self, to: impl Into<Option<HostTarget>>) -> Result<Host, Error> {
        let request = api::PointRequest {
            host: self.id.clone().into(),
            to: to.into().map(|to| to.wire()),
        };
        self.answered(self.client.services.host.clone().point(request))
            .await
    }

    /// Shows this certificate, or one this issuer gets, from now on.
    ///
    /// # Errors
    ///
    /// [`Invalid::NotCovered`](crate::Invalid::NotCovered) for a certificate that does not cover its name, and
    /// [`Invalid::Unneeded`](crate::Invalid::Unneeded) for a pass host.
    pub async fn certify(&self, certificate: impl Into<CertificateChoice>) -> Result<Host, Error> {
        let request = api::CertifyRequest {
            host: self.id.clone().into(),
            certificate: Some(certificate.into().wire()),
        };
        self.answered(self.client.services.host.clone().certify(request))
            .await
    }

    /// Lets only these address blocks connect from now on; everyone when there are none.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id.
    pub async fn allow<B: Into<String>>(
        &self,
        from: impl IntoIterator<Item = B>,
    ) -> Result<Host, Error> {
        let request = api::AllowRequest {
            host: self.id.clone().into(),
            from: blocks(from),
        };
        self.answered(self.client.services.host.clone().allow(request))
            .await
    }

    /// Starts each connection to the machine with the PROXY protocol's header from now on, or stops doing so.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id.
    pub async fn proxy_protocol(&self, on: bool) -> Result<Host, Error> {
        let request = api::ProxyProtocolRequest {
            host: self.id.clone().into(),
            on,
        };
        self.answered(self.client.services.host.clone().proxy_protocol(request))
            .await
    }

    /// Answers once the host takes connections, or its certificate has failed, however long that takes.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id.
    pub async fn ready(&self) -> Result<Host, Error> {
        let request = api::ReadyRequest {
            host: self.id.clone().into(),
        };
        self.answered(self.client.services.host.clone().ready(request))
            .await
    }

    /// Removes the host: its name takes in nothing any more.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchHost`](crate::Missing::NoSuchHost) when there is none of this id.
    pub async fn remove(&self) -> Result<HostId, Error> {
        let request = api::RemoveRequest {
            host: self.id.clone().into(),
        };
        let removed = self.client.services.host.clone().remove(request).await?;
        Ok(removed.into_inner().removed.into())
    }
}

/// Makes a host: [`Hosts::create`].
#[derive(Clone, Debug)]
#[must_use = "a host is made only when this is awaited"]
pub struct CreateHost {
    client: Client,
    request: api::CreateRequest,
    described: Describing,
}

impl CreateHost {
    /// What the ingress node does with its connections; `http` unless given.
    pub fn mode(mut self, mode: HostMode) -> Self {
        self.request.mode = Some(mode.wire().into());
        self
    }

    /// Shows this certificate, or one this issuer gets, rather than one from the default issuer.
    pub fn certificate(mut self, certificate: impl Into<CertificateChoice>) -> Self {
        self.request.certificate = Some(certificate.into().wire());
        self
    }

    /// Lets only these address blocks connect; everyone unless given.
    pub fn from<B: Into<String>>(mut self, from: impl IntoIterator<Item = B>) -> Self {
        self.request.from = blocks(from);
        self
    }

    /// Starts each connection to the machine with the PROXY protocol's header, version 2, which carries the caller's
    /// address. A machine that does not expect it cannot read the connection.
    pub fn proxy_protocol(mut self) -> Self {
        self.request.proxy_protocol = Some(true);
        self
    }

    /// Wakes the machine when a connection arrives for the host while the machine is hibernated: that connection, and
    /// those that arrive meanwhile, are held and carried to the machine the moment it runs. A stopped or a paused
    /// machine is left as it is.
    pub fn wakes(mut self) -> Self {
        self.request.wakes = Some(true);
        self
    }

    describing!();
}

sends!(CreateHost => Host, |this| {
    let mut request = this.request;
    request.described = this.described.wire();
    let host = this.client.services.host.clone().create(request).await?;
    Host::from_wire(host.into_inner())
});

/// Changes a host's name, labels or tags: [`HostHandle::update`].
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdateHost {
    client: Client,
    id: HostId,
    described: Describing,
}

impl UpdateHost {
    describing!();
}

sends!(UpdateHost => Host, |this| {
    let request = api::UpdateRequest {
        host: this.id.into(),
        described: this.described.wire(),
    };
    let host = this.client.services.host.clone().update(request).await?;
    Host::from_wire(host.into_inner())
});

/// Lists hosts: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListHosts {
    client: Client,
    request: api::ListRequest,
    matching: Matching,
}

impl ListHosts {
    /// Only those that send to this machine.
    pub fn machine(mut self, machine: impl Into<MachineId>) -> Self {
        self.request.machine = Some(machine.into().into());
        self
    }

    /// Only those that show this certificate.
    pub fn certificate(mut self, certificate: impl Into<CertificateId>) -> Self {
        self.request.certificate = Some(certificate.into().into());
        self
    }

    matching!();
}

sends!(ListHosts => Vec<Host>, |this| {
    let mut request = this.request;
    request.matching = this.matching.wire();
    let list = this.client.services.host.clone().list(request).await?;
    list.into_inner()
        .hosts
        .into_iter()
        .map(Host::from_wire)
        .collect()
});
