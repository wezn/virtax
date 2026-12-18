//! SSH gateways: a TCP port of an outside address on which an ingress node speaks SSH for one machine.

use std::collections::BTreeMap;
use std::time::SystemTime;

use virtax_client::api::gateway as api;
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

use crate::Error;
use crate::client::Client;
use crate::ids::{GatewayId, MachineId, NodeName, RangeName, SshKeyId};
use crate::machine::Ports;
use crate::wire::{self, Describing, Matching, describing, matching, sends};

/// The gateway's own key, which a client checks to know it has reached the right one. The cluster makes it with the
/// gateway and keeps it for as long as the gateway exists; its private half is never shown.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct HostKey {
    /// The public key, in OpenSSH's one-line form.
    pub key: String,
    /// Its SHA-256 fingerprint, as SSH clients show it: `SHA256:…`.
    pub fingerprint: String,
}

/// A key that may sign in at a gateway.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SshKey {
    /// Its id.
    pub id: SshKeyId,
    /// The public key, in OpenSSH's one-line form.
    pub key: String,
    /// Its SHA-256 fingerprint, as SSH clients show it: `SHA256:…`.
    pub fingerprint: String,
    /// The users inside the machine this key may sign in as; any user when empty.
    pub users: Vec<String>,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was allowed.
    pub made: Option<SystemTime>,
}

impl SshKey {
    fn from_wire(key: cluster::SshKey) -> Self {
        Self {
            id: key.id.into(),
            key: key.key,
            fingerprint: key.fingerprint,
            users: key.users,
            name: key.name,
            labels: wire::labels(key.labels),
            tags: key.tags,
            made: wire::time(key.made.as_ref()),
        }
    }
}

/// One TCP port of an outside address on which an ingress node speaks SSH for one machine.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Gateway {
    /// Its id.
    pub id: GatewayId,
    /// The range its address is in.
    pub range: RangeName,
    /// Its outside address.
    pub address: String,
    /// Its port.
    pub port: u16,
    /// The ingress node that holds the address, and so answers for the gateway.
    pub held: NodeName,
    /// The oci machine a client lands in; with none, every sign-in is refused.
    pub to: Option<MachineId>,
    /// Who may connect, by address block; everyone when empty.
    pub from: Vec<String>,
    /// The gateway's own key.
    pub host_key: HostKey,
    /// The keys that may sign in; with none, nobody can.
    pub keys: Vec<SshKey>,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was made.
    pub made: Option<SystemTime>,
}

impl Gateway {
    fn from_wire(gateway: cluster::Gateway) -> Result<Self, Error> {
        let host_key = gateway.host_key.unwrap_or_default();
        Ok(Self {
            id: gateway.id.into(),
            range: gateway.range.into(),
            address: gateway.address,
            port: wire::port("port", gateway.port)?,
            held: gateway.held.into(),
            to: gateway.to.map(MachineId::from),
            from: gateway.from,
            host_key: HostKey {
                key: host_key.key,
                fingerprint: host_key.fingerprint,
            },
            keys: gateway.keys.into_iter().map(SshKey::from_wire).collect(),
            name: gateway.name,
            labels: wire::labels(gateway.labels),
            tags: gateway.tags,
            made: wire::time(gateway.made.as_ref()),
        })
    }
}

/// The blocks, or none when there are none: everyone may connect.
fn blocks<B: Into<String>>(blocks: impl IntoIterator<Item = B>) -> Option<model::AddressBlocks> {
    let blocks: Vec<String> = blocks.into_iter().map(Into::into).collect();
    (!blocks.is_empty()).then_some(model::AddressBlocks { blocks })
}

impl Client {
    /// Making and finding SSH gateways.
    #[must_use]
    pub fn gateways(&self) -> Gateways {
        Gateways {
            client: self.clone(),
        }
    }

    /// One SSH gateway, by its id.
    #[must_use]
    pub fn gateway(&self, id: impl Into<GatewayId>) -> GatewayHandle {
        GatewayHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// Making and finding SSH gateways: [`Client::gateways`].
#[derive(Clone, Debug)]
pub struct Gateways {
    client: Client,
}

impl Gateways {
    /// Makes an SSH gateway on a port of an address of a range for ports, with a host key of its own. The address and
    /// the port are picked unless given, and every sign-in is refused until [`CreateGateway::to`] or
    /// [`GatewayHandle::point`] says which machine a client lands in.
    pub fn create(&self, range: impl Into<RangeName>) -> CreateGateway {
        CreateGateway {
            client: self.client.clone(),
            request: api::CreateRequest {
                range: range.into().into(),
                ..Default::default()
            },
            described: Describing::default(),
        }
    }

    /// One gateway.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchGateway`](crate::Missing::NoSuchGateway) when there is none of this id.
    pub async fn get(&self, id: impl Into<GatewayId>) -> Result<Gateway, Error> {
        let request = api::GetRequest {
            gateway: id.into().into(),
        };
        let gateway = self.client.services.gateway.clone().get(request).await?;
        Gateway::from_wire(gateway.into_inner())
    }

    /// Every gateway, or fewer when the list is narrowed.
    pub fn list(&self) -> ListGateways {
        ListGateways {
            client: self.client.clone(),
            request: api::ListRequest::default(),
            matching: Matching::default(),
        }
    }
}

/// One SSH gateway: [`Client::gateway`].
#[derive(Clone, Debug)]
pub struct GatewayHandle {
    client: Client,
    id: GatewayId,
}

impl GatewayHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &GatewayId {
        &self.id
    }

    /// The gateway as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchGateway`](crate::Missing::NoSuchGateway) when there is none of this id.
    pub async fn get(&self) -> Result<Gateway, Error> {
        self.client.gateways().get(&self.id).await
    }

    /// Changes its name, labels or tags.
    pub fn update(&self) -> UpdateGateway {
        UpdateGateway {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Lands clients in this oci machine from now on, or nowhere when `to` is `None`; the sessions in the machine it
    /// pointed at are ended. The host key stays, so a client that knew the gateway still trusts it.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine) when there is no such machine,
    /// [`Conflict::NoInit`](crate::Conflict::NoInit) when it is an efi machine, and
    /// [`Conflict::NetConnected`](crate::Conflict::NetConnected) when its first net is on a connected network: a gateway is never pointed at such
    /// a machine.
    pub async fn point(&self, to: Option<MachineId>) -> Result<Gateway, Error> {
        let request = api::PointRequest {
            gateway: self.id.clone().into(),
            to: to.map(Into::into),
        };
        let gateway = self.client.services.gateway.clone().point(request).await?;
        Gateway::from_wire(gateway.into_inner())
    }

    /// Answers only clients from these address blocks from now on; everyone when there are none. A session from a
    /// client it no longer allows is ended.
    ///
    /// # Errors
    ///
    /// [`Invalid::OverLimit`](crate::Invalid::OverLimit) for more than 16 blocks.
    pub async fn allow<B: Into<String>>(
        &self,
        from: impl IntoIterator<Item = B>,
    ) -> Result<Gateway, Error> {
        let request = api::AllowRequest {
            gateway: self.id.clone().into(),
            from: blocks(from),
        };
        let gateway = self.client.services.gateway.clone().allow(request).await?;
        Gateway::from_wire(gateway.into_inner())
    }

    /// Lets one more key sign in at the gateway: a public key in OpenSSH's one-line form, such as `ssh-ed25519 AAAA…`,
    /// with or without a comment.
    ///
    /// Awaited, it fails with [`Conflict::KeyTwice`](crate::Conflict::KeyTwice) when the gateway has the key already,
    /// and [`Invalid::NotAKey`](crate::Invalid::NotAKey) when it is not a public key in that form.
    pub fn authorize(&self, key: impl Into<String>) -> Authorize {
        Authorize {
            client: self.client.clone(),
            request: api::AuthorizeRequest {
                gateway: self.id.clone().into(),
                key: key.into(),
                ..Default::default()
            },
            described: Describing::default(),
        }
    }

    /// Lets the key sign in no longer; the sessions it opened are ended.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchSshKey`](crate::Missing::NoSuchSshKey) when the gateway has no such key, and
    /// [`Missing::NoSuchGateway`](crate::Missing::NoSuchGateway) when there is no gateway of this id.
    pub async fn revoke(&self, key: impl Into<SshKeyId>) -> Result<SshKeyId, Error> {
        let request = api::RevokeRequest {
            gateway: self.id.clone().into(),
            key: key.into().into(),
        };
        let revoked = self.client.services.gateway.clone().revoke(request).await?;
        Ok(revoked.into_inner().revoked.into())
    }

    /// Removes the gateway, with its host key and its keys; its port goes back to its range, and its sessions are
    /// ended.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchGateway`](crate::Missing::NoSuchGateway) when there is none of this id.
    pub async fn remove(&self) -> Result<GatewayId, Error> {
        let request = api::RemoveRequest {
            gateway: self.id.clone().into(),
        };
        let removed = self.client.services.gateway.clone().remove(request).await?;
        Ok(removed.into_inner().removed.into())
    }
}

/// Makes an SSH gateway: [`Gateways::create`].
#[derive(Clone, Debug)]
#[must_use = "no gateway is made until this is awaited"]
pub struct CreateGateway {
    client: Client,
    request: api::CreateRequest,
    described: Describing,
}

impl CreateGateway {
    /// Lands clients in this oci machine. A gateway is never pointed at a machine whose first net is on a connected
    /// network: the gateway is then refused with [`Conflict::NetConnected`](crate::Conflict::NetConnected).
    pub fn to(mut self, machine: impl Into<MachineId>) -> Self {
        self.request.to = Some(machine.into().into());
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

    /// Answers only clients from these address blocks; everyone unless given.
    pub fn from<B: Into<String>>(mut self, from: impl IntoIterator<Item = B>) -> Self {
        self.request.from = blocks(from);
        self
    }

    /// Lets this key sign in, as these users inside the machine (any user when there are none), under this name
    /// when one is given. Each call adds one key.
    pub fn key<U: Into<String>>(
        mut self,
        key: impl Into<String>,
        users: impl IntoIterator<Item = U>,
        name: Option<String>,
    ) -> Self {
        self.request.keys.push(api::GatewayKey {
            key: key.into(),
            users: users.into_iter().map(Into::into).collect(),
            name,
        });
        self
    }

    describing!();
}

sends!(CreateGateway => Gateway, |this| {
    let mut request = this.request;
    request.described = this.described.wire();
    let gateway = this.client.services.gateway.clone().create(request).await?;
    Gateway::from_wire(gateway.into_inner())
});

/// Changes a gateway's name, labels or tags: [`GatewayHandle::update`].
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdateGateway {
    client: Client,
    id: GatewayId,
    described: Describing,
}

impl UpdateGateway {
    describing!();
}

sends!(UpdateGateway => Gateway, |this| {
    let request = api::UpdateRequest {
        gateway: this.id.into(),
        described: this.described.wire(),
    };
    let gateway = this.client.services.gateway.clone().update(request).await?;
    Gateway::from_wire(gateway.into_inner())
});

/// Lets one more key sign in at a gateway: [`GatewayHandle::authorize`].
#[derive(Clone, Debug)]
#[must_use = "no key is allowed until this is awaited"]
pub struct Authorize {
    client: Client,
    request: api::AuthorizeRequest,
    described: Describing,
}

impl Authorize {
    /// Only as these users inside the machine; any user unless given.
    pub fn users<U: Into<String>>(mut self, users: impl IntoIterator<Item = U>) -> Self {
        self.request.users = users.into_iter().map(Into::into).collect();
        self
    }

    describing!();
}

sends!(Authorize => SshKey, |this| {
    let mut request = this.request;
    request.described = this.described.wire();
    let key = this.client.services.gateway.clone().authorize(request).await?;
    Ok(SshKey::from_wire(key.into_inner()))
});

/// Lists gateways: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListGateways {
    client: Client,
    request: api::ListRequest,
    matching: Matching,
}

impl ListGateways {
    /// Only those of this range.
    pub fn range(mut self, range: impl Into<RangeName>) -> Self {
        self.request.range = Some(range.into().into());
        self
    }

    /// Only those that point at this machine.
    pub fn machine(mut self, machine: impl Into<MachineId>) -> Self {
        self.request.machine = Some(machine.into().into());
        self
    }

    matching!();
}

sends!(ListGateways => Vec<Gateway>, |this| {
    let mut request = this.request;
    request.matching = this.matching.wire();
    let list = this.client.services.gateway.clone().list(request).await?;
    list.into_inner()
        .gateways
        .into_iter()
        .map(Gateway::from_wire)
        .collect()
});
