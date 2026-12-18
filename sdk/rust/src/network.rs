//! Networks: machines whose nets are on one network reach each other, and nothing on another network reaches them.

use std::collections::BTreeMap;
use std::time::SystemTime;

use virtax_client::api::network as api;
use virtax_machine::proto as model;

use crate::Error;
use crate::client::Client;
use crate::ids::NetworkId;
use crate::wire::{self, Describing, Matching, describing, matching, sends};

/// A network, as the cluster has it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Network {
    /// Its id.
    pub id: NetworkId,
    /// Its name; empty when it was given none.
    pub name: String,
    /// The addresses its nets are given, as an IPv4 block, when it was made with a range of its own; otherwise each
    /// net is given one of the cluster's addresses.
    pub range: Option<String>,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was made.
    pub made: Option<SystemTime>,
    /// What it is connected to outside the cluster, with what the cluster's hosts last said of it; `None` on a
    /// network of the cluster's own, which is every network made without it.
    pub r#extern: Option<ExternSeen>,
}

impl Network {
    pub(crate) fn from_wire(network: model::Network) -> Self {
        Self {
            id: network.id.into(),
            name: network.name,
            range: network.range,
            labels: wire::labels(network.labels),
            tags: network.tags,
            made: wire::time(network.made.as_ref()),
            r#extern: network.extern_.map(ExternSeen::from_wire),
        }
    }
}

/// What a network is connected to outside the cluster, as a caller says it when it makes the network: one kind, and
/// that kind's own object. A network is connected when it is made, or never.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Extern {
    /// A routed network of an EVPN fabric.
    Evpn(Evpn),
}

impl Extern {
    fn wire(self) -> model::Extern {
        match self {
            Self::Evpn(evpn) => model::Extern {
                kind: Some(model::extern_::Kind::Evpn(model::Evpn {
                    vni: evpn.vni,
                    import: evpn.import,
                    export: evpn.export,
                })),
            },
        }
    }
}

/// A routed network of an EVPN fabric, as a caller names it. Whoever runs the fabric gives all three; nothing checks
/// them against the fabric, and what the network has learned ([`EvpnSeen`]) is where a wrong one shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evpn {
    /// The number the fabric knows the routed network by, such as 10042: from 1 to 16777215.
    pub vni: u32,
    /// The route targets it takes routes in by, such as `65000:10042`; one at least.
    pub import: Vec<String>,
    /// The route targets its own routes carry; one at least.
    pub export: Vec<String>,
}

/// What a network is connected to, as it is read back: the kind, and that kind's own object with what the cluster
/// has seen of it, which a caller cannot send.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExternSeen {
    /// A routed network of an EVPN fabric.
    Evpn(EvpnSeen),
    /// A kind this build does not know, of a cluster newer than it: connected, to something it cannot read. No build
    /// sends it, and a caller cannot give it.
    Unknown,
}

impl ExternSeen {
    fn from_wire(seen: model::ExternSeen) -> Self {
        let Some(kind) = seen.kind else {
            return Self::Unknown;
        };
        match kind {
            model::extern_seen::Kind::Evpn(evpn) => {
                let routes = evpn.routes.unwrap_or_default();
                let sessions = evpn.sessions.unwrap_or_default();
                Self::Evpn(EvpnSeen {
                    vni: evpn.vni,
                    import: evpn.import,
                    export: evpn.export,
                    routes: Routes {
                        learned: routes.learned,
                        announced: routes.announced,
                    },
                    sessions: Sessions {
                        up: sessions.up,
                        of: sessions.of,
                    },
                    said: wire::time(evpn.said.as_ref()),
                })
            }
        }
    }
}

/// A connected network's routed network of an EVPN fabric as it is read back: what the caller said of it, and what
/// the cluster's hosts last said of it. The second is what the control node that answers last heard.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EvpnSeen {
    /// The number the fabric knows the routed network by.
    pub vni: u32,
    /// The route targets it takes routes in by.
    pub import: Vec<String>,
    /// The route targets its own routes carry.
    pub export: Vec<String>,
    /// The routes learned and announced.
    pub routes: Routes,
    /// The sessions with the fabric over every host that has an endpoint.
    pub sessions: Sessions,
    /// When a host last said any of this; `None` until one has.
    pub said: Option<SystemTime>,
}

/// A connected network's routes: [`EvpnSeen::routes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Routes {
    /// How many routes of the fabric the cluster takes in for the network, on the host that holds the most.
    pub learned: u64,
    /// How many routes the cluster's hosts announce for the network, added up.
    pub announced: u64,
}

/// The sessions with a fabric: [`EvpnSeen::sessions`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Sessions {
    /// How many are up.
    pub up: u32,
    /// How many the hosts' configurations name.
    pub of: u32,
}

/// What of a connected network's link to the outside can be said anew after it is made: its kind, and of that kind
/// what may change. Its number in the fabric and its kind are for good.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExternChange {
    /// The route targets of a network connected to an EVPN fabric.
    Evpn(EvpnChange),
}

impl ExternChange {
    fn wire(self) -> model::ExternChange {
        match self {
            Self::Evpn(evpn) => model::ExternChange {
                kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                    import: evpn.import.map(|targets| model::Targets { targets }),
                    export: evpn.export.map(|targets| model::Targets { targets }),
                })),
            },
        }
    }
}

/// The route targets a network connected to an EVPN fabric imports or exports from now on: each list given is whole,
/// in place of the one it had, and one not given stays as it is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EvpnChange {
    /// The route targets it takes routes in by from now on.
    pub import: Option<Vec<String>>,
    /// The route targets its own routes carry from now on.
    pub export: Option<Vec<String>>,
}

impl Client {
    /// Making and finding networks.
    #[must_use]
    pub fn networks(&self) -> Networks {
        Networks {
            client: self.clone(),
        }
    }

    /// One network, by its id.
    #[must_use]
    pub fn network(&self, id: impl Into<NetworkId>) -> NetworkHandle {
        NetworkHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// Making and finding networks: [`Client::networks`].
#[derive(Clone, Debug)]
pub struct Networks {
    client: Client,
}

impl Networks {
    /// A new network.
    pub fn create(&self) -> CreateNetwork {
        CreateNetwork {
            client: self.client.clone(),
            range: None,
            r#extern: None,
            described: Describing::default(),
        }
    }

    /// One network.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNetwork`](crate::Missing::NoSuchNetwork) when there is none of this id.
    pub async fn get(&self, id: impl Into<NetworkId>) -> Result<Network, Error> {
        let request = api::GetRequest {
            network: id.into().into(),
        };
        let network = self.client.services.network.clone().get(request).await?;
        Ok(Network::from_wire(network.into_inner()))
    }

    /// Every network, or fewer when the list is narrowed.
    pub fn list(&self) -> ListNetworks {
        ListNetworks {
            client: self.client.clone(),
            matching: Matching::default(),
        }
    }
}

/// One network: [`Client::network`].
#[derive(Clone, Debug)]
pub struct NetworkHandle {
    client: Client,
    id: NetworkId,
}

impl NetworkHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &NetworkId {
        &self.id
    }

    /// The network as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchNetwork`](crate::Missing::NoSuchNetwork) when there is none of this id.
    pub async fn get(&self) -> Result<Network, Error> {
        self.client.networks().get(&self.id).await
    }

    /// Changes its name, labels or tags, or the route targets a connected network imports or exports.
    pub fn update(&self) -> UpdateNetwork {
        UpdateNetwork {
            client: self.client.clone(),
            id: self.id.clone(),
            r#extern: None,
            described: Describing::default(),
        }
    }

    /// Removes a network no machine has a net on.
    ///
    /// # Errors
    ///
    /// [`Conflict::NetworkInUse`](crate::Conflict::NetworkInUse) while machines have nets on it.
    pub async fn remove(&self) -> Result<NetworkId, Error> {
        let request = api::RemoveRequest {
            network: self.id.clone().into(),
        };
        let removed = self.client.services.network.clone().remove(request).await?;
        Ok(removed.into_inner().removed.into())
    }
}

/// Makes a network: [`Networks::create`].
#[derive(Clone, Debug)]
#[must_use = "a network is made only when this is awaited"]
pub struct CreateNetwork {
    client: Client,
    range: Option<String>,
    r#extern: Option<Extern>,
    described: Describing,
}

impl CreateNetwork {
    /// Gives its nets addresses from this IPv4 block, such as `10.70.4.0/24`. For a network of the cluster's own it
    /// lies within the addresses the cluster gives machines and may share none with another network's range; a
    /// connected network must be given one, and it may share none with the addresses the cluster gives its own
    /// machines.
    pub fn range(mut self, block: impl Into<String>) -> Self {
        self.range = Some(block.into());
        self
    }

    /// Connects it to something outside the cluster, for as long as it is there: it is connected when it is made, or
    /// never.
    ///
    /// # Errors
    ///
    /// When awaited: [`Invalid::NoRangeGiven`](crate::Invalid::NoRangeGiven),
    /// [`Invalid::InOwnAddresses`](crate::Invalid::InOwnAddresses), [`Invalid::NotAVni`](crate::Invalid::NotAVni),
    /// [`Invalid::NotATarget`](crate::Invalid::NotATarget), [`Invalid::NoTargets`](crate::Invalid::NoTargets),
    /// [`Forbidden::ReservedInTheFabric`](crate::Forbidden::ReservedInTheFabric), and
    /// [`Unavailable::RulesNotAgreed`](crate::Unavailable::RulesNotAgreed) while the cluster's rules are below 7.
    pub fn r#extern(mut self, to: Extern) -> Self {
        self.r#extern = Some(to);
        self
    }

    describing!();
}

sends!(CreateNetwork => Network, |this| {
    let request = api::CreateRequest {
        described: this.described.wire(),
        range: this.range,
        extern_: this.r#extern.map(Extern::wire),
    };
    let network = this.client.services.network.clone().create(request).await?;
    Ok(Network::from_wire(network.into_inner()))
});

/// Changes a network's name, labels or tags: [`NetworkHandle::update`]. What is given replaces what it had, whole.
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdateNetwork {
    client: Client,
    id: NetworkId,
    r#extern: Option<ExternChange>,
    described: Describing,
}

impl UpdateNetwork {
    /// The route targets a connected network imports or exports from now on.
    ///
    /// # Errors
    ///
    /// When awaited: [`Conflict::NotConnected`](crate::Conflict::NotConnected) for a network of the cluster's own,
    /// [`Invalid::NotATarget`](crate::Invalid::NotATarget), [`Invalid::NoTargets`](crate::Invalid::NoTargets),
    /// [`Forbidden::ReservedInTheFabric`](crate::Forbidden::ReservedInTheFabric), and
    /// [`Unavailable::RulesNotAgreed`](crate::Unavailable::RulesNotAgreed) while the cluster's rules are below 7.
    pub fn r#extern(mut self, change: ExternChange) -> Self {
        self.r#extern = Some(change);
        self
    }

    describing!();
}

sends!(UpdateNetwork => Network, |this| {
    let request = api::UpdateRequest {
        network: this.id.into(),
        described: this.described.wire(),
        extern_: this.r#extern.map(ExternChange::wire),
    };
    let network = this.client.services.network.clone().update(request).await?;
    Ok(Network::from_wire(network.into_inner()))
});

/// Lists networks: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListNetworks {
    client: Client,
    matching: Matching,
}

impl ListNetworks {
    matching!();
}

sends!(ListNetworks => Vec<Network>, |this| {
    let request = api::ListRequest {
        matching: this.matching.wire(),
    };
    let list = this.client.services.network.clone().list(request).await?;
    Ok(list.into_inner().networks.into_iter().map(Network::from_wire).collect())
});
