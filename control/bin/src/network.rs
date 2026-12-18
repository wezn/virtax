use tonic::{Request, Response, Status};
use virtax_cluster::proto::{CreateNetwork, RemoveNetwork, Removed, UpdateNetwork, change::Change};
use virtax_control_api::network::network_server::Network as Service;
use virtax_control_api::network::{
    CreateRequest, GetRequest, ListAnswer, ListRequest, RemoveAnswer, RemoveRequest, UpdateRequest,
};
use virtax_machine::proto::{Network, NoSuchNetwork, NotInAddresses};

use crate::api::{Agrees, Api, Kind, new_id, now};
use crate::failure;
use crate::things::matches;
use virtax_cluster::configuration::Reserved;

pub fn no_such_network(network: &str) -> Status {
    failure::failure(
        tonic::Code::NotFound,
        "no such network",
        "virtax.machine.NoSuchNetwork",
        &NoSuchNetwork {
            network: network.to_owned(),
        },
    )
}

/// An IPv4 block as its first address and its size.
fn block_of(block: &str) -> Option<(u32, u32)> {
    let (address, prefix) = block.split_once('/')?;
    let address: std::net::Ipv4Addr = address.parse().ok()?;
    let prefix: u32 = prefix.parse().ok()?;
    let size = match prefix {
        32 => 1,
        1..32 => 1u32 << (32 - prefix),
        _ => return None,
    };
    Some((u32::from(address) & !(size - 1), size))
}

/// Whether `range` lies within the addresses the cluster gives machines: the
/// block `addresses` without its first two, the gateway's among them, and its
/// last. A range that cannot be read is left for the cluster to refuse.
pub fn within_addresses(range: &str, addresses: &str) -> bool {
    let (Some((first, size)), Some((block, length))) = (block_of(range), block_of(addresses))
    else {
        return true;
    };
    let lowest = u64::from(block) + 2;
    let highest = u64::from(block) + u64::from(length).saturating_sub(2);
    lowest <= u64::from(first) && u64::from(first) + u64::from(size) - 1 <= highest
}

#[tonic::async_trait]
impl Service for Api {
    async fn create(&self, request: Request<CreateRequest>) -> Result<Response<Network>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        if request.extern_.is_some() {
            return self.create_connected(request).await;
        }
        if let Some(range) = &request.range {
            let addresses = self.cluster.common().addresses.as_str();
            if !within_addresses(range, addresses) {
                return Err(failure::failure(
                    tonic::Code::InvalidArgument,
                    "the range is not within the addresses the cluster gives machines, or holds the gateway's address",
                    "virtax.machine.NotInAddresses",
                    &NotInAddresses {
                        range: range.clone(),
                        addresses: addresses.to_owned(),
                    },
                ));
            }
        }
        self.propose(Change::CreateNetwork(CreateNetwork {
            extern_: None,
            own: None,
            id: new_id(Kind::Network)?,
            made: Some(now()),
            described: request.described,
            range: request.range,
        }))
        .await
        .map(Response::new)
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Network>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        got(&self.state(), &request.network, self.cluster.fabric_seen())
            .await
            .map(Response::new)
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        let request = request.into_inner();
        Ok(Response::new(ListAnswer {
            networks: listed(&self.state(), &request, self.cluster.fabric_seen()).await,
        }))
    }

    async fn update(&self, request: Request<UpdateRequest>) -> Result<Response<Network>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        updated(
            self,
            &self.control_names(),
            &self.cluster.common().reserved,
            request,
        )
        .await
        .map(Response::new)
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose::<Removed>(Change::RemoveNetwork(RemoveNetwork {
            network: request.network,
        }))
        .await
        .map(|removed| {
            Response::new(RemoveAnswer {
                removed: removed.removed,
            })
        })
    }
}

impl Api {
    async fn create_connected(&self, request: CreateRequest) -> Result<Response<Network>, Status> {
        let common = self.cluster.common();
        let own = common.addresses.as_str().to_owned();
        connected(self, &self.control_names(), &own, &common.reserved, request)
            .await
            .map(Response::new)
    }
}

/// A network connected to a fabric, as the door makes it: refused while the
/// cluster's rules do not know connected networks, since below them the
/// cluster would make an ordinary network of it; what the caller says of
/// the fabric judged for its form by apply's own function, before anything
/// is proposed; and the change carrying `own`, the addresses the cluster
/// gives its own machines, which its range shares none of.
pub(crate) async fn connected(
    agrees: &impl Agrees,
    controls: &[String],
    own: &str,
    reserved: &Reserved,
    request: CreateRequest,
) -> Result<Network, Status> {
    let state = agrees.state();
    if !virtax_cluster::rules::seventh(&state) {
        return Err(crate::api::rules_not_agreed(
            &state,
            controls,
            virtax_cluster::rules::SEVENTH,
        ));
    }
    drop(state);
    if let Some(evpn) = virtax_cluster::apply::fabric::connecting(request.extern_.as_ref())
        .map_err(failure::of_refusal)?
    {
        not_reserved(
            reserved,
            Some(evpn.vni),
            evpn.import.iter().chain(&evpn.export),
        )?;
    }
    agrees
        .propose(Change::CreateNetwork(CreateNetwork {
            extern_: request.extern_,
            own: Some(own.to_owned()),
            id: new_id(Kind::Network)?,
            made: Some(now()),
            described: request.described,
            range: request.range,
        }))
        .await
}

/// A network's update, as the door proposes it: a change of its targets is
/// refused while the cluster's rules do not know connected networks, and is
/// judged for its form by apply's own function before anything is proposed.
pub(crate) async fn updated(
    agrees: &impl Agrees,
    controls: &[String],
    reserved: &Reserved,
    request: UpdateRequest,
) -> Result<Network, Status> {
    if let Some(change) = &request.extern_ {
        let state = agrees.state();
        if !virtax_cluster::rules::seventh(&state) {
            return Err(crate::api::rules_not_agreed(
                &state,
                controls,
                virtax_cluster::rules::SEVENTH,
            ));
        }
        drop(state);
        virtax_cluster::apply::fabric::change_form(change).map_err(failure::of_refusal)?;
        if let Some(virtax_machine::proto::extern_change::Kind::Evpn(evpn)) = change.kind.as_ref() {
            let lists = evpn.import.iter().chain(&evpn.export);
            not_reserved(reserved, None, lists.flat_map(|list| &list.targets))?;
        }
    }
    agrees
        .propose(Change::UpdateNetwork(UpdateNetwork {
            extern_: request.extern_,
            network: request.network,
            described: request.described,
        }))
        .await
}

/// A network may name no routed network and no route target the cluster's
/// configuration reserves: refused at the door, before anything is
/// proposed, with the number when it is reserved and every reserved target
/// named, importing or exporting, each once by value, as the caller first wrote it, in the order named.
fn not_reserved<'a>(
    reserved: &Reserved,
    vni: Option<u32>,
    targets: impl IntoIterator<Item = &'a String>,
) -> Result<(), Status> {
    let vni = vni.filter(|vni| reserved.vnis().any(|kept| kept.get() == *vni));
    let mut named: Vec<String> = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for target in targets {
        let Ok(value) = target
            .parse::<virtax_cluster::configuration::RouteTarget>()
            .map(virtax_cluster::configuration::RouteTarget::value)
        else {
            continue;
        };
        let held = reserved.targets().any(|kept| kept.value() == value);
        if held && seen.insert(value) {
            named.push(target.clone());
        }
    }
    if vni.is_none() && named.is_empty() {
        return Ok(());
    }
    Err(failure::failure(
        tonic::Code::PermissionDenied,
        "the routed network or one of the route targets is reserved in the cluster's configuration, and no network may name it",
        "virtax.machine.ReservedInTheFabric",
        &virtax_machine::proto::ReservedInTheFabric {
            vni,
            targets: named,
        },
    ))
}

type Figures = std::collections::BTreeMap<String, virtax_cluster::fabric::Figures>;

/// A network as a caller reads it: as the state keeps it, and a connected
/// one with what the cluster's hosts last said of it: the routes from the
/// leader's figures, none until a worker has spoken of it, and the sessions
/// counted from the alive workers' endpoints in the state.
pub fn seen(
    state: &virtax_cluster::state::State,
    row: &virtax_cluster::proto::KeptNetwork,
    figures: &Figures,
) -> Network {
    use virtax_machine::proto::{Routes, Sessions, extern_seen::Kind};
    let mut network = virtax_cluster::state::answered(row);
    let Some(Kind::Evpn(evpn)) = network
        .extern_
        .as_mut()
        .and_then(|extern_| extern_.kind.as_mut())
    else {
        return network;
    };
    let figure = figures.get(&row.id).copied().unwrap_or_default();
    evpn.routes = Some(Routes {
        learned: figure.learned,
        announced: figure.announced,
    });
    let links = state
        .table::<virtax_cluster::state::Members>()
        .in_order()
        .filter(|member| virtax_cluster::fabric::is_alive_worker(member))
        .filter_map(|member| member.endpoint.as_ref())
        .flat_map(|endpoint| endpoint.links.iter());
    let (up, of) = links.fold((0u32, 0u32), |(up, of), link| {
        (up.saturating_add(u32::from(link.up)), of.saturating_add(1))
    });
    evpn.sessions = Some(Sessions { up, of });
    evpn.said = figure.said.map(prost_types::Timestamp::from);
    network
}

#[cfg(test)]
mod range_tests;

#[cfg(test)]
mod seen_tests;

#[cfg(test)]
mod door_tests;

/// The figures `ask` gives when one of `rows` is connected to a fabric; when
/// none is, `ask` is never awaited and the leader never asked.
async fn figures_for<'a>(
    rows: impl IntoIterator<Item = &'a virtax_cluster::proto::KeptNetwork>,
    ask: impl Future<Output = Figures>,
) -> Figures {
    if rows.into_iter().any(|row| row.extern_.is_some()) {
        ask.await
    } else {
        Figures::default()
    }
}

/// The network `network` as a get answers it, with the figures `ask` gives
/// only when it is connected to a fabric.
async fn got(
    state: &virtax_cluster::state::State,
    network: &str,
    ask: impl Future<Output = Figures>,
) -> Result<Network, Status> {
    let row = state
        .table::<virtax_cluster::state::Networks>()
        .get(&String::from(network))
        .ok_or_else(|| no_such_network(network))?;
    let figures = figures_for([row], ask).await;
    Ok(seen(state, row, &figures))
}

/// The networks a list answers, in the order they were made, with the
/// figures `ask` gives only when one of them is connected to a fabric.
async fn listed(
    state: &virtax_cluster::state::State,
    request: &ListRequest,
    ask: impl Future<Output = Figures>,
) -> Vec<Network> {
    let rows: Vec<&virtax_cluster::proto::KeptNetwork> = state
        .taken_order::<virtax_cluster::state::Networks>()
        .filter(|row| {
            matches(
                &virtax_cluster::state::answered(row),
                request.matching.as_ref(),
            )
        })
        .collect();
    let figures = figures_for(rows.iter().copied(), ask).await;
    rows.into_iter()
        .map(|row| seen(state, row, &figures))
        .collect()
}

#[cfg(test)]
mod listed_tests;
