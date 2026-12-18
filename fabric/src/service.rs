use std::collections::BTreeSet;
use std::net::Ipv4Addr;

use tokio::sync::{mpsc, oneshot};
use tonic::{Code, Request as Call, Response, Status};

use crate::config::{AsNumber, EndpointAddress};
use crate::speaker::{Connected, NetworkId, Refused, Request};
use crate::wire::{RouteTarget, Targets, Vni};

pub mod proto {
    tonic::include_proto!("virtax.fabric");
}

use proto::speaker_server::Speaker;

fn not_given(field: &str) -> Status {
    virtax_program::failure(
        Code::InvalidArgument,
        format!("the request leaves out {field}"),
        "virtax.NotGiven",
        &virtax_machine::refused::NotGiven {
            field: field.to_owned(),
        },
    )
}

fn invalid(field: &str, why: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("{field} is not what it stands for: {why}"))
}

fn refused(refused: Refused) -> Status {
    match refused {
        Refused::NotTold(network) => not_told(network),
        // Unavailable, so that a caller that does not know the word asks again, as
        // for a speaker away; its own word on the wire says what happened.
        Refused::NotRecorded(why) => virtax_program::failure(
            Code::Unavailable,
            "what the speaker announces could not be recorded, so nothing of it changed: ask again",
            "virtax.fabric.NotRecorded",
            &proto::NotRecorded { why },
        ),
        Refused::OutsideRange {
            network,
            address,
            range,
        } => virtax_program::failure(
            Code::InvalidArgument,
            format!("the address {address} is outside the range {range} of the network {network}"),
            "virtax.fabric.OutsideRange",
            &proto::OutsideRange {
                network: network.to_string(),
                address: address.to_string(),
                range: range.to_string(),
            },
        ),
    }
}

fn not_told(network: NetworkId) -> Status {
    virtax_program::failure(
        Code::NotFound,
        "the speaker was not told of this network",
        "virtax.fabric.NotTold",
        &proto::NotTold {
            network: network.to_string(),
        },
    )
}

fn network(text: String) -> Result<NetworkId, Status> {
    if text.is_empty() {
        return Err(not_given("network"));
    }
    Ok(NetworkId::new(text))
}

fn address(field: &str, text: &str) -> Result<Ipv4Addr, Status> {
    if text.is_empty() {
        return Err(not_given(field));
    }
    text.parse().map_err(|error| invalid(field, error))
}

fn targets(field: &str, texts: Vec<String>) -> Result<BTreeSet<RouteTarget>, Status> {
    if texts.is_empty() {
        return Err(not_given(field));
    }
    texts
        .iter()
        .map(|text| text.parse().map_err(|error| invalid(field, error)))
        .collect()
}

fn connected(
    network_text: String,
    evpn: Option<proto::Evpn>,
    range: String,
    nets: Vec<String>,
) -> Result<Connected, Status> {
    let network = network(network_text)?;
    let evpn = evpn.ok_or_else(|| not_given("evpn"))?;
    if evpn.vni == 0 {
        return Err(not_given("evpn.vni"));
    }
    let vni = Vni::new(evpn.vni).map_err(|error| invalid("evpn.vni", error))?;
    if range.is_empty() {
        return Err(not_given("range"));
    }
    let range: ipnet::Ipv4Net = range.parse().map_err(|error| invalid("range", error))?;
    let nets: std::collections::BTreeSet<std::net::Ipv4Addr> = nets
        .iter()
        .map(|net| address("nets", net))
        .collect::<Result<_, _>>()?;
    // One rule for every request that names a network's nets (Know, Connect; Hold
    // in the speaker, which alone knows the range then): a net is in its range.
    if let Some(address) = nets.iter().find(|net| !range.contains(*net)) {
        return Err(refused(Refused::OutsideRange {
            network,
            address: *address,
            range,
        }));
    }
    Ok(Connected {
        network,
        vni,
        import: targets("evpn.import", evpn.import)?,
        export: Targets::new(targets("evpn.export", evpn.export)?)
            .map_err(|error| invalid("evpn.export", error))?,
        range,
        nets,
    })
}

pub struct Service {
    requests: mpsc::UnboundedSender<Request>,
    as_number: AsNumber,
    endpoint: EndpointAddress,
}

impl Service {
    #[must_use]
    pub const fn new(
        requests: mpsc::UnboundedSender<Request>,
        as_number: AsNumber,
        endpoint: EndpointAddress,
    ) -> Self {
        Self {
            requests,
            as_number,
            endpoint,
        }
    }

    async fn ask<T>(
        &self,
        request: impl FnOnce(oneshot::Sender<T>) -> Request,
    ) -> Result<T, Status> {
        let (answer, answered) = oneshot::channel();
        self.requests
            .send(request(answer))
            .map_err(|_| Status::unavailable("the speaker is ending"))?;
        answered
            .await
            .map_err(|_| Status::unavailable("the speaker is ending"))
    }
}

#[tonic::async_trait]
impl Speaker for Service {
    async fn know(
        &self,
        call: Call<proto::KnowRequest>,
    ) -> Result<Response<proto::KnowAnswer>, Status> {
        let told: Vec<Connected> = call
            .into_inner()
            .connected
            .into_iter()
            .map(|one| connected(one.network, one.evpn, one.range, one.nets))
            .collect::<Result<_, _>>()?;
        let count = self
            .ask(|answer| Request::Know(told, answer))
            .await?
            .map_err(refused)?;
        Ok(Response::new(proto::KnowAnswer {
            connected: u32::try_from(count).unwrap_or(u32::MAX),
        }))
    }

    async fn connect(
        &self,
        call: Call<proto::ConnectRequest>,
    ) -> Result<Response<proto::ConnectAnswer>, Status> {
        let call = call.into_inner();
        let one = connected(call.network, call.evpn, call.range, call.nets)?;
        let network = self
            .ask(|answer| Request::Connect(one, answer))
            .await?
            .map_err(refused)?;
        Ok(Response::new(proto::ConnectAnswer {
            connected: network.to_string(),
        }))
    }

    async fn disconnect(
        &self,
        call: Call<proto::DisconnectRequest>,
    ) -> Result<Response<proto::DisconnectAnswer>, Status> {
        let network = network(call.into_inner().network)?;
        let done = self
            .ask(|answer| Request::Disconnect(network, answer))
            .await?
            .map_err(refused)?;
        Ok(Response::new(proto::DisconnectAnswer {
            disconnected: done.to_string(),
        }))
    }

    async fn hold(
        &self,
        call: Call<proto::HoldRequest>,
    ) -> Result<Response<proto::HoldAnswer>, Status> {
        let call = call.into_inner();
        let (network, address) = (network(call.network)?, address("address", &call.address)?);
        let held = self
            .ask(|answer| Request::Hold(network, address, answer))
            .await?
            .map_err(refused)?;
        Ok(Response::new(proto::HoldAnswer {
            announced: held.to_string(),
        }))
    }

    async fn release(
        &self,
        call: Call<proto::ReleaseRequest>,
    ) -> Result<Response<proto::ReleaseAnswer>, Status> {
        let call = call.into_inner();
        let (network, address) = (network(call.network)?, address("address", &call.address)?);
        let released = self
            .ask(|answer| Request::Release(network, address, answer))
            .await?
            .map_err(refused)?;
        Ok(Response::new(proto::ReleaseAnswer {
            withdrawn: released.to_string(),
        }))
    }

    async fn seen(
        &self,
        _call: Call<proto::SeenRequest>,
    ) -> Result<Response<proto::SpeakerSeen>, Status> {
        let seen = self.ask(Request::Seen).await?;
        let passed_over = seen
            .links
            .iter()
            .map(|state| proto::PassedOver {
                link: state.link.to_string(),
                blocks: u32::try_from(state.passed_over).unwrap_or(u32::MAX),
            })
            .collect();
        let held = seen
            .links
            .iter()
            .filter_map(|state| {
                Some(proto::Held {
                    link: state.link.to_string(),
                    seconds: state.held?.as_secs(),
                })
            })
            .collect();
        Ok(Response::new(proto::SpeakerSeen {
            held,
            passed_over,
            endpoint: Some(proto::EndpointSeen {
                r#as: self.as_number.get(),
                endpoint: self.endpoint.to_string(),
                links: seen
                    .links
                    .into_iter()
                    .map(|state| proto::LinkSeen {
                        link: state.link.to_string(),
                        up: state.up,
                    })
                    .collect(),
            }),
            connected: seen
                .connected
                .into_iter()
                .map(|(network, learned, announced)| proto::ConnectedSeen {
                    network: network.to_string(),
                    learned: u32::try_from(learned).unwrap_or(u32::MAX),
                    announced: u32::try_from(announced).unwrap_or(u32::MAX),
                })
                .collect(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn evpn() -> Option<proto::Evpn> {
        Some(proto::Evpn {
            vni: 1001,
            import: vec!["65100:1001".to_owned()],
            export: vec!["65100:1001".to_owned()],
        })
    }

    #[test]
    fn a_net_outside_its_networks_range_is_refused_whatever_the_request() {
        let inside = connected(
            "net-a".to_owned(),
            evpn(),
            "10.50.8.0/24".to_owned(),
            vec!["10.50.8.6".to_owned()],
        );
        assert!(inside.is_ok(), "{inside:?}");
        let outside = connected(
            "net-a".to_owned(),
            evpn(),
            "10.50.8.0/24".to_owned(),
            vec!["10.50.8.6".to_owned(), "10.60.8.5".to_owned()],
        )
        .expect_err("refused");
        assert_eq!(outside.code(), Code::InvalidArgument);
        assert!(
            outside.message().contains("10.60.8.5"),
            "{}",
            outside.message()
        );
    }
}
