use std::io;
use std::net::{IpAddr, Ipv6Addr};

use netlink_packet_core::{
    NLM_F_DUMP, NLM_F_REQUEST, NetlinkHeader, NetlinkMessage, NetlinkPayload,
};
use netlink_packet_route::address::{AddressAttribute, AddressFlags, AddressMessage, AddressScope};
use netlink_packet_route::link::{LinkAttribute, LinkFlags, LinkMessage};
use netlink_packet_route::neighbour::{
    NeighbourAddress, NeighbourAttribute, NeighbourFlags, NeighbourMessage, NeighbourState,
};
use netlink_packet_route::{AddressFamily, RouteNetlinkMessage};
use netlink_sys::protocols::NETLINK_ROUTE;
use netlink_sys::{Socket, SocketAddr};

const LINKS_GROUP: u32 = 1;

pub struct Netlink {
    socket: Socket,
    sequence: u32,
}

impl Netlink {
    /// # Errors
    ///
    /// When the kernel refuses a routing netlink socket.
    pub fn open() -> io::Result<Self> {
        let mut socket = Socket::new(NETLINK_ROUTE)?;
        socket.bind_auto()?;
        socket.connect(&SocketAddr::new(0, 0))?;
        Ok(Self {
            socket,
            sequence: 0,
        })
    }

    /// # Errors
    ///
    /// When the kernel refuses the request or its answer cannot be read.
    pub fn call(
        &mut self,
        message: RouteNetlinkMessage,
        flags: u16,
    ) -> io::Result<Vec<RouteNetlinkMessage>> {
        self.sequence = self.sequence.wrapping_add(1);
        let mut header = NetlinkHeader::default();
        header.flags = NLM_F_REQUEST | flags;
        header.sequence_number = self.sequence;
        let mut request = NetlinkMessage::new(header, NetlinkPayload::from(message));
        request.finalize();
        let mut buffer = vec![0; request.buffer_len()];
        request.serialize(&mut buffer);
        self.socket.send(&buffer, 0)?;
        let dump = flags & NLM_F_DUMP == NLM_F_DUMP;
        let mut answers = Vec::new();
        loop {
            let (received, _) = self.socket.recv_from_full()?;
            let mut offset = 0;
            while offset < received.len() {
                let answer =
                    NetlinkMessage::<RouteNetlinkMessage>::deserialize(&received[offset..])
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                let length = usize::try_from(answer.header.length)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                offset += length.max(1).next_multiple_of(4);
                if answer.header.sequence_number != self.sequence {
                    continue;
                }
                match answer.payload {
                    NetlinkPayload::Error(error) => {
                        return match error.code {
                            None => Ok(answers),
                            Some(_) => Err(error.to_io()),
                        };
                    }
                    NetlinkPayload::Done(_) if dump => return Ok(answers),
                    NetlinkPayload::InnerMessage(inner) => answers.push(inner),
                    _ => {}
                }
            }
        }
    }

    /// The link of that name in this network namespace: its index, hardware address
    /// and whether it has carrier, or none when there is no such link.
    ///
    /// # Errors
    ///
    /// When the links cannot be read.
    pub fn link_named(&mut self, name: &str) -> io::Result<Option<(u32, [u8; 6], bool)>> {
        let answers = self.call(
            RouteNetlinkMessage::GetLink(LinkMessage::default()),
            NLM_F_DUMP,
        )?;
        Ok(answers.into_iter().find_map(|answer| match answer {
            RouteNetlinkMessage::NewLink(link) => {
                let named = link.attributes.iter().any(
                    |attribute| matches!(attribute, LinkAttribute::IfName(own) if own == name),
                );
                let hardware = link
                    .attributes
                    .iter()
                    .find_map(|attribute| match attribute {
                        LinkAttribute::Address(bytes) => <[u8; 6]>::try_from(bytes.as_slice()).ok(),
                        _ => None,
                    })?;
                named.then_some((link.header.index, hardware, carrier_of(&link).up))
            }
            _ => None,
        }))
    }

    /// The index of the link of that name in this network namespace, and whether
    /// it has carrier now.
    ///
    /// # Errors
    ///
    /// When the links cannot be read.
    pub fn link_state(&mut self, name: &str) -> io::Result<Option<(u32, bool)>> {
        let answers = self.call(
            RouteNetlinkMessage::GetLink(LinkMessage::default()),
            NLM_F_DUMP,
        )?;
        Ok(answers.into_iter().find_map(|answer| match answer {
            RouteNetlinkMessage::NewLink(link) => {
                let carrier = carrier_of(&link);
                (carrier.name.as_deref() == Some(name)).then_some((carrier.index, carrier.up))
            }
            _ => None,
        }))
    }

    /// The link-local address of the link, once it is no longer tentative.
    ///
    /// # Errors
    ///
    /// When the addresses cannot be read.
    pub fn link_local_on(&mut self, index: u32) -> io::Result<Option<Ipv6Addr>> {
        let mut request = AddressMessage::default();
        request.header.family = AddressFamily::Inet6;
        let answers = self.call(RouteNetlinkMessage::GetAddress(request), NLM_F_DUMP)?;
        Ok(answers.into_iter().find_map(|answer| match answer {
            RouteNetlinkMessage::NewAddress(address)
                if address.header.index == index
                    && address.header.scope == AddressScope::Link =>
            {
                let tentative = address.attributes.iter().any(|attribute| {
                    matches!(attribute, AddressAttribute::Flags(flags) if flags.contains(AddressFlags::Tentative))
                });
                address
                    .attributes
                    .iter()
                    .find_map(|attribute| match attribute {
                        AddressAttribute::Address(IpAddr::V6(found)) => Some(*found),
                        _ => None,
                    })
                    .filter(|_| !tentative)
            }
            _ => None,
        }))
    }

    /// # Errors
    ///
    /// When the neighbour table cannot be read.
    pub fn routers_on(&mut self, index: u32) -> io::Result<Vec<Router>> {
        let mut request = NeighbourMessage::default();
        request.header.family = AddressFamily::Inet6;
        request.header.ifindex = index;
        let answers = self.call(RouteNetlinkMessage::GetNeighbour(request), NLM_F_DUMP)?;
        Ok(answers
            .into_iter()
            .filter_map(|answer| match answer {
                RouteNetlinkMessage::NewNeighbour(neighbour) => router(&neighbour, index),
                _ => None,
            })
            .collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Router {
    pub address: Ipv6Addr,
    pub reachable: bool,
}

fn router(neighbour: &NeighbourMessage, index: u32) -> Option<Router> {
    let unusable = matches!(
        neighbour.header.state,
        NeighbourState::Failed | NeighbourState::Incomplete
    );
    if neighbour.header.ifindex != index
        || !neighbour.header.flags.contains(NeighbourFlags::Router)
        || unusable
    {
        return None;
    }
    neighbour
        .attributes
        .iter()
        .find_map(|attribute| match attribute {
            NeighbourAttribute::Destination(NeighbourAddress::Inet6(address)) => Some(Router {
                address: *address,
                reachable: neighbour.header.state == NeighbourState::Reachable,
            }),
            _ => None,
        })
}

#[must_use]
pub fn switch_among(routers: &[Router], own: Ipv6Addr) -> Option<Ipv6Addr> {
    let mut found: Vec<&Router> = routers
        .iter()
        .filter(|router| router.address != own && router.address.is_unicast_link_local())
        .collect();
    found.sort_by_key(|router| !router.reachable);
    found.first().map(|router| router.address)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Carrier {
    pub index: u32,
    pub name: Option<String>,
    pub up: bool,
}

#[must_use]
pub fn carrier_of(link: &LinkMessage) -> Carrier {
    let flags = link.header.flags;
    Carrier {
        index: link.header.index,
        name: link
            .attributes
            .iter()
            .find_map(|attribute| match attribute {
                LinkAttribute::IfName(name) => Some(name.clone()),
                _ => None,
            }),
        up: flags.contains(LinkFlags::Up) && flags.contains(LinkFlags::LowerUp),
    }
}

/// # Errors
///
/// When the kernel refuses to tell the links' changes.
pub fn watch_links(
    send: impl Fn(Carrier) + Send + 'static,
) -> io::Result<std::thread::JoinHandle<()>> {
    let mut socket = Socket::new(NETLINK_ROUTE)?;
    socket.bind_auto()?;
    socket.add_membership(LINKS_GROUP)?;
    Ok(std::thread::spawn(move || {
        loop {
            let Ok((received, _)) = socket.recv_from_full() else {
                continue;
            };
            let mut offset = 0;
            while offset < received.len() {
                let Ok(message) =
                    NetlinkMessage::<RouteNetlinkMessage>::deserialize(&received[offset..])
                else {
                    break;
                };
                let length = usize::try_from(message.header.length).unwrap_or(received.len());
                offset += length.max(1).next_multiple_of(4);
                match message.payload {
                    NetlinkPayload::InnerMessage(RouteNetlinkMessage::NewLink(link)) => {
                        send(carrier_of(&link));
                    }
                    NetlinkPayload::InnerMessage(RouteNetlinkMessage::DelLink(link)) => {
                        send(Carrier {
                            up: false,
                            ..carrier_of(&link)
                        });
                    }
                    _ => {}
                }
            }
        }
    }))
}

#[cfg(test)]
#[path = "netlink_tests.rs"]
mod tests;
