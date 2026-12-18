use std::collections::BTreeSet;
use std::io;
use std::net::{IpAddr, Ipv4Addr};

use netlink_packet_core::{
    NLM_F_ACK, NLM_F_CREATE, NLM_F_DUMP, NLM_F_EXCL, NLM_F_REPLACE, NLM_F_REQUEST, NetlinkHeader,
    NetlinkMessage, NetlinkPayload,
};
use netlink_packet_route::address::{AddressAttribute, AddressMessage};
use netlink_packet_route::link::{
    AfSpecInet6, AfSpecUnspec, In6AddrGenMode, InfoData, InfoGeneve, InfoKind, InfoVxlan,
    LinkAttribute, LinkFlags, LinkInfo, LinkMessage,
};
use netlink_packet_route::route::{
    RouteAddress, RouteAttribute, RouteMessage, RouteProtocol, RouteScope, RouteType,
};
use netlink_packet_route::{AddressFamily, RouteNetlinkMessage};
use netlink_sys::protocols::NETLINK_ROUTE;
use netlink_sys::{Socket, SocketAddr};

use crate::Error;

// The routing protocol number virtax's own routes carry, so that only they are read back and removed;
// iproute2's rt_protos gives it no name.
const OURS: u8 = 157;
const MAIN: u8 = 254;
const LOCAL: u8 = 255;
const HOST_PREFIX: u8 = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Tunnel { port: u16 },
    Fabric { port: u16 },
    Dummy,
}

/// What the host takes for its own: single addresses, and the ranges wider
/// than one address its local table delivers here.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Here {
    pub(crate) addresses: BTreeSet<Ipv4Addr>,
    pub(crate) ranges: BTreeSet<Range>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Range {
    pub(crate) first: Ipv4Addr,
    pub(crate) length: u8,
}

impl std::fmt::Display for Range {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.first, self.length)
    }
}

/// A device on the host, as listed.
pub(crate) struct Device {
    pub(crate) index: u32,
    pub(crate) name: String,
    pub(crate) alias: Option<String>,
    pub(crate) up: bool,
}

pub(crate) struct Netlink {
    socket: Socket,
    sequence: u32,
}

#[derive(Clone, Copy)]
enum Expect {
    Ack,
    Dump,
}

impl Netlink {
    pub(crate) fn open() -> Result<Self, Error> {
        let failed = |source| Error::Netlink {
            action: "opening a socket".to_owned(),
            source,
        };
        let mut socket = Socket::new(NETLINK_ROUTE).map_err(failed)?;
        socket.bind_auto().map_err(failed)?;
        socket.connect(&SocketAddr::new(0, 0)).map_err(failed)?;
        Ok(Self {
            socket,
            sequence: 0,
        })
    }

    fn call(
        &mut self,
        message: RouteNetlinkMessage,
        flags: u16,
        expect: Expect,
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
                match (answer.payload, expect) {
                    (NetlinkPayload::Error(error), _) => {
                        return match error.code {
                            None => Ok(answers),
                            Some(_) => Err(error.to_io()),
                        };
                    }
                    (NetlinkPayload::Done(_), Expect::Dump) => return Ok(answers),
                    (NetlinkPayload::InnerMessage(inner), _) => answers.push(inner),
                    _ => {}
                }
            }
        }
    }

    fn ack(
        &mut self,
        action: impl FnOnce() -> String,
        message: RouteNetlinkMessage,
        flags: u16,
    ) -> Result<(), Error> {
        self.call(message, NLM_F_ACK | flags, Expect::Ack)
            .map(drop)
            .map_err(|source| Error::Netlink {
                action: action(),
                source,
            })
    }

    fn dump(
        &mut self,
        action: &str,
        message: RouteNetlinkMessage,
    ) -> Result<Vec<RouteNetlinkMessage>, Error> {
        self.call(message, NLM_F_DUMP, Expect::Dump)
            .map_err(|source| Error::Netlink {
                action: action.to_owned(),
                source,
            })
    }

    /// Whether the device `index` is of `kind`, made with what `make` gives
    /// it; only the tunnel to the fabric is ever asked.
    pub(crate) fn is_made_as(&mut self, index: u32, kind: Kind) -> Result<bool, Error> {
        let Kind::Fabric { port } = kind else {
            return Ok(true);
        };
        let link = self.link(index)?;
        let vxlan: Vec<&InfoVxlan> = link
            .attributes
            .iter()
            .filter_map(|attribute| match attribute {
                LinkAttribute::LinkInfo(infos) => Some(infos),
                _ => None,
            })
            .flatten()
            .filter_map(|info| match info {
                LinkInfo::Data(InfoData::Vxlan(vxlan)) => Some(vxlan),
                _ => None,
            })
            .flatten()
            .collect();
        Ok(vxlan.contains(&&InfoVxlan::CollectMetadata(true))
            && vxlan.contains(&&InfoVxlan::Port(port))
            && vxlan.contains(&&InfoVxlan::Learning(false)))
    }

    pub(crate) fn make(&mut self, name: &str, kind: Kind) -> Result<bool, Error> {
        let mut link = LinkMessage::default();
        link.attributes.push(LinkAttribute::IfName(name.to_owned()));
        let info = match kind {
            Kind::Tunnel { port } => vec![
                LinkInfo::Kind(InfoKind::Geneve),
                LinkInfo::Data(InfoData::Geneve(vec![
                    InfoGeneve::CollectMetadata,
                    InfoGeneve::Port(port),
                ])),
            ],
            Kind::Fabric { port } => vec![
                LinkInfo::Kind(InfoKind::Vxlan),
                LinkInfo::Data(InfoData::Vxlan(vec![
                    InfoVxlan::CollectMetadata(true),
                    InfoVxlan::Port(port),
                    InfoVxlan::Learning(false),
                ])),
            ],
            Kind::Dummy => vec![LinkInfo::Kind(InfoKind::Dummy)],
        };
        link.attributes.push(LinkAttribute::LinkInfo(info));
        let made = self.call(
            RouteNetlinkMessage::NewLink(link),
            NLM_F_ACK | NLM_F_CREATE | NLM_F_EXCL,
            Expect::Ack,
        );
        match made {
            Ok(_) => Ok(true),
            Err(error) if error.raw_os_error() == Some(libc::EEXIST) => Ok(false),
            Err(source) => Err(Error::Netlink {
                action: format!("making {name}"),
                source,
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn make_pair(&mut self, name: &str, peer: &str) -> Result<(), Error> {
        use netlink_packet_route::link::InfoVeth;
        let mut other = LinkMessage::default();
        other
            .attributes
            .push(LinkAttribute::IfName(peer.to_owned()));
        let mut link = LinkMessage::default();
        link.attributes.push(LinkAttribute::IfName(name.to_owned()));
        link.attributes.push(LinkAttribute::LinkInfo(vec![
            LinkInfo::Kind(InfoKind::Veth),
            LinkInfo::Data(InfoData::Veth(InfoVeth::Peer(other))),
        ]));
        self.ack(
            || format!("making {name} and {peer}"),
            RouteNetlinkMessage::NewLink(link),
            NLM_F_CREATE | NLM_F_EXCL,
        )
    }

    #[cfg(test)]
    pub(crate) fn without_arp(&mut self, index: u32) -> Result<(), Error> {
        let mut link = LinkMessage::default();
        link.header.index = index;
        link.header.flags = LinkFlags::Noarp;
        link.header.change_mask = LinkFlags::Noarp;
        self.ack(
            || format!("turning ARP off on device {index}"),
            RouteNetlinkMessage::SetLink(link),
            0,
        )
    }

    /// Every device of the host, by its index, with its name and alias.
    /// Every device on the host.
    pub(crate) fn devices(&mut self) -> Result<Vec<Device>, Error> {
        let answers = self.dump(
            "listing the devices",
            RouteNetlinkMessage::GetLink(LinkMessage::default()),
        )?;
        Ok(answers
            .into_iter()
            .filter_map(|answer| match answer {
                RouteNetlinkMessage::NewLink(link) => Some(link),
                _ => None,
            })
            .filter_map(|link| {
                let name = link
                    .attributes
                    .iter()
                    .find_map(|attribute| match attribute {
                        LinkAttribute::IfName(name) => Some(name.clone()),
                        _ => None,
                    })?;
                let alias = link
                    .attributes
                    .iter()
                    .find_map(|attribute| match attribute {
                        LinkAttribute::IfAlias(alias) => Some(alias.clone()),
                        _ => None,
                    });
                Some(Device {
                    index: link.header.index,
                    name,
                    alias,
                    up: link.header.flags.contains(LinkFlags::Up),
                })
            })
            .collect())
    }

    pub(crate) fn link(&mut self, index: u32) -> Result<LinkMessage, Error> {
        let mut request = LinkMessage::default();
        request.header.index = index;
        let answers = self
            .call(
                RouteNetlinkMessage::GetLink(request),
                NLM_F_ACK,
                Expect::Ack,
            )
            .map_err(|source| Error::Netlink {
                action: format!("reading device {index}"),
                source,
            })?;
        answers
            .into_iter()
            .find_map(|answer| match answer {
                RouteNetlinkMessage::NewLink(link) => Some(link),
                _ => None,
            })
            .ok_or_else(|| Error::NoDevice(index.to_string()))
    }

    pub(crate) fn set(&mut self, index: u32, change: Change) -> Result<(), Error> {
        let mut link = LinkMessage::default();
        link.header.index = index;
        match change {
            Change::Up => {
                link.header.flags = LinkFlags::Up;
                link.header.change_mask = LinkFlags::Up;
            }
            Change::Mtu(mtu) => link.attributes.push(LinkAttribute::Mtu(u32::from(mtu))),
            Change::QueueLength(frames) => link.attributes.push(LinkAttribute::TxQueueLen(frames)),
            Change::Hardware(hardware) => link
                .attributes
                .push(LinkAttribute::Address(hardware.to_vec())),
            Change::NoIpv6 => {
                link.attributes
                    .push(LinkAttribute::AfSpecUnspec(vec![AfSpecUnspec::Inet6(
                        vec![AfSpecInet6::AddrGenMode(In6AddrGenMode::None)],
                    )]))
            }
            Change::NoArp => {
                link.header.flags = LinkFlags::Noarp;
                link.header.change_mask = LinkFlags::Noarp;
            }
            Change::Alias(ref alias) => link.attributes.push(LinkAttribute::IfAlias(alias.clone())),
        }
        self.ack(
            || format!("setting {change:?} on device {index}"),
            RouteNetlinkMessage::SetLink(link),
            0,
        )
    }

    pub(crate) fn remove(&mut self, index: u32) -> Result<(), Error> {
        let mut link = LinkMessage::default();
        link.header.index = index;
        self.ack(
            || format!("removing device {index}"),
            RouteNetlinkMessage::DelLink(link),
            0,
        )
    }

    pub(crate) fn addresses(&mut self, index: u32) -> Result<Vec<Ipv4Addr>, Error> {
        let mut request = AddressMessage::default();
        request.header.family = AddressFamily::Inet;
        let answers = self.dump(
            "reading addresses",
            RouteNetlinkMessage::GetAddress(request),
        )?;
        Ok(answers
            .into_iter()
            .filter_map(|answer| match answer {
                RouteNetlinkMessage::NewAddress(address)
                    if address.header.index == index
                        && address.header.prefix_len == HOST_PREFIX =>
                {
                    address
                        .attributes
                        .into_iter()
                        .find_map(|attribute| match attribute {
                            AddressAttribute::Local(IpAddr::V4(local)) => Some(local),
                            _ => None,
                        })
                }
                _ => None,
            })
            .collect())
    }

    /// Every IPv4 address of every device of the host: each one's own
    /// address and its broadcast address.
    /// Every IPv4 address the host takes for its own: each address of each
    /// device with its broadcast address, and everything the kernel's local
    /// table delivers here, as local or broadcast, but the blocks the
    /// programs take for the host's own whatever the tables say (0/8, 127/8,
    /// 224/4 and above).
    pub(crate) fn every_address(&mut self) -> Result<Here, Error> {
        let mut request = AddressMessage::default();
        request.header.family = AddressFamily::Inet;
        let answers = self.dump(
            "reading the host's addresses",
            RouteNetlinkMessage::GetAddress(request),
        )?;
        let mut here = Here {
            addresses: answers
                .into_iter()
                .filter_map(|answer| match answer {
                    RouteNetlinkMessage::NewAddress(address) => Some(address.attributes),
                    _ => None,
                })
                .flatten()
                .filter_map(|attribute| match attribute {
                    AddressAttribute::Local(IpAddr::V4(address))
                    | AddressAttribute::Broadcast(address) => Some(address),
                    _ => None,
                })
                .collect(),
            ranges: BTreeSet::new(),
        };
        let mut request = RouteMessage::default();
        request.header.address_family = AddressFamily::Inet;
        let answers = self.dump(
            "reading the host's local table",
            RouteNetlinkMessage::GetRoute(request),
        )?;
        for route in answers.into_iter().filter_map(|answer| match answer {
            RouteNetlinkMessage::NewRoute(route)
                if route.header.table == LOCAL
                    && matches!(route.header.kind, RouteType::Local | RouteType::Broadcast) =>
            {
                Some(route)
            }
            _ => None,
        }) {
            let Some(destination) = route
                .attributes
                .iter()
                .find_map(|attribute| match attribute {
                    RouteAttribute::Destination(RouteAddress::Inet(destination)) => {
                        Some(*destination)
                    }
                    _ => None,
                })
            else {
                continue;
            };
            if matches!(destination.octets()[0], 0 | 127 | 224..) {
                continue;
            }
            match route.header.destination_prefix_length {
                HOST_PREFIX.. => {
                    here.addresses.insert(destination);
                }
                length => {
                    here.ranges.insert(Range {
                        first: destination,
                        length,
                    });
                }
            }
        }
        Ok(here)
    }

    fn address(index: u32, address: Ipv4Addr) -> AddressMessage {
        let mut message = AddressMessage::default();
        message.header.family = AddressFamily::Inet;
        message.header.prefix_len = HOST_PREFIX;
        message.header.index = index;
        message
            .attributes
            .push(AddressAttribute::Local(IpAddr::V4(address)));
        message
            .attributes
            .push(AddressAttribute::Address(IpAddr::V4(address)));
        message
    }

    pub(crate) fn add_address(&mut self, index: u32, address: Ipv4Addr) -> Result<(), Error> {
        self.ack(
            || format!("adding {address}/32 to device {index}"),
            RouteNetlinkMessage::NewAddress(Self::address(index, address)),
            NLM_F_CREATE | NLM_F_REPLACE,
        )
    }

    pub(crate) fn remove_address(&mut self, index: u32, address: Ipv4Addr) -> Result<(), Error> {
        self.ack(
            || format!("removing {address}/32 from device {index}"),
            RouteNetlinkMessage::DelAddress(Self::address(index, address)),
            0,
        )
    }

    pub(crate) fn routes(&mut self, index: u32) -> Result<Vec<Ipv4Addr>, Error> {
        let mut request = RouteMessage::default();
        request.header.address_family = AddressFamily::Inet;
        let answers = self.dump("reading routes", RouteNetlinkMessage::GetRoute(request))?;
        Ok(answers
            .into_iter()
            .filter_map(|answer| match answer {
                RouteNetlinkMessage::NewRoute(route)
                    if route.header.protocol == RouteProtocol::from(OURS)
                        && route.header.destination_prefix_length == HOST_PREFIX
                        && route.attributes.contains(&RouteAttribute::Oif(index)) =>
                {
                    route
                        .attributes
                        .into_iter()
                        .find_map(|attribute| match attribute {
                            RouteAttribute::Destination(RouteAddress::Inet(destination)) => {
                                Some(destination)
                            }
                            _ => None,
                        })
                }
                _ => None,
            })
            .collect())
    }

    fn route(index: u32, destination: Ipv4Addr) -> RouteMessage {
        let mut route = RouteMessage::default();
        route.header.address_family = AddressFamily::Inet;
        route.header.destination_prefix_length = HOST_PREFIX;
        route.header.table = MAIN;
        route.header.protocol = RouteProtocol::from(OURS);
        route.header.scope = RouteScope::Link;
        route.header.kind = RouteType::Unicast;
        route
            .attributes
            .push(RouteAttribute::Destination(RouteAddress::Inet(destination)));
        route.attributes.push(RouteAttribute::Oif(index));
        route
    }

    pub(crate) fn add_route(
        &mut self,
        index: u32,
        destination: Ipv4Addr,
        source: Ipv4Addr,
    ) -> Result<(), Error> {
        let mut route = Self::route(index, destination);
        route
            .attributes
            .push(RouteAttribute::PrefSource(RouteAddress::Inet(source)));
        self.ack(
            || format!("routing {destination}/32 to device {index} from {source}"),
            RouteNetlinkMessage::NewRoute(route),
            NLM_F_CREATE | NLM_F_REPLACE,
        )
    }

    pub(crate) fn remove_route(&mut self, index: u32, destination: Ipv4Addr) -> Result<(), Error> {
        self.ack(
            || format!("removing the route of {destination}/32"),
            RouteNetlinkMessage::DelRoute(Self::route(index, destination)),
            0,
        )
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Change {
    Up,
    Mtu(u16),
    /// How many frames each of the device's queues holds before it drops.
    QueueLength(u32),
    Hardware(virtax_network_maps::Hardware),
    NoIpv6,
    NoArp,
    /// The device's alias: what marks a device as the worker's own.
    Alias(String),
}

/// The host's address and route changes, as the kernel tells them: subscribed before
/// the first look at the addresses, so that no change made after it is
/// missed.
pub(crate) struct AddressChanges {
    socket: Socket,
}

// RTNLGRP_IPV4_IFADDR and RTNLGRP_IPV4_ROUTE in linux/rtnetlink.h.
const IPV4_ADDRESSES: u32 = 5;
const IPV4_ROUTES: u32 = 7;

impl AddressChanges {
    pub(crate) fn subscribe() -> Result<Self, Error> {
        let failed = |source| Error::Netlink {
            action: "listening for the host's address changes".to_owned(),
            source,
        };
        let mut socket = Socket::new(NETLINK_ROUTE).map_err(failed)?;
        socket.bind_auto().map_err(failed)?;
        socket.add_membership(IPV4_ADDRESSES).map_err(failed)?;
        socket.add_membership(IPV4_ROUTES).map_err(failed)?;
        let wait = libc::timeval {
            tv_sec: 0,
            tv_usec: 200_000,
        };
        // SAFETY: wait is a timeval that lives across the call, its size given.
        let set = unsafe {
            libc::setsockopt(
                std::os::fd::AsRawFd::as_raw_fd(&socket),
                libc::SOL_SOCKET,
                libc::SO_RCVTIMEO,
                (&raw const wait).cast(),
                libc::socklen_t::try_from(size_of::<libc::timeval>()).unwrap_or(0),
            )
        };
        if set != 0 {
            return Err(failed(io::Error::last_os_error()));
        }
        Ok(Self { socket })
    }

    /// Waits a little for a change: whether one came (or some were lost, as
    /// when the kernel had more than the socket held), so that the addresses
    /// are to be read again.
    pub(crate) fn changed(&mut self) -> bool {
        match self.socket.recv_from_full() {
            Ok((received, _)) => !received.is_empty(),
            Err(error) => !matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ),
        }
    }
}
