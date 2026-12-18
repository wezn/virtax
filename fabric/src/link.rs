use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IoSliceMut};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV6};
use std::num::NonZeroU32;
use std::os::fd::AsRawFd;
use std::time::Duration;

use crate::codec::Message;
use nix::sys::socket::{ControlMessageOwned, MsgFlags, SockaddrIn6, recvmsg, setsockopt, sockopt};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::net::{TcpListener, TcpSocket, UdpSocket};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::bfd::{self, Bfd};
use crate::config::Link;
use crate::host::{Advertised, Advertisements};
use crate::netlink::{Netlink, switch_among};
use crate::session::{
    self, Agreed, Command, Ended, Event, Session, Settings, keeps_the_one_it_opened,
};
use crate::wire::Heard;

const BGP_PORT: u16 = 179;
const ONLY_THIS_LINK: i32 = 255;
const EVENTS_WAITING: usize = 64;
const ADVERTISE_EVERY: Duration = Duration::from_secs(5);
const TRY_EVERY: Duration = Duration::from_secs(1);
const MOST_PATIENCE: Duration = Duration::from_secs(120);
// Linux's ICMP6_FILTER socket option (linux/icmpv6.h); libc does not name it.
const ICMP6_FILTER: nix::libc::c_int = 1;
const CONNECT_PATIENCE: Duration = Duration::from_secs(3);
const ROUTER_ADVERTISEMENT: u8 = 134;
const ALL_NODES: Ipv6Addr = Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1);

#[must_use]
pub fn advertisement(hardware: [u8; 6]) -> [u8; 24] {
    let mut packet = [0u8; 24];
    packet[0] = ROUTER_ADVERTISEMENT;
    packet[16] = 1;
    packet[17] = 1;
    packet[18..24].copy_from_slice(&hardware);
    packet
}

/// The router that sent this, when it is a router advertisement as RFC 4861 6.1.2
/// takes one: code 0, hop limit 255, from another link-local address.
#[must_use]
pub fn advertised_by(
    packet: &[u8],
    from: Ipv6Addr,
    own: Ipv6Addr,
    hops: Option<i32>,
) -> Option<Ipv6Addr> {
    let is_advertisement = matches!(packet, [ROUTER_ADVERTISEMENT, 0, ..]) && packet.len() >= 16;
    (is_advertisement
        && hops == Some(ONLY_THIS_LINK)
        && from != own
        && from.is_unicast_link_local())
    .then_some(from)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opened {
    ByUs,
    ByThem,
}

#[derive(Debug)]
struct Connection {
    opened: Opened,
    agreed: Option<Ipv4Addr>,
}

#[derive(Debug)]
pub struct Connections {
    own_id: Ipv4Addr,
    open: BTreeMap<u64, Connection>,
    session: Option<u64>,
    closing: BTreeSet<u64>,
}

impl Connections {
    #[must_use]
    pub const fn new(own_id: Ipv4Addr) -> Self {
        Self {
            own_id,
            open: BTreeMap::new(),
            session: None,
            closing: BTreeSet::new(),
        }
    }

    pub fn add(&mut self, id: u64, opened: Opened) {
        self.open.insert(
            id,
            Connection {
                opened,
                agreed: None,
            },
        );
    }

    #[must_use]
    pub fn opened(&self, opened: Opened) -> bool {
        self.open
            .values()
            .any(|connection| connection.opened == opened)
    }

    pub fn agreed(&mut self, id: u64, peer: Ipv4Addr) -> Vec<u64> {
        let Some(connection) = self.open.get_mut(&id) else {
            return vec![];
        };
        connection.agreed = Some(peer);
        let opened = connection.opened;
        if self.session.is_some_and(|session| session != id) {
            self.closing.insert(id);
            return vec![id];
        }
        let staying = if keeps_the_one_it_opened(self.own_id, peer) {
            Opened::ByUs
        } else {
            Opened::ByThem
        };
        let mut losers: Vec<u64> = self
            .open
            .iter()
            .filter(|(other, _)| **other != id)
            .map(
                |(other, connection)| match (connection.opened == opened, opened == staying) {
                    (true, _) => id.max(*other),
                    (false, true) => *other,
                    (false, false) => id,
                },
            )
            .collect();
        losers.sort_unstable();
        losers.dedup();
        self.closing.extend(losers.iter().copied());
        losers
    }

    /// The connections to close once this one is up: none of it is the session
    /// when it has already ended, was told to close, or another is the session.
    pub fn up(&mut self, id: u64) -> Option<Vec<u64>> {
        if !self.open.contains_key(&id) {
            return None;
        }
        let condemned =
            self.closing.contains(&id) || self.session.is_some_and(|session| session != id);
        if condemned {
            self.closing.insert(id);
            return None;
        }
        self.session = Some(id);
        let others: Vec<u64> = self
            .open
            .keys()
            .copied()
            .filter(|other| *other != id)
            .collect();
        self.closing.extend(others.iter().copied());
        Some(others)
    }

    pub fn ended(&mut self, id: u64) -> bool {
        self.open.remove(&id);
        self.closing.remove(&id);
        let was = self.session == Some(id);
        if was {
            self.session = None;
        }
        was
    }

    #[must_use]
    pub const fn session(&self) -> Option<u64> {
        self.session
    }

    #[must_use]
    pub fn any(&self) -> bool {
        !self.open.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LinkEvent {
    Up {
        agreed: Agreed,
        own: Ipv6Addr,
        index: u32,
    },
    Heard(Heard),
    Refresh,
    Down(Ended),
    Carrier(bool),
    Checked(bfd::Change),
}

#[derive(Debug)]
pub enum Carried {
    Send(Vec<Message>, Option<tokio::sync::oneshot::Sender<()>>),
    Carrier(bool),
}

struct Where {
    index: u32,
    own: Ipv6Addr,
    hardware: [u8; 6],
    carrier: bool,
}

fn where_is(link: &Link) -> io::Result<Where> {
    let mut netlink = Netlink::open()?;
    let (index, hardware, carrier) = netlink
        .link_named(link.as_str())?
        .ok_or_else(|| io::Error::other("no such link"))?;
    let own = netlink
        .link_local_on(index)?
        .ok_or_else(|| io::Error::other("no link-local address yet"))?;
    Ok(Where {
        index,
        own,
        hardware,
        carrier,
    })
}

// Hop limit 255 out, as RFC 5082 asks of a sender; a least hop count is not asked
// on the way in, since a switch not set up for it sends 1 on its sessions.
fn only_this_link(socket: socket2::SockRef<'_>) -> io::Result<()> {
    socket.set_unicast_hops_v6(255)
}

fn only_advertisements(socket: &Socket) -> io::Result<()> {
    let mut filter = [u32::MAX; 8];
    if let Some(word) = filter.get_mut(usize::from(ROUTER_ADVERTISEMENT / 32)) {
        *word &= !(1 << (ROUTER_ADVERTISEMENT % 32));
    }
    // SAFETY: the descriptor is open for the call, and the filter is the 32-byte
    // struct icmp6_filter ICMP6_FILTER takes, a set bit blocking that type.
    let done = unsafe {
        nix::libc::setsockopt(
            socket.as_raw_fd(),
            nix::libc::IPPROTO_ICMPV6,
            ICMP6_FILTER,
            filter.as_ptr().cast(),
            nix::libc::socklen_t::try_from(size_of_val(&filter)).unwrap_or(32),
        )
    };
    if done == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn advertising(link: &Link, index: u32) -> io::Result<AsyncFd<Socket>> {
    let socket = Socket::new(Domain::IPV6, Type::RAW, Some(Protocol::ICMPV6))?;
    socket.bind_device(Some(link.as_str().as_bytes()))?;
    socket.set_multicast_hops_v6(255)?;
    socket.set_multicast_if_v6(index)?;
    setsockopt(&socket, sockopt::Ipv6RecvHopLimit, &true).map_err(io::Error::from)?;
    only_advertisements(&socket)?;
    socket.set_nonblocking(true)?;
    // SAFETY: the socket owns its descriptor and the AsyncFd owns the socket,
    // so the descriptor stays open and the same for the AsyncFd's whole life.
    unsafe { AsyncFd::register(socket) }.map_err(io::Error::from)
}

async fn heard_advertisement(
    socket: &AsyncFd<Socket>,
    own: Ipv6Addr,
) -> io::Result<Option<Ipv6Addr>> {
    let mut guard = socket.readable().await?;
    let mut buffer = [0u8; 512];
    let read = guard.try_io(|inner| {
        let mut space = nix::cmsg_space!(nix::libc::c_int);
        let mut parts = [IoSliceMut::new(&mut buffer)];
        let message = recvmsg::<SockaddrIn6>(
            inner.get_ref().as_raw_fd(),
            &mut parts,
            Some(&mut space),
            MsgFlags::MSG_DONTWAIT,
        )
        .map_err(io::Error::from)?;
        let hops = message
            .cmsgs()
            .map_err(io::Error::from)?
            .find_map(|control| match control {
                ControlMessageOwned::Ipv6HopLimit(hops) => Some(hops),
                _ => None,
            });
        Ok((message.bytes, message.address.map(SocketAddrV6::from), hops))
    });
    match read {
        Ok(Ok((length, Some(from), hops))) => Ok(buffer
            .get(..length)
            .and_then(|packet| advertised_by(packet, *from.ip(), own, hops))),
        Ok(Ok((_, None, _))) => Ok(None),
        Ok(Err(error)) => Err(error),
        Err(_would_block) => Ok(None),
    }
}

struct Checking {
    bfd: Bfd,
    receive: UdpSocket,
    send: UdpSocket,
    to: SocketAddrV6,
    next_send: Option<Instant>,
}

fn hearing_hops(socket: &UdpSocket) -> io::Result<()> {
    setsockopt(socket, sockopt::Ipv6RecvHopLimit, &true).map_err(io::Error::from)
}

#[derive(Debug, PartialEq, Eq)]
struct Received {
    length: usize,
    from: Option<SocketAddrV6>,
    hops: Option<i32>,
}

impl Received {
    fn came_over_this_link(&self) -> bool {
        self.hops == Some(ONLY_THIS_LINK)
    }
}

async fn receive(socket: &UdpSocket, buffer: &mut [u8]) -> io::Result<Received> {
    loop {
        socket.readable().await?;
        let read = socket.try_io(Interest::READABLE, || {
            let mut space = nix::cmsg_space!(nix::libc::c_int);
            let mut parts = [IoSliceMut::new(buffer)];
            let message = recvmsg::<SockaddrIn6>(
                socket.as_raw_fd(),
                &mut parts,
                Some(&mut space),
                MsgFlags::MSG_DONTWAIT,
            )
            .map_err(io::Error::from)?;
            let hops =
                message
                    .cmsgs()
                    .map_err(io::Error::from)?
                    .find_map(|control| match control {
                        ControlMessageOwned::Ipv6HopLimit(hops) => Some(hops),
                        _ => None,
                    });
            Ok(Received {
                length: message.bytes,
                from: message.address.map(SocketAddrV6::from),
                hops,
            })
        });
        match read {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            read => return read,
        }
    }
}

/// When the check's next periodic packet goes: no later than the interval it now
/// promises (`interval`, from `now`), and at once when none was due. Coming up,
/// the check promises the switch a packet every 300 ms, and the switch's detection
/// time is three of those: a packet still due on the slow schedule of before
/// (750 ms to a second away) would let it expire, the switch say Down, and the
/// session end a second after it began.
fn no_later(next: Option<Instant>, interval: Option<Duration>, now: Instant) -> Option<Instant> {
    let interval = interval?;
    let latest = now + jittered(interval);
    Some(next.map_or(now, |next| next.min(latest)))
}

/// A discriminator of the check's own, drawn anew each time it begins (RFC 5880
/// 6.8.1): never one a check before it had, so that what the switch still sends
/// for a check that ended (a speaker that restarted, a link begun again) is never
/// taken for this one's, and never one another host's check to the same switch
/// has because their links were made alike.
/// The system's random source is asked a few times; should it never answer, the
/// clock and the process stand in, so that a link always begins.
fn discriminator() -> NonZeroU32 {
    discriminator_from(getrandom::u32)
}

fn discriminator_from(mut draw: impl FnMut() -> Result<u32, getrandom::Error>) -> NonZeroU32 {
    for _ in 0..DRAWS {
        if let Some(drawn) = draw().ok().and_then(NonZeroU32::new) {
            return drawn;
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.subsec_nanos());
    tracing::warn!("no random discriminator could be drawn: one is made from the clock");
    NonZeroU32::new(nanos ^ std::process::id().rotate_left(16)).unwrap_or(NonZeroU32::MIN)
}

const DRAWS: usize = 8;

async fn checking(at: &Where, switch: Ipv6Addr) -> io::Result<Checking> {
    let receive = UdpSocket::bind(SocketAddrV6::new(at.own, bfd::PORT, 0, at.index)).await?;
    hearing_hops(&receive)?;
    let source = 49152 + u16::try_from(at.index % 16384).unwrap_or(0);
    let send = UdpSocket::bind(SocketAddrV6::new(at.own, source, 0, at.index)).await?;
    socket2::SockRef::from(&send).set_unicast_hops_v6(255)?;
    Ok(Checking {
        bfd: Bfd::new(discriminator()),
        receive,
        send,
        to: SocketAddrV6::new(switch, bfd::PORT, 0, at.index),
        next_send: Some(Instant::now()),
    })
}

/// What a link takes now that it did not at the last look.
fn begun(before: &BTreeSet<Advertised>, now: &BTreeSet<Advertised>) -> Vec<Advertised> {
    now.difference(before).copied().collect()
}

/// What `link` has begun to take from its switch's advertisements since the last
/// look, whose answer `taken` keeps; nothing when its settings cannot be read.
pub(crate) fn begun_to_take(link: &Link, taken: &mut BTreeSet<Advertised>) -> Vec<Advertised> {
    let Ok(settings) = Advertisements::of(link) else {
        return Vec::new();
    };
    let now = settings.taken();
    let began = begun(taken, &now);
    *taken = now;
    began
}

fn carrier_changed(
    up: bool,
    running: &Running,
    checking_now: &mut Option<Checking>,
    tell: &impl Fn(LinkEvent),
) {
    tell(LinkEvent::Carrier(up));
    if !up {
        for id in running.commands.keys().copied().collect::<Vec<_>>() {
            running.tell(id, Command::Close);
        }
        *checking_now = None;
    }
}

fn jittered(interval: Duration) -> Duration {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.subsec_nanos())
        .unwrap_or(0);
    interval * (75 + nanos % 26) / 100
}

type Spawned = (u64, Ended);

struct Running {
    commands: BTreeMap<u64, mpsc::UnboundedSender<Command>>,
    tasks: JoinSet<Spawned>,
    ids: BTreeMap<tokio::task::Id, u64>,
    events: mpsc::Sender<(u64, Event)>,
    next: u64,
}

impl Running {
    fn start<S>(&mut self, io: S, settings: Settings) -> u64
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + 'static,
    {
        self.next += 1;
        let id = self.next;
        let (commands, commands_in) = mpsc::unbounded_channel();
        let (events_out, mut events_in) = mpsc::channel(EVENTS_WAITING);
        let tagged = self.events.clone();
        tokio::spawn(async move {
            while let Some(event) = events_in.recv().await {
                if tagged.send((id, event)).await.is_err() {
                    break;
                }
            }
        });
        self.commands.insert(id, commands);
        self.spawn(id, async move {
            session::drive(io, Session::new(settings), commands_in, events_out).await
        });
        id
    }

    fn spawn(&mut self, id: u64, session: impl Future<Output = Ended> + Send + 'static) {
        let task = self.tasks.spawn(async move { (id, session.await) });
        self.ids.insert(task.id(), id);
    }

    /// The session whose task ended, and how: a task that panicked is a session
    /// closed, said at error level, never one left behind.
    fn finished(
        &mut self,
        joined: Result<(tokio::task::Id, Spawned), tokio::task::JoinError>,
    ) -> Option<(u64, Ended)> {
        let (id, ended) = match joined {
            Ok((task, (id, ended))) => {
                self.ids.remove(&task);
                (id, ended)
            }
            Err(error) => {
                let id = self.ids.remove(&error.id())?;
                tracing::error!(session = id, %error, "a session's task ended without its end: it is taken as closed");
                (id, Ended::Closed)
            }
        };
        self.commands.remove(&id);
        Some((id, ended))
    }

    fn tell(&self, id: u64, command: Command) {
        if let Some(commands) = self.commands.get(&id) {
            let _ = commands.send(command);
        }
    }
}

pub async fn run(
    link: Link,
    settings: Settings,
    check: bool,
    mut carried: mpsc::UnboundedReceiver<Carried>,
    events: mpsc::UnboundedSender<(Link, LinkEvent)>,
) {
    let mut said = false;
    loop {
        let at = match where_is(&link) {
            Ok(at) => at,
            Err(error) => {
                if !said {
                    tracing::warn!(%link, %error, "the link cannot be spoken on yet");
                    said = true;
                }
                sleep(TRY_EVERY).await;
                continue;
            }
        };
        said = false;
        if let Err(error) = speak_on(&link, &at, settings, check, &mut carried, &events).await {
            tracing::warn!(%link, %error, "speaking on the link stopped; it is begun again");
        }
        sleep(TRY_EVERY).await;
    }
}

async fn speak_on(
    link: &Link,
    at: &Where,
    settings: Settings,
    check: bool,
    carried: &mut mpsc::UnboundedReceiver<Carried>,
    events: &mpsc::UnboundedSender<(Link, LinkEvent)>,
) -> io::Result<()> {
    let tell = |event: LinkEvent| {
        let _ = events.send((link.clone(), event));
    };
    let listener = TcpListener::bind(SocketAddrV6::new(at.own, BGP_PORT, 0, at.index)).await?;
    only_this_link(socket2::SockRef::from(&listener))?;
    let advertiser = advertising(link, at.index)?;
    let mut switch = Netlink::open()
        .and_then(|mut netlink| netlink.routers_on(at.index))
        .ok()
        .and_then(|routers| switch_among(&routers, at.own));
    let (session_events, mut session_events_in) = mpsc::channel(EVENTS_WAITING);
    let mut running = Running {
        commands: BTreeMap::new(),
        tasks: JoinSet::new(),
        ids: BTreeMap::new(),
        events: session_events,
        next: 0,
    };
    let mut connections = Connections::new(settings.router_id);
    let mut connecting: JoinSet<io::Result<tokio::net::TcpStream>> = JoinSet::new();
    let mut checking_now: Option<Checking> = None;
    let mut carrier = at.carrier;
    tell(LinkEvent::Carrier(carrier));
    let mut advertise_at = Instant::now();
    let mut try_at = Instant::now();
    let mut patience = TRY_EVERY;
    let mut lasting: Option<Instant> = None;
    // Begin refused a link that took anything; what it takes after is said, and the link kept.
    let mut taken: BTreeSet<Advertised> = BTreeSet::new();
    let stopped: io::Result<()> = loop {
        let may_connect = carrier
            && switch.is_some()
            && connections.session().is_none()
            && !connections.opened(Opened::ByUs)
            && connecting.is_empty();
        if may_connect
            && let Some(switch) = switch
            && Instant::now() >= try_at
        {
            // RFC 4271 10: jittered, so two ends that back off in step do not retry in step.
            try_at = Instant::now() + jittered(patience);
            let name = link.clone();
            let to = SocketAddrV6::new(switch, BGP_PORT, 0, at.index);
            connecting.spawn(async move {
                let socket = TcpSocket::new_v6()?;
                socket.bind_device(Some(name.as_str().as_bytes()))?;
                only_this_link(socket2::SockRef::from(&socket))?;
                let stream = timeout(CONNECT_PATIENCE, socket.connect(to.into()))
                    .await
                    .map_err(io::Error::other)??;
                stream.set_nodelay(true)?;
                Ok(stream)
            });
        }
        if check
            && checking_now.is_none()
            && let Some(switch) = switch
        {
            checking_now = checking(at, switch).await.ok();
        }
        let bfd_deadline = checking_now
            .as_ref()
            .and_then(|checking| checking.bfd.deadline());
        let bfd_send = checking_now
            .as_ref()
            .and_then(|checking| checking.next_send);
        let mut bfd_buffer = [0u8; 64];
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, from) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => break Err(error),
                };
                let std::net::SocketAddr::V6(from) = from else { continue };
                let from_the_switch = switch.is_none_or(|switch| switch == *from.ip());
                if !from.ip().is_unicast_link_local() || !carrier || !from_the_switch {
                    continue;
                }
                if only_this_link(socket2::SockRef::from(&stream)).is_err() {
                    continue;
                }
                switch.get_or_insert(*from.ip());
                let id = running.start(stream, settings);
                connections.add(id, Opened::ByThem);
            }
            Some(connected) = connecting.join_next(), if !connecting.is_empty() => {
                match connected {
                    Ok(Ok(stream)) => {
                        let id = running.start(stream, settings);
                        connections.add(id, Opened::ByUs);
                    }
                    Ok(Err(error)) => {
                        tracing::debug!(%link, %error, wait = ?patience, "the switch was not reached");
                        patience = (patience * 2).min(MOST_PATIENCE);
                    }
                    Err(_) => {}
                }
            }
            Some((id, event)) = session_events_in.recv() => match event {
                Event::Agreed(agreed) => {
                    for loser in connections.agreed(id, agreed.peer_id) {
                        running.tell(loser, Command::Collision);
                    }
                }
                Event::Up(agreed) => match connections.up(id) {
                    Some(others) => {
                        lasting = Some(Instant::now() + agreed.hold / 3);
                        for other in others {
                            running.tell(other, Command::Collision);
                        }
                        tell(LinkEvent::Up { agreed, own: at.own, index: at.index });
                    }
                    None => running.tell(id, Command::Collision),
                },
                Event::Heard(heard) if connections.session() == Some(id) => tell(LinkEvent::Heard(heard)),
                Event::Refresh if connections.session() == Some(id) => tell(LinkEvent::Refresh),
                Event::TreatedAsWithdrawn(why) => {
                    tracing::warn!(%link, %why, "an update could not be read: the routes it names are taken as withdrawn");
                }
                Event::Heard(_) | Event::Refresh => {}
            },
            Some(joined) = running.tasks.join_next_with_id(), if !running.tasks.is_empty() => {
                if let Some((id, ended)) = running.finished(joined)
                    && connections.ended(id)
                {
                    if lasting.take().is_some() {
                        patience = (patience * 2).min(MOST_PATIENCE);
                    }
                    tell(LinkEvent::Down(ended));
                }
            }
            command = carried.recv() => match command {
                Some(Carried::Send(messages, sent)) => {
                    if let Some(session) = connections.session() {
                        running.tell(session, Command::Send(messages, sent));
                    }
                }
                Some(Carried::Carrier(up)) => {
                    if up != carrier {
                        carrier = up;
                        carrier_changed(up, &running, &mut checking_now, &tell);
                    }
                }
                None => break Ok(()),
            },
            () = sleep_until(advertise_at) => {
                advertise_at = Instant::now() + ADVERTISE_EVERY;
                let now = where_is(link).ok().filter(|now| now.index == at.index && now.own == at.own);
                let Some(now) = now else {
                    break Err(io::Error::other("the link is gone, or has a new index or link-local address"));
                };
                // The watcher's event can be lost (it passes over netlink errors): the link's own state decides.
                if now.carrier != carrier {
                    carrier = now.carrier;
                    carrier_changed(carrier, &running, &mut checking_now, &tell);
                }
                for began in begun_to_take(link, &mut taken) {
                    tracing::warn!(%link, taken = %began, "the link has begun to take something from its switch's advertisements: its settings changed after begin");
                }
                let all_nodes = SockAddr::from(SocketAddrV6::new(ALL_NODES, 0, 0, at.index));
                if let Err(error) = advertiser.get_ref().send_to(&advertisement(at.hardware), &all_nodes) {
                    tracing::warn!(%link, %error, "a router advertisement was not sent");
                }
            }
            heard = heard_advertisement(&advertiser, at.own) => {
                match heard {
                    Ok(Some(found)) if switch != Some(found) => {
                        switch = Some(found);
                        checking_now = None;
                    }
                    Ok(_) => {}
                    Err(error) => break Err(error),
                }
            }
            () = sleep_until(try_at), if may_connect => {}
            () = sleep_until(lasting.unwrap_or_else(Instant::now)), if lasting.is_some() => {
                lasting = None;
                patience = TRY_EVERY;
            }
            () = sleep_until(bfd_deadline.unwrap_or_else(Instant::now)), if bfd_deadline.is_some() => {
                if let Some(checking) = checking_now.as_mut()
                    && let Some(change) = checking.bfd.expired(Instant::now())
                {
                    checking.next_send = no_later(checking.next_send, checking.bfd.interval(), Instant::now());
                    checked(link, change, &connections, &running, &tell);
                }
            }
            () = sleep_until(bfd_send.unwrap_or_else(Instant::now)), if bfd_send.is_some() => {
                if let Some(checking) = checking_now.as_mut() {
                    let packet = checking.bfd.packet();
                    let _ = checking.send.send_to(&packet.write(), checking.to).await;
                    checking.next_send = checking.bfd.interval().map(|interval| Instant::now() + jittered(interval));
                }
            }
            received = async {
                match checking_now.as_ref() {
                    Some(checking) => receive(&checking.receive, &mut bfd_buffer).await,
                    None => std::future::pending().await,
                }
            } => {
                let received = match received {
                    Ok(received) => received,
                    Err(error) => break Err(error),
                };
                if let (Some(checking), Some(from)) = (checking_now.as_mut(), received.from)
                    && received.came_over_this_link()
                    && *from.ip() == *checking.to.ip()
                    && let Some(packet) = bfd::Packet::read(&bfd_buffer[..received.length])
                {
                    let change = checking.bfd.received(&packet, Instant::now());
                    checking.next_send = no_later(checking.next_send, checking.bfd.interval(), Instant::now());
                    if checking.bfd.must_answer() {
                        let answer = checking.bfd.packet();
                        let _ = checking.send.send_to(&answer.write(), checking.to).await;
                    }
                    if let Some(change) = change {
                        checked(link, change, &connections, &running, &tell);
                    }
                }
            }
        }
    };
    if stopped.is_err() && connections.session().is_some() {
        tell(LinkEvent::Down(Ended::Closed));
    }
    stopped
}

fn checked(
    link: &Link,
    change: bfd::Change,
    connections: &Connections,
    running: &Running,
    tell: &impl Fn(LinkEvent),
) {
    tracing::info!(%link, ?change, "the link's check changed");
    tell(LinkEvent::Checked(change));
    if let bfd::Change::Down(why) = change
        && why.is_path_failure()
        && let Some(session) = connections.session()
    {
        running.tell(session, Command::CheckFailed);
    }
}

#[cfg(test)]
#[path = "link_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "link_space_tests.rs"]
pub(crate) mod space;
