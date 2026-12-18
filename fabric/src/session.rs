use std::collections::{BTreeSet, VecDeque};
use std::net::Ipv4Addr;
use std::num::NonZeroU32;
use std::time::Duration;

use bytes::{Buf, BytesMut};
use ipnet::Ipv4Net;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until, timeout};
use tokio_stream::StreamExt;
use tokio_util::codec::{Decoder, FramedRead};

use crate::codec::{
    AfiSafi, Capability, Cease, Decoded, Fault, GracefulRestart, LONGEST, Message, MpReach,
    MpUnreach, NextHopEncoding, Notification, Open, OpenFault, StateFault, Update, UpdateFault,
    capability_bytes, decode, frame_length, written,
};
use crate::config::AsNumber;
use crate::wire::{Change, EvpnKey, Family, Heard, hear, withdrawn};

const AS_TRANS: u16 = 23456;
pub const RESTART_TIME: u16 = 120;
const HOLD_BEFORE_OPEN: Duration = Duration::from_secs(240);
const LAST_WORDS: Duration = Duration::from_secs(1);
const MOST_WAITING: usize = 8 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct HoldTime(u16);

impl HoldTime {
    #[must_use]
    pub const fn new(seconds: u16) -> Option<Self> {
        match seconds {
            0..=2 => None,
            seconds => Some(Self(seconds)),
        }
    }

    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Forwarding {
    Kept,
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Restart {
    Fresh,
    Restarted(Forwarding),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    pub as_number: AsNumber,
    pub router_id: Ipv4Addr,
    pub hold: HoldTime,
    pub restart: Restart,
    pub most_routes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerRestart {
    pub restarted: bool,
    pub time: Duration,
    ipv4_kept: bool,
    evpn_kept: bool,
}

impl PeerRestart {
    #[cfg(test)]
    pub(crate) const fn fresh() -> Self {
        Self {
            restarted: false,
            time: Duration::from_secs(120),
            ipv4_kept: false,
            evpn_kept: false,
        }
    }

    fn from(capability: &GracefulRestart) -> Self {
        let kept = |wanted: AfiSafi| {
            capability
                .families
                .iter()
                .any(|(family, forwarding)| *family == wanted && *forwarding)
        };
        Self {
            restarted: capability.restarted,
            time: Duration::from_secs(u64::from(capability.time)),
            ipv4_kept: kept(AfiSafi::IPV4_UNICAST),
            evpn_kept: kept(AfiSafi::EVPN),
        }
    }

    #[must_use]
    pub const fn kept_forwarding(&self, family: Family) -> bool {
        match family {
            Family::Ipv4 => self.ipv4_kept,
            Family::Evpn => self.evpn_kept,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Agreed {
    pub peer_as: AsNumber,
    pub peer_id: Ipv4Addr,
    pub hold: Duration,
    pub peer_restart: Option<PeerRestart>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ended {
    WeNotified(Notification),
    TheyNotified(Notification),
    Closed,
    Asked,
    Collision,
    CheckFailed,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Step {
    Send(Message),
    Agreed(Agreed),
    Up(Agreed),
    Heard(Heard),
    TreatedAsWithdrawn(String),
    Refresh,
    End(Ended),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Counted {
    Endpoint(Ipv4Net),
    Evpn(EvpnKey),
}

#[derive(Debug)]
enum State {
    OpenSent,
    OpenConfirm(Agreed),
    Established {
        counted: BTreeSet<Counted>,
        peer: AsNumber,
    },
    Ended,
}

#[derive(Debug)]
pub struct Session {
    settings: Settings,
    state: State,
    misshapen: u64,
}

fn misshapen_in(update: &Update) -> u64 {
    let reached = match &update.reach {
        Some(MpReach::Evpn { routes, .. }) => routes.as_slice(),
        _ => &[],
    };
    let unreached = match &update.unreach {
        Some(MpUnreach::Evpn(routes)) => routes.as_slice(),
        _ => &[],
    };
    let count = reached
        .iter()
        .chain(unreached)
        .filter(|route| route.is_misshapen_prefix())
        .count();
    u64::try_from(count).unwrap_or(u64::MAX)
}

fn notify(notification: Notification) -> Vec<Step> {
    vec![
        Step::Send(Message::Notification(notification.clone())),
        Step::End(Ended::WeNotified(notification)),
    ]
}

fn unexpected(state: &State) -> Notification {
    Notification::of(Fault::State(match state {
        State::OpenSent => StateFault::InOpenSent,
        State::OpenConfirm(_) => StateFault::InOpenConfirm,
        State::Established { .. } | State::Ended => StateFault::InEstablished,
    }))
}

fn wanted(own: AsNumber) -> [Capability; 4] {
    [
        Capability::Multiprotocol(AfiSafi::IPV4_UNICAST),
        Capability::Multiprotocol(AfiSafi::EVPN),
        Capability::ExtendedNextHop(vec![NextHopEncoding::IPV4_OVER_IPV6]),
        Capability::FourOctetAs(own.get()),
    ]
}

impl Session {
    #[must_use]
    pub const fn new(settings: Settings) -> Self {
        Self {
            settings,
            state: State::OpenSent,
            misshapen: 0,
        }
    }

    #[must_use]
    pub fn open(&self) -> Message {
        let settings = &self.settings;
        let restarted = matches!(settings.restart, Restart::Restarted(_));
        let kept = settings.restart == Restart::Restarted(Forwarding::Kept);
        let mut capabilities = Vec::from(wanted(settings.as_number));
        capabilities.push(Capability::RouteRefresh);
        capabilities.push(Capability::GracefulRestart(GracefulRestart {
            restarted,
            time: RESTART_TIME,
            families: vec![(AfiSafi::IPV4_UNICAST, kept), (AfiSafi::EVPN, kept)],
        }));
        Message::Open(Open {
            my_as: u16::try_from(settings.as_number.get()).unwrap_or(AS_TRANS),
            hold: settings.hold.get(),
            id: settings.router_id,
            capabilities,
        })
    }

    fn agree(&self, theirs: &Open) -> Result<Agreed, Notification> {
        let refused = |fault: OpenFault| Notification::of(Fault::Open(fault));
        let offers = |wanted: &Capability| {
            match wanted {
            Capability::ExtendedNextHop(encodings) => theirs.capabilities.iter().any(|offered| {
                matches!(offered, Capability::ExtendedNextHop(offered) if encodings.iter().all(|one| offered.contains(one)))
            }),
            Capability::FourOctetAs(_) => theirs
                .capabilities
                .iter()
                .any(|offered| matches!(offered, Capability::FourOctetAs(_))),
            wanted => theirs.capabilities.contains(wanted),
        }
        };
        let missing: Vec<u8> = wanted(self.settings.as_number)
            .iter()
            .filter(|wanted| !offers(wanted))
            .filter_map(|wanted| capability_bytes(wanted).ok())
            .flatten()
            .collect();
        if !missing.is_empty() {
            return Err(Notification {
                fault: Fault::Open(OpenFault::UnsupportedCapability),
                data: missing,
            });
        }
        let number = theirs
            .capabilities
            .iter()
            .find_map(|capability| match capability {
                Capability::FourOctetAs(number) => Some(*number),
                _ => None,
            })
            .unwrap_or(0);
        let two_octet = u16::try_from(number).unwrap_or(AS_TRANS);
        let peer_as = NonZeroU32::new(number)
            .filter(|_| theirs.my_as == two_octet)
            .map(AsNumber::new)
            .ok_or_else(|| refused(OpenFault::BadPeerAs))?;
        if peer_as == self.settings.as_number {
            return Err(refused(OpenFault::BadPeerAs));
        }
        if theirs.id == self.settings.router_id || theirs.id.is_unspecified() {
            return Err(refused(OpenFault::BadIdentifier));
        }
        let hold =
            HoldTime::new(theirs.hold).ok_or_else(|| refused(OpenFault::UnacceptableHold))?;
        let peer_restart = theirs
            .capabilities
            .iter()
            .find_map(|capability| match capability {
                Capability::GracefulRestart(restart) => Some(PeerRestart::from(restart)),
                _ => None,
            });
        Ok(Agreed {
            peer_as,
            peer_id: theirs.id,
            hold: Duration::from_secs(u64::from(hold.min(self.settings.hold).get())),
            peer_restart,
        })
    }

    fn count(&mut self, heard: &Heard) -> Option<Notification> {
        let State::Established { counted, .. } = &mut self.state else {
            return None;
        };
        let Heard::Changes(changes) = heard else {
            return None;
        };
        for change in changes {
            let (key, kept) = match change {
                Change::Endpoint { block, way } => (Counted::Endpoint(*block), way.is_some()),
                Change::Evpn { key, reach } => (Counted::Evpn(*key), reach.is_some()),
            };
            if kept {
                counted.insert(key);
            } else {
                counted.remove(&key);
            }
        }
        (counted.len() > self.settings.most_routes)
            .then(|| Notification::of(Fault::Cease(Cease::MaximumPrefixes)))
    }

    fn heard(&mut self, heard: Heard) -> Vec<Step> {
        match self.count(&heard) {
            Some(notification) => notify(notification),
            None => vec![Step::Heard(heard)],
        }
    }

    fn ended(&mut self, steps: Vec<Step>) -> Vec<Step> {
        if steps.iter().any(|step| matches!(step, Step::End(_))) {
            self.state = State::Ended;
        }
        steps
    }

    /// How many prefix routes of neither length RFC 9136 gives one this session
    /// has passed over.
    #[must_use]
    pub const fn misshapen(&self) -> u64 {
        self.misshapen
    }

    fn passes_over(&mut self, update: &Update) {
        let found = misshapen_in(update);
        if found == 0 {
            return;
        }
        if self.misshapen == 0 {
            tracing::warn!(
                found,
                "a prefix route of neither length RFC 9136 gives one (34 or 58 bytes) is passed over: said once for the session, counted after"
            );
        }
        self.misshapen = self.misshapen.saturating_add(found);
    }

    pub fn received(&mut self, message: Message) -> Vec<Step> {
        let steps = match (&self.state, message) {
            (State::Ended, _) => vec![],
            (_, Message::Notification(notification)) => {
                vec![Step::End(Ended::TheyNotified(notification))]
            }
            (State::OpenSent, Message::Open(theirs)) => match self.agree(&theirs) {
                Ok(agreed) => {
                    self.state = State::OpenConfirm(agreed);
                    vec![Step::Agreed(agreed), Step::Send(Message::KeepAlive)]
                }
                Err(refused) => notify(refused),
            },
            (State::OpenConfirm(agreed), Message::KeepAlive) => {
                let agreed = *agreed;
                self.state = State::Established {
                    counted: BTreeSet::new(),
                    peer: agreed.peer_as,
                };
                vec![Step::Up(agreed)]
            }
            (State::Established { .. }, Message::KeepAlive) => vec![],
            (State::Established { .. }, Message::RouteRefresh(_)) => vec![Step::Refresh],
            (State::Established { peer, .. }, Message::Update(update)) => {
                let heard = hear(&update, *peer);
                self.passes_over(&update);
                self.heard(heard)
            }
            (state, _) => notify(unexpected(state)),
        };
        self.ended(steps)
    }

    pub fn withdrawn(&mut self, update: &Update, why: UpdateFault) -> Vec<Step> {
        let steps = match &self.state {
            State::Ended => vec![],
            State::Established { .. } => {
                self.passes_over(update);
                let mut steps = self.heard(Heard::Changes(withdrawn(update)));
                steps.push(Step::TreatedAsWithdrawn(format!("{why:?}")));
                steps
            }
            state => notify(unexpected(state)),
        };
        self.ended(steps)
    }

    fn refused(&mut self, notification: Notification) -> Vec<Step> {
        self.state = State::Ended;
        notify(notification)
    }

    pub fn hold_expired(&mut self) -> Vec<Step> {
        self.state = State::Ended;
        notify(Notification::of(Fault::HoldTimerExpired))
    }
}

#[must_use]
pub fn keeps_the_one_it_opened(own_id: Ipv4Addr, their_id: Ipv4Addr) -> bool {
    u32::from(own_id) > u32::from(their_id)
}

#[derive(Debug)]
pub enum Command {
    Send(Vec<Message>, Option<oneshot::Sender<()>>),
    Close,
    Collision,
    CheckFailed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Agreed(Agreed),
    Up(Agreed),
    Heard(Heard),
    TreatedAsWithdrawn(String),
    Refresh,
}

struct Frames;

impl Decoder for Frames {
    type Item = Result<Decoded, Notification>;
    type Error = std::io::Error;

    fn decode(&mut self, buffer: &mut BytesMut) -> std::io::Result<Option<Self::Item>> {
        match frame_length(buffer) {
            Ok(None) => Ok(None),
            Ok(Some(length)) => Ok(Some(decode(&buffer.split_to(length)))),
            Err(notification) => {
                buffer.clear();
                Ok(Some(Err(notification)))
            }
        }
    }
}

#[derive(Default)]
struct Outgoing {
    bytes: BytesMut,
    stalled_since: Option<Instant>,
    progress: usize,
    pushed: u64,
    written: u64,
    acks: VecDeque<(u64, oneshot::Sender<()>)>,
}

impl Outgoing {
    fn push(&mut self, message: &Message) {
        let written = match written(message) {
            Ok(written) => written,
            Err(error) => {
                tracing::error!(%error, ?message, "a message the speaker made does not fit the wire: it is not sent");
                return;
            }
        };
        self.pushed += written.len() as u64;
        self.bytes.extend_from_slice(&written);
        self.stalled_since.get_or_insert_with(Instant::now);
    }

    fn ack(&mut self, sent: oneshot::Sender<()>) {
        if self.written == self.pushed {
            let _ = sent.send(());
        } else {
            self.acks.push_back((self.pushed, sent));
        }
    }

    fn wrote(&mut self, count: usize) {
        self.bytes.advance(count);
        self.progress += count;
        self.written += count as u64;
        if self.bytes.is_empty() {
            self.stalled_since = None;
            self.progress = 0;
        } else if self.progress >= LONGEST {
            self.stalled_since = Some(Instant::now());
            self.progress = 0;
        }
        while let Some((at, _)) = self.acks.front()
            && *at <= self.written
        {
            if let Some((_, sent)) = self.acks.pop_front() {
                let _ = sent.send(());
            }
        }
    }

    async fn finish<W: AsyncWrite + Unpin>(mut self, writer: &mut W) {
        let _ = timeout(LAST_WORDS, async {
            while !self.bytes.is_empty() {
                match writer.write(&self.bytes).await {
                    Ok(0) | Err(_) => return,
                    Ok(count) => self.bytes.advance(count),
                }
            }
            let _ = writer.flush().await;
        })
        .await;
    }
}

fn out_of_resources() -> Notification {
    Notification::of(Fault::Cease(Cease::OutOfResources))
}

async fn give_up<W: AsyncWrite + Unpin>(mut out: Outgoing, writer: &mut W) -> Ended {
    let notification = out_of_resources();
    out.bytes.clear();
    out.push(&Message::Notification(notification.clone()));
    out.finish(writer).await;
    Ended::WeNotified(notification)
}

fn closing(command: Option<Command>) -> (Cease, Ended) {
    match command {
        Some(Command::Collision) => (Cease::CollisionResolution, Ended::Collision),
        Some(Command::CheckFailed) => (Cease::BfdDown, Ended::CheckFailed),
        Some(Command::Close | Command::Send(..)) | None => {
            (Cease::AdministrativeShutdown, Ended::Asked)
        }
    }
}

fn read(
    session: &mut Session,
    read: Option<std::io::Result<Result<Decoded, Notification>>>,
) -> Vec<Step> {
    match read {
        Some(Ok(Ok(Decoded::Message(message)))) => session.received(message),
        Some(Ok(Ok(Decoded::Withdrawn { update, why }))) => session.withdrawn(&update, why),
        Some(Ok(Err(notification))) => session.refused(notification),
        Some(Err(_)) | None => vec![Step::End(Ended::Closed)],
    }
}

pub async fn drive<S>(
    io: S,
    mut session: Session,
    mut commands: mpsc::UnboundedReceiver<Command>,
    events: mpsc::Sender<Event>,
) -> Ended
where
    S: AsyncRead + AsyncWrite,
{
    let (reader, mut writer) = tokio::io::split(io);
    let mut reader = FramedRead::new(reader, Frames);
    let mut out = Outgoing::default();
    out.push(&session.open());
    let mut hold = HOLD_BEFORE_OPEN;
    let mut deadline = Instant::now() + hold;
    let mut keepalive_at: Option<Instant> = None;
    let mut waiting: VecDeque<Event> = VecDeque::new();
    let mut waiting_since: Option<Instant> = None;
    loop {
        let reading = waiting.is_empty();
        let taken_by = waiting_since.map(|since| since + hold);
        let write_deadline = out.stalled_since.map(|since| since + hold);
        let steps = tokio::select! {
            biased;
            () = sleep_until(keepalive_at.unwrap_or(deadline)), if keepalive_at.is_some() => {
                keepalive_at = Some(Instant::now() + hold / 3);
                vec![Step::Send(Message::KeepAlive)]
            }
            written = writer.write(&out.bytes), if !out.bytes.is_empty() => match written {
                Ok(0) | Err(_) => return Ended::Closed,
                Ok(count) => {
                    out.wrote(count);
                    vec![]
                }
            },
            frame = reader.next(), if reading => {
                deadline = Instant::now() + hold;
                read(&mut session, frame)
            }
            command = commands.recv() => match command {
                Some(Command::Send(messages, sent)) => {
                    for message in &messages {
                        out.push(message);
                    }
                    if let Some(sent) = sent {
                        out.ack(sent);
                    }
                    vec![]
                }
                other => {
                    let (cease, ended) = closing(other);
                    out.push(&Message::Notification(Notification::of(Fault::Cease(cease))));
                    out.finish(&mut writer).await;
                    return ended;
                }
            },
            permit = events.reserve(), if !reading => {
                let Ok(permit) = permit else {
                    out.finish(&mut writer).await;
                    return Ended::Asked;
                };
                if let Some(event) = waiting.pop_front() {
                    permit.send(event);
                }
                if waiting.is_empty() {
                    waiting_since = None;
                }
                if waiting.is_empty() {
                    deadline = Instant::now() + hold;
                }
                vec![]
            }
            () = sleep_until(taken_by.unwrap_or(deadline)), if taken_by.is_some() => {
                return give_up(out, &mut writer).await;
            }
            () = sleep_until(deadline), if reading => session.hold_expired(),
            () = sleep_until(write_deadline.unwrap_or(deadline)), if write_deadline.is_some() => session.hold_expired(),
        };
        for step in steps {
            match step {
                Step::Send(message) => {
                    out.push(&message);
                }
                Step::Agreed(agreed) => {
                    waiting.push_back(Event::Agreed(agreed));
                    hold = agreed.hold;
                    deadline = Instant::now() + hold;
                    keepalive_at = Some(Instant::now() + hold / 3);
                }
                Step::Up(agreed) => waiting.push_back(Event::Up(agreed)),
                Step::Heard(heard) => waiting.push_back(Event::Heard(heard)),
                Step::TreatedAsWithdrawn(why) => waiting.push_back(Event::TreatedAsWithdrawn(why)),
                Step::Refresh => waiting.push_back(Event::Refresh),
                Step::End(ended) => {
                    out.finish(&mut writer).await;
                    return ended;
                }
            }
        }
        if !waiting.is_empty() && waiting_since.is_none() {
            waiting_since = Some(Instant::now());
        }
        if out.bytes.len() > MOST_WAITING {
            return give_up(out, &mut writer).await;
        }
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
