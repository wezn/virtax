use std::net::Ipv6Addr;

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::time::timeout;

use super::*;
use crate::codec::encoded;
use crate::codec::{HeaderFault, RouteRefresh};
use crate::config::EndpointAddress;
use crate::wire::{Family, Own, RouterAddress, Way, announce_endpoint, end_of_rib};

fn number(n: u32) -> AsNumber {
    AsNumber::new(NonZeroU32::new(n).expect("not zero"))
}

fn hold(seconds: u16) -> HoldTime {
    HoldTime::new(seconds).expect("a hold time")
}

fn settings() -> Settings {
    Settings {
        as_number: number(65012),
        router_id: Ipv4Addr::new(10, 255, 0, 12),
        hold: hold(9),
        restart: Restart::Fresh,
        most_routes: 3,
    }
}

const LEAF_ID: Ipv4Addr = Ipv4Addr::new(10, 255, 1, 1);

fn leaf_capabilities(asn: u32) -> Vec<Capability> {
    let Message::Open(open) = Session::new(Settings {
        as_number: number(asn),
        ..settings()
    })
    .open() else {
        panic!("an OPEN")
    };
    open.capabilities
}

fn open_of(my_as: u16, hold: u16, capabilities: Vec<Capability>) -> Message {
    Message::Open(Open {
        my_as,
        hold,
        id: LEAF_ID,
        capabilities,
    })
}

fn leaf_open(asn: u32, hold: u16) -> Message {
    open_of(
        u16::try_from(asn).unwrap_or(AS_TRANS),
        hold,
        leaf_capabilities(asn),
    )
}

fn leaf_own(n: u8) -> Own {
    Own {
        as_number: number(65201),
        endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 0, n)).expect("an endpoint"),
        router: RouterAddress::new([2, 0, 0, 0, 0, n]),
    }
}

fn next_hop() -> Ipv6Addr {
    "fe80::1".parse().expect("an address")
}

struct Leaf<S = DuplexStream> {
    io: S,
    buffer: BytesMut,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Leaf<S> {
    async fn send(&mut self, message: Message) {
        self.send_bytes(&encoded(&message)).await;
    }

    async fn send_bytes(&mut self, bytes: &[u8]) {
        self.io.write_all(bytes).await.expect("sent");
    }

    async fn next(&mut self) -> Option<Message> {
        loop {
            if let Some(length) = frame_length(&self.buffer).expect("a header") {
                let frame = self.buffer.split_to(length);
                let Ok(Decoded::Message(message)) = decode(&frame) else {
                    panic!("unreadable")
                };
                return Some(message);
            }
            let mut chunk = [0u8; 4096];
            let read = self.io.read(&mut chunk).await.expect("read");
            if read == 0 {
                return None;
            }
            self.buffer.extend_from_slice(&chunk[..read]);
        }
    }

    async fn next_but_keepalives(&mut self) -> Option<Message> {
        loop {
            match self.next().await {
                Some(Message::KeepAlive) => {}
                other => return other,
            }
        }
    }
}

struct Speaker {
    commands: mpsc::UnboundedSender<Command>,
    events: mpsc::Receiver<Event>,
    ended: tokio::task::JoinHandle<Ended>,
}

fn start_on<S>(settings: Settings, ours: S, theirs: S) -> (Speaker, Leaf<S>)
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (commands, commands_in) = mpsc::unbounded_channel();
    let (events_out, events) = mpsc::channel(16);
    let ended = tokio::spawn(drive(ours, Session::new(settings), commands_in, events_out));
    (
        Speaker {
            commands,
            events,
            ended,
        },
        Leaf {
            io: theirs,
            buffer: BytesMut::new(),
        },
    )
}

fn start_with(settings: Settings, carried: usize) -> (Speaker, Leaf) {
    let (ours, theirs) = tokio::io::duplex(carried);
    start_on(settings, ours, theirs)
}

fn start(settings: Settings) -> (Speaker, Leaf) {
    start_with(settings, 1 << 16)
}

async fn opened<S: AsyncRead + AsyncWrite + Unpin>(leaf: &mut Leaf<S>) {
    let Some(Message::Open(_)) = leaf.next().await else {
        panic!("an OPEN first")
    };
}

async fn establish_on<S: AsyncRead + AsyncWrite + Unpin>(
    mut speaker: Speaker,
    mut leaf: Leaf<S>,
) -> (Speaker, Leaf<S>, Agreed) {
    opened(&mut leaf).await;
    leaf.send(leaf_open(65201, 3)).await;
    assert_eq!(leaf.next().await, Some(Message::KeepAlive));
    leaf.send(Message::KeepAlive).await;
    let Some(Event::Agreed(agreed)) = speaker.events.recv().await else {
        panic!("agreed first, for collisions")
    };
    assert_eq!(agreed.peer_id, LEAF_ID);
    let Some(Event::Up(up)) = speaker.events.recv().await else {
        panic!("up")
    };
    assert_eq!(up, agreed);
    (speaker, leaf, agreed)
}

async fn establish(settings: Settings) -> (Speaker, Leaf, Agreed) {
    let (speaker, leaf) = start(settings);
    establish_on(speaker, leaf).await
}

async fn refused(leaf: &mut Leaf, speaker: Speaker) -> Notification {
    let Some(Message::Notification(notification)) = leaf.next_but_keepalives().await else {
        panic!("a NOTIFICATION")
    };
    assert_eq!(
        speaker.ended.await.expect("ended"),
        Ended::WeNotified(notification.clone())
    );
    notification
}

fn restart_bits(restart: Restart) -> (bool, Vec<bool>) {
    let Message::Open(open) = Session::new(Settings {
        restart,
        ..settings()
    })
    .open() else {
        panic!("an OPEN")
    };
    let said = open
        .capabilities
        .iter()
        .find_map(|capability| match capability {
            Capability::GracefulRestart(restart) => Some(restart),
            _ => None,
        })
        .expect("graceful restart said");
    assert_eq!(said.time, 120);
    (
        said.restarted,
        said.families
            .iter()
            .map(|(_, forwarding)| *forwarding)
            .collect(),
    )
}

#[test]
fn the_restart_bits_say_only_what_is_true() {
    assert_eq!(restart_bits(Restart::Fresh), (false, vec![false, false]));
    assert_eq!(
        restart_bits(Restart::Restarted(Forwarding::Lost)),
        (true, vec![false, false])
    );
    assert_eq!(
        restart_bits(Restart::Restarted(Forwarding::Kept)),
        (true, vec![true, true])
    );
}

#[test]
fn our_own_open_offers_all_that_is_asked_of_a_peer() {
    let Message::Open(ours) = Session::new(settings()).open() else {
        panic!("an OPEN")
    };
    assert_eq!(ours.hold, 9);
    let probe = Session::new(Settings {
        as_number: number(65100),
        router_id: Ipv4Addr::new(1, 1, 1, 1),
        ..settings()
    });
    assert!(probe.agree(&ours).is_ok());
}

#[test]
fn a_hold_time_under_three_seconds_is_not_one() {
    assert_eq!(HoldTime::new(0), None);
    assert_eq!(HoldTime::new(1), None);
    assert_eq!(HoldTime::new(2), None);
    assert_eq!(HoldTime::new(3).map(HoldTime::get), Some(3));
}

#[tokio::test]
async fn a_session_comes_up_with_the_shorter_hold_and_hears_routes() {
    let (mut speaker, mut leaf, agreed) = establish(settings()).await;
    assert_eq!(agreed.peer_as, number(65201));
    assert_eq!(agreed.hold, Duration::from_secs(3));
    let restart = agreed.peer_restart.expect("the peer's restart said");
    assert!(!restart.restarted);
    assert_eq!(restart.time, Duration::from_secs(120));
    assert!(!restart.kept_forwarding(Family::Evpn));
    leaf.send(announce_endpoint(leaf_own(1), next_hop())).await;
    let Some(Event::Heard(Heard::Changes(changes))) = speaker.events.recv().await else {
        panic!("heard")
    };
    assert_eq!(
        changes,
        [Change::Endpoint {
            block: "10.255.0.1/32".parse().expect("a block"),
            way: Some(Way {
                next_hop: next_hop(),
                path_length: 1
            })
        }]
    );
    leaf.send(end_of_rib(Family::Ipv4)).await;
    leaf.send(end_of_rib(Family::Evpn)).await;
    assert_eq!(
        speaker.events.recv().await,
        Some(Event::Heard(Heard::EndOfRib(Family::Ipv4)))
    );
    assert_eq!(
        speaker.events.recv().await,
        Some(Event::Heard(Heard::EndOfRib(Family::Evpn)))
    );
    speaker
        .commands
        .send(Command::Send(vec![end_of_rib(Family::Evpn)], None))
        .expect("sent");
    assert_eq!(
        leaf.next_but_keepalives().await,
        Some(end_of_rib(Family::Evpn))
    );
}

#[tokio::test]
async fn the_peers_restart_is_said_with_what_it_kept() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    let Message::Open(theirs) = Session::new(Settings {
        as_number: number(65201),
        router_id: LEAF_ID,
        restart: Restart::Restarted(Forwarding::Kept),
        ..settings()
    })
    .open() else {
        panic!("an OPEN")
    };
    leaf.send(Message::Open(theirs)).await;
    leaf.send(Message::KeepAlive).await;
    let mut speaker = speaker;
    let Some(Event::Agreed(_)) = speaker.events.recv().await else {
        panic!("agreed")
    };
    let Some(Event::Up(agreed)) = speaker.events.recv().await else {
        panic!("up")
    };
    let restart = agreed.peer_restart.expect("said");
    assert!(restart.restarted);
    assert!(restart.kept_forwarding(Family::Ipv4) && restart.kept_forwarding(Family::Evpn));
}

#[tokio::test]
async fn a_message_split_across_reads_is_read_whole() {
    let (mut speaker, mut leaf, _) = establish(settings()).await;
    let bytes = encoded(&announce_endpoint(leaf_own(1), next_hop()));
    leaf.send_bytes(&bytes[..10]).await;
    tokio::task::yield_now().await;
    leaf.send_bytes(&bytes[10..30]).await;
    tokio::task::yield_now().await;
    leaf.send_bytes(&bytes[30..]).await;
    assert!(matches!(
        speaker.events.recv().await,
        Some(Event::Heard(Heard::Changes(_)))
    ));
}

#[tokio::test]
async fn a_message_longer_than_four_kilobytes_is_refused_for_its_length() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    let mut header = vec![0xff; 16];
    header.extend_from_slice(&5000u16.to_be_bytes());
    header.push(2);
    leaf.send_bytes(&header).await;
    assert_eq!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Header(HeaderFault::BadLength),
            data: 5000u16.to_be_bytes().to_vec()
        }
    );
}

#[tokio::test]
async fn a_malformed_attribute_withdraws_the_routes_of_its_update_and_the_session_stays() {
    let (mut speaker, mut leaf, _) = establish(settings()).await;
    leaf.send(announce_endpoint(leaf_own(1), next_hop())).await;
    let Some(Event::Heard(Heard::Changes(_))) = speaker.events.recv().await else {
        panic!("heard")
    };
    let mut bytes = encoded(&announce_endpoint(leaf_own(1), next_hop()));
    assert_eq!(
        (bytes[24], bytes[25]),
        (1, 1),
        "ORIGIN first, one byte long"
    );
    bytes[26] = 7;
    leaf.send_bytes(&bytes).await;
    assert_eq!(
        speaker.events.recv().await,
        Some(Event::Heard(Heard::Changes(vec![Change::Endpoint {
            block: "10.255.0.1/32".parse().expect("a block"),
            way: None,
        }])))
    );
    assert!(matches!(
        speaker.events.recv().await,
        Some(Event::TreatedAsWithdrawn(_))
    ));
    speaker
        .commands
        .send(Command::Send(vec![end_of_rib(Family::Ipv4)], None))
        .expect("sent");
    assert_eq!(
        leaf.next_but_keepalives().await,
        Some(end_of_rib(Family::Ipv4))
    );
}

#[tokio::test]
async fn an_update_whose_routes_cannot_be_found_ends_the_session() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    let mut bytes = encoded(&announce_endpoint(leaf_own(1), next_hop()));
    bytes[21..23].copy_from_slice(&0x0fffu16.to_be_bytes());
    leaf.send_bytes(&bytes).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Update(_),
            ..
        }
    ));
}

#[tokio::test]
async fn a_route_refresh_asks_for_everything_again() {
    let (mut speaker, mut leaf, _) = establish(settings()).await;
    leaf.send(Message::RouteRefresh(RouteRefresh {
        family: AfiSafi::EVPN,
        subtype: 0,
    }))
    .await;
    assert_eq!(speaker.events.recv().await, Some(Event::Refresh));
}

#[tokio::test]
async fn a_peer_of_our_own_number_is_refused() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(leaf_open(65012, 9)).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Open(OpenFault::BadPeerAs),
            ..
        }
    ));
}

#[tokio::test]
async fn a_peer_whose_two_numbers_disagree_is_refused() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(open_of(65202, 9, leaf_capabilities(65201))).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Open(OpenFault::BadPeerAs),
            ..
        }
    ));
}

#[tokio::test]
async fn a_peer_with_a_four_octet_number_says_as_trans_in_the_two_octet_field() {
    let (mut speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(open_of(AS_TRANS, 9, leaf_capabilities(4_200_000_001)))
        .await;
    assert_eq!(leaf.next().await, Some(Message::KeepAlive));
    leaf.send(Message::KeepAlive).await;
    let Some(Event::Agreed(_)) = speaker.events.recv().await else {
        panic!("agreed")
    };
    let Some(Event::Up(agreed)) = speaker.events.recv().await else {
        panic!("up")
    };
    assert_eq!(agreed.peer_as, number(4_200_000_001));
}

#[tokio::test]
async fn a_peer_without_four_octet_numbers_is_refused_and_told_so() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    let without: Vec<Capability> = leaf_capabilities(65201)
        .into_iter()
        .filter(|capability| !matches!(capability, Capability::FourOctetAs(_)))
        .collect();
    leaf.send(open_of(65201, 9, without)).await;
    let Notification {
        fault: Fault::Open(OpenFault::UnsupportedCapability),
        data: value,
    } = refused(&mut leaf, speaker).await
    else {
        panic!("refused for what it lacks")
    };
    assert_eq!(&value[..], &[65, 4, 0, 0, 0xfd, 0xf4]);
}

#[tokio::test]
async fn a_peer_without_evpn_is_refused_and_told_all_it_lacks() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(open_of(65201, 9, vec![])).await;
    let Notification {
        fault: Fault::Open(OpenFault::UnsupportedCapability),
        data: value,
    } = refused(&mut leaf, speaker).await
    else {
        panic!("refused for what it lacks")
    };
    assert_eq!(value.len(), 6 + 6 + 8 + 6);
}

#[tokio::test]
async fn a_peer_asking_for_no_hold_time_is_refused() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(leaf_open(65201, 0)).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Open(OpenFault::UnacceptableHold),
            ..
        }
    ));
}

#[tokio::test]
async fn a_keepalive_before_the_open_is_refused() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(Message::KeepAlive).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::State(StateFault::InOpenSent),
            ..
        }
    ));
}

#[tokio::test]
async fn an_update_before_the_open_is_refused() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(end_of_rib(Family::Ipv4)).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::State(StateFault::InOpenSent),
            ..
        }
    ));
}

#[tokio::test]
async fn a_notification_before_the_open_ends_the_session() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    let notification = Notification::of(Fault::Cease(Cease::AdministrativeReset));
    leaf.send(Message::Notification(notification.clone())).await;
    assert_eq!(
        speaker.ended.await.expect("ended"),
        Ended::TheyNotified(notification)
    );
}

#[tokio::test]
async fn a_second_open_is_refused_before_and_after_the_session_is_up() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(leaf_open(65201, 3)).await;
    assert_eq!(leaf.next().await, Some(Message::KeepAlive));
    leaf.send(leaf_open(65201, 3)).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::State(StateFault::InOpenConfirm),
            ..
        }
    ));
    let (speaker, mut leaf, _) = establish(settings()).await;
    leaf.send(leaf_open(65201, 3)).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::State(StateFault::InEstablished),
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn the_agreed_hold_time_runs_from_the_open_on() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    let began = Instant::now();
    leaf.send(leaf_open(65201, 3)).await;
    let mut keepalives = 0;
    loop {
        match leaf.next().await {
            Some(Message::KeepAlive) => keepalives += 1,
            Some(Message::Notification(Notification {
                fault: Fault::HoldTimerExpired,
                ..
            })) => {
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(keepalives >= 2, "keepalives in OpenConfirm: {keepalives}");
    assert!(began.elapsed() < Duration::from_secs(5));
    assert!(matches!(
        speaker.ended.await.expect("ended"),
        Ended::WeNotified(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_silent_peer_ends_the_session_when_the_hold_time_runs_out() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    let mut keepalives = 0;
    while let Some(message) = leaf.next().await {
        match message {
            Message::KeepAlive => keepalives += 1,
            Message::Notification(Notification {
                fault: Fault::HoldTimerExpired,
                ..
            }) => break,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(
        keepalives >= 2,
        "keepalives every third of the hold time: {keepalives}"
    );
    assert!(matches!(
        speaker.ended.await.expect("ended"),
        Ended::WeNotified(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_keepalive_read_late_by_a_starved_task_still_counts() {
    let (ours, theirs) = tokio::net::UnixStream::pair().expect("a pair");
    let (speaker, leaf) = start_on(settings(), ours, theirs);
    let (speaker, mut leaf, _) = establish_on(speaker, leaf).await;
    leaf.send(Message::KeepAlive).await;
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(leaf.next().await, Some(Message::KeepAlive));
    assert!(!speaker.ended.is_finished());
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_stops_reading_ends_the_session_within_the_hold_time() {
    let (speaker, leaf) = start_with(settings(), 4096);
    let (speaker, leaf, _) = establish_on(speaker, leaf).await;
    let (_reading, mut writing) = tokio::io::split(leaf.io);
    let alive = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if writing
                .write_all(&encoded(&Message::KeepAlive))
                .await
                .is_err()
            {
                return;
            }
        }
    });
    let many = (0..2000u16)
        .map(|n| {
            let [high, low] = n.to_be_bytes();
            announce_endpoint(
                Own {
                    endpoint: EndpointAddress::new(Ipv4Addr::new(10, 254, high, low))
                        .expect("an endpoint"),
                    ..leaf_own(1)
                },
                next_hop(),
            )
        })
        .collect();
    let began = Instant::now();
    speaker
        .commands
        .send(Command::Send(many, None))
        .expect("sent");
    let ended = timeout(Duration::from_secs(30), speaker.ended)
        .await
        .expect("ended within the hold time")
        .expect("ended");
    assert!(matches!(
        ended,
        Ended::WeNotified(Notification {
            fault: Fault::HoldTimerExpired,
            ..
        })
    ));
    assert!(began.elapsed() < Duration::from_secs(6));
    alive.abort();
}

#[tokio::test]
async fn more_routes_than_allowed_end_the_session() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    for n in 1..=4u8 {
        leaf.send(announce_endpoint(leaf_own(n), next_hop())).await;
    }
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Cease(Cease::MaximumPrefixes),
            ..
        }
    ));
}

#[tokio::test]
async fn a_notification_from_the_peer_ends_the_session() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    let notification = Notification::of(Fault::Cease(Cease::AdministrativeReset));
    leaf.send(Message::Notification(notification.clone())).await;
    assert_eq!(
        speaker.ended.await.expect("ended"),
        Ended::TheyNotified(notification)
    );
}

#[tokio::test]
async fn closing_says_so_to_the_peer() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    speaker.commands.send(Command::Close).expect("sent");
    assert!(matches!(
        leaf.next_but_keepalives().await,
        Some(Message::Notification(Notification {
            fault: Fault::Cease(Cease::AdministrativeShutdown),
            ..
        }))
    ));
    assert_eq!(speaker.ended.await.expect("ended"), Ended::Asked);
}

#[test]
fn of_two_connections_the_one_opened_by_the_higher_identifier_stays() {
    assert!(keeps_the_one_it_opened(
        Ipv4Addr::new(10, 255, 0, 12),
        Ipv4Addr::new(10, 255, 0, 1)
    ));
    assert!(!keeps_the_one_it_opened(
        Ipv4Addr::new(10, 255, 0, 1),
        Ipv4Addr::new(10, 255, 0, 12)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_reads_a_few_bytes_at_a_time_still_meets_the_hold_time() {
    let (speaker, leaf) = start_with(settings(), 4096);
    let (speaker, leaf, _) = establish_on(speaker, leaf).await;
    let (mut reading, mut writing) = tokio::io::split(leaf.io);
    let trickle = tokio::spawn(async move {
        let mut few = [0u8; 16];
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if reading.read(&mut few).await.unwrap_or(0) == 0
                || writing
                    .write_all(&encoded(&Message::KeepAlive))
                    .await
                    .is_err()
            {
                return;
            }
        }
    });
    let many: Vec<Message> = (0..2000).map(|_| end_of_rib(Family::Evpn)).collect();
    speaker
        .commands
        .send(Command::Send(many, None))
        .expect("sent");
    let ended = timeout(Duration::from_secs(60), speaker.ended)
        .await
        .expect("ended")
        .expect("ended");
    assert!(matches!(
        ended,
        Ended::WeNotified(Notification {
            fault: Fault::HoldTimerExpired,
            ..
        })
    ));
    trickle.abort();
}

#[tokio::test]
async fn more_waiting_to_be_sent_than_a_session_may_hold_ends_it() {
    let (speaker, leaf) = start_with(settings(), 4096);
    let (speaker, _leaf, _) = establish_on(speaker, leaf).await;
    let flood: Vec<Message> = (0..300_000).map(|_| end_of_rib(Family::Evpn)).collect();
    speaker
        .commands
        .send(Command::Send(flood, None))
        .expect("sent");
    assert_eq!(
        speaker.ended.await.expect("ended"),
        Ended::WeNotified(Notification::of(Fault::Cease(Cease::OutOfResources)))
    );
}

#[tokio::test(start_paused = true)]
async fn events_nobody_takes_for_the_hold_time_end_the_session() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    for _ in 0..40 {
        leaf.send(Message::RouteRefresh(RouteRefresh {
            family: AfiSafi::EVPN,
            subtype: 0,
        }))
        .await;
    }
    let ended = timeout(Duration::from_secs(30), speaker.ended)
        .await
        .expect("ended")
        .expect("ended");
    assert_eq!(
        ended,
        Ended::WeNotified(Notification::of(Fault::Cease(Cease::OutOfResources)))
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_consumer_keeps_the_session_and_one_that_stops_ends_it_within_one_hold() {
    let (mut speaker, leaf, _) = establish(settings()).await;
    let (_reading, mut writing) = tokio::io::split(leaf.io);
    let refresh = encoded(&Message::RouteRefresh(RouteRefresh {
        family: AfiSafi::EVPN,
        subtype: 0,
    }));
    let talking = tokio::spawn(async move {
        loop {
            if writing.write_all(&refresh).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let _ = speaker.events.try_recv();
        assert!(!speaker.ended.is_finished(), "taken every 2 s: kept");
    }
    let stopped = Instant::now();
    let ended = timeout(Duration::from_secs(30), &mut speaker.ended)
        .await
        .expect("ended")
        .expect("ended");
    assert_eq!(
        ended,
        Ended::WeNotified(Notification::of(Fault::Cease(Cease::OutOfResources)))
    );
    assert!(
        stopped.elapsed() <= Duration::from_secs(4),
        "within one hold of 3 s from the pause: {:?}",
        stopped.elapsed()
    );
    talking.abort();
}

#[tokio::test]
async fn a_header_fault_in_an_update_resets_the_session() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    let mut bytes = encoded(&end_of_rib(Family::Ipv4));
    bytes[0] = 0;
    leaf.send_bytes(&bytes).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Header(_),
            ..
        }
    ));
}

#[tokio::test]
async fn an_update_with_two_mp_reach_attributes_resets_the_session() {
    let (speaker, mut leaf, _) = establish(settings()).await;
    let bytes = encoded(&announce_endpoint(leaf_own(1), next_hop()));
    let attributes_at = 23;
    let length = usize::from(u16::from_be_bytes([bytes[21], bytes[22]]));
    let attributes = &bytes[attributes_at..attributes_at + length];
    let mut at = 0;
    let mut reach = None;
    while at < attributes.len() {
        let (flags, kind) = (attributes[at], attributes[at + 1]);
        let (value, start) = if flags & 0x10 == 0 {
            (usize::from(attributes[at + 2]), at + 3)
        } else {
            (
                usize::from(u16::from_be_bytes([attributes[at + 2], attributes[at + 3]])),
                at + 4,
            )
        };
        if kind == 14 {
            reach = Some(attributes[at..start + value].to_vec());
        }
        at = start + value;
    }
    let reach = reach.expect("an MP_REACH");
    let mut twice = bytes[..attributes_at + length].to_vec();
    twice.extend_from_slice(&reach);
    let attributes_length = u16::try_from(length + reach.len()).expect("short");
    twice[21..23].copy_from_slice(&attributes_length.to_be_bytes());
    let total = u16::try_from(twice.len()).expect("short");
    twice[16..18].copy_from_slice(&total.to_be_bytes());
    leaf.send_bytes(&twice).await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Update(_),
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn a_send_is_acknowledged_once_written_and_not_before() {
    let (speaker, leaf) = start_with(settings(), 4096);
    let (speaker, mut leaf, _) = establish_on(speaker, leaf).await;
    let (sent, mut acknowledged) = oneshot::channel();
    speaker
        .commands
        .send(Command::Send(vec![end_of_rib(Family::Evpn)], Some(sent)))
        .expect("sent");
    assert_eq!(
        leaf.next_but_keepalives().await,
        Some(end_of_rib(Family::Evpn))
    );
    assert_eq!(acknowledged.try_recv(), Ok(()));
    let many: Vec<Message> = (0..200).map(|_| end_of_rib(Family::Evpn)).collect();
    let (sent, mut acknowledged) = oneshot::channel();
    speaker
        .commands
        .send(Command::Send(many, Some(sent)))
        .expect("sent");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        acknowledged.try_recv().is_err(),
        "not acknowledged while the peer reads nothing"
    );
}

#[tokio::test]
async fn an_open_with_our_own_identifier_is_refused() {
    let (speaker, mut leaf) = start(settings());
    opened(&mut leaf).await;
    leaf.send(Message::Open(Open {
        my_as: 65201,
        hold: 9,
        id: settings().router_id,
        capabilities: leaf_capabilities(65201),
    }))
    .await;
    assert!(matches!(
        refused(&mut leaf, speaker).await,
        Notification {
            fault: Fault::Open(OpenFault::BadIdentifier),
            ..
        }
    ));
}

fn misshapen_update(count: usize) -> Message {
    Message::Update(Update {
        withdrawn: Vec::new(),
        origin: None,
        path: None,
        reach: None,
        unreach: Some(crate::codec::MpUnreach::Evpn(
            (0..count)
                .map(|_| crate::codec::EvpnRoute::Other {
                    kind: 5,
                    value: vec![0; 40],
                })
                .collect(),
        )),
        communities: Vec::new(),
        announced: Vec::new(),
    })
}

#[test]
fn a_prefix_route_of_another_length_is_counted_for_the_session() {
    let mut session = Session::new(settings());
    session.received(leaf_open(65201, 9));
    session.received(Message::KeepAlive);
    assert!(matches!(session.state, State::Established { .. }));
    session.received(misshapen_update(2));
    assert_eq!(session.misshapen(), 2);
    session.received(misshapen_update(1));
    assert_eq!(session.misshapen(), 3, "counted after being said once");
    assert_eq!(
        Session::new(settings()).misshapen(),
        0,
        "a new session counts anew"
    );
}

fn roomy() -> Settings {
    Settings {
        most_routes: 100_000,
        ..settings()
    }
}

async fn events_of(chunks: &[&[u8]]) -> Vec<Event> {
    let (mut speaker, mut leaf) = start(roomy());
    for chunk in chunks {
        if leaf.io.write_all(chunk).await.is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let mut events = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(50), speaker.events.recv()).await
    {
        events.push(event);
    }
    drop(leaf);
    let _ = speaker
        .ended
        .await
        .expect("the session's task did not panic");
    events
}

#[tokio::test(start_paused = true)]
async fn a_byte_stream_cut_at_any_place_is_heard_as_the_whole() {
    let mut stream = encoded(&leaf_open(65201, 9));
    stream.extend(encoded(&Message::KeepAlive));
    for update in crate::codec::tests::updates().iter().take(3) {
        stream.extend(update);
    }
    let whole = events_of(&[&stream]).await;
    assert!(
        whole.iter().any(|event| matches!(event, Event::Up(_)))
            && whole.iter().any(|event| matches!(event, Event::Heard(_))),
        "up, and something heard: {whole:?}"
    );
    for cut in 1..stream.len() {
        let (first, second) = stream.split_at(cut);
        assert_eq!(events_of(&[first, second]).await, whole, "cut at {cut}");
    }
    let bytes: Vec<&[u8]> = stream.chunks(1).collect();
    assert_eq!(events_of(&bytes).await, whole, "a byte at a time");
}

#[tokio::test(start_paused = true)]
async fn mutated_messages_after_the_open_never_panic_the_session() {
    use crate::codec::tests::{Seeded, mutated, others, updates};
    let mut sources = updates();
    sources.extend(others());
    let mut seeded = Seeded(0x0c07_5eed_1e55);
    let mut opening = encoded(&leaf_open(65201, 9));
    opening.extend(encoded(&Message::KeepAlive));
    for _ in 0..300 {
        let source = &sources[seeded.below(sources.len())];
        let wire = mutated(&mut seeded, source);
        let cut = seeded.below(wire.len() + 1);
        let (first, second) = wire.split_at(cut);
        events_of(&[&opening, first, second]).await;
    }
}
