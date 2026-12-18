use super::*;

fn bfd(mine: u32) -> Bfd {
    Bfd::new(NonZeroU32::new(mine).expect("not zero"))
}

fn talk(a: &mut Bfd, b: &mut Bfd, now: Instant) -> (Option<Change>, Option<Change>) {
    let to_b = a.packet();
    let b_change = b.received(&to_b, now);
    let to_a = b.packet();
    let a_change = a.received(&to_a, now);
    (a_change, b_change)
}

#[test]
fn two_ends_come_up_through_init() {
    let now = Instant::now();
    let (mut a, mut b) = (bfd(1), bfd(2));
    let mut ups = (0, 0);
    for _ in 0..3 {
        let (a_change, b_change) = talk(&mut a, &mut b, now);
        ups.0 += usize::from(a_change == Some(Change::Up));
        ups.1 += usize::from(b_change == Some(Change::Up));
    }
    assert_eq!((a.state(), b.state()), (State::Up, State::Up));
    assert_eq!(ups, (1, 1), "each says up once");
}

#[test]
fn a_peer_that_says_up_does_not_bring_a_down_end_up() {
    let now = Instant::now();
    let mut bfd = bfd(1);
    let peer = Packet {
        diagnostic: 0,
        state: State::Up,
        poll: false,
        fin: false,
        demand: false,
        multiplier: 3,
        mine: 9,
        yours: 1,
        min_tx: FAST,
        min_rx: FAST,
    };
    assert_eq!(bfd.received(&peer, now), None);
    assert_eq!(bfd.state(), State::Down);
}

fn up_pair(now: Instant) -> (Bfd, Bfd) {
    let (mut a, mut b) = (bfd(1), bfd(2));
    for _ in 0..3 {
        talk(&mut a, &mut b, now);
    }
    (a, b)
}

#[test]
fn a_link_that_passes_nothing_is_down_after_the_detection_time() {
    let now = Instant::now();
    let (mut a, mut b) = up_pair(now);
    for _ in 0..3 {
        talk(&mut a, &mut b, now);
    }
    assert_eq!(
        a.detection(),
        Duration::from_millis(900),
        "300 ms x 3 once both are fast"
    );
    assert_eq!(a.expired(now + Duration::from_millis(899)), None);
    assert_eq!(
        a.expired(now + Duration::from_millis(900)),
        Some(Change::Down(Why::DetectionTimeExpired))
    );
    assert_eq!(a.packet().diagnostic, 1, "detection time expired");
    assert_eq!(a.deadline(), None);
}

#[test]
fn a_peer_that_says_down_takes_the_session_down() {
    let now = Instant::now();
    let (mut a, mut b) = up_pair(now);
    let mut down = b.packet();
    down.state = State::Down;
    assert_eq!(
        a.received(&down, now),
        Some(Change::Down(Why::NeighborSignaledDown))
    );
    assert_eq!(a.packet().diagnostic, 3, "neighbor signaled down");
}

#[test]
fn coming_up_polls_for_the_faster_rate_and_a_poll_is_answered_with_final() {
    let now = Instant::now();
    let (mut a, mut b) = (bfd(1), bfd(2));
    while talk(&mut a, &mut b, now).0 != Some(Change::Up) {}
    let from_a = a.packet();
    assert!(from_a.poll, "up: the faster rate is polled for");
    assert_eq!(from_a.min_tx, FAST);
    b.received(&from_a, now);
    assert!(b.must_answer());
    let from_b = b.packet();
    assert!(from_b.fin, "answered with final");
    a.received(&from_b, now);
    assert!(!a.packet().poll, "the poll ends with the final");
}

#[test]
fn the_rate_is_the_slower_of_ours_and_what_the_peer_can_take() {
    let now = Instant::now();
    let mut bfd = bfd(1);
    assert_eq!(bfd.interval(), Some(SLOW), "one a second while not up");
    let peer = Packet {
        diagnostic: 0,
        state: State::Down,
        poll: false,
        fin: false,
        demand: false,
        multiplier: 5,
        mine: 9,
        yours: 0,
        min_tx: Duration::from_millis(500),
        min_rx: Duration::from_secs(2),
    };
    bfd.received(&peer, now);
    assert_eq!(bfd.interval(), Some(Duration::from_secs(2)));
    assert_eq!(bfd.detection(), Duration::from_millis(2500));
}

#[test]
fn a_packet_is_read_back_as_written_and_a_wrong_one_is_not_read() {
    let packet = bfd(7).packet();
    assert_eq!(Packet::read(&packet.write()), Some(packet));
    let mut wrong = packet.write();
    wrong[0] = 2 << 5;
    assert_eq!(Packet::read(&wrong), None, "another version");
    let mut wrong = packet.write();
    wrong[2] = 0;
    assert_eq!(Packet::read(&wrong), None, "a multiplier of 0");
    assert_eq!(Packet::read(&packet.write()[..20]), None, "too short");
}

#[test]
fn a_packet_for_another_session_is_passed_over() {
    let now = Instant::now();
    let (mut a, mut b) = up_pair(now);
    let mut other = b.packet();
    other.yours = 77;
    other.state = State::Down;
    assert_eq!(a.received(&other, now), None);
    assert_eq!(a.state(), State::Up);
}

fn peer(state: State, yours: u32) -> Packet {
    Packet {
        diagnostic: 0,
        state,
        poll: false,
        fin: false,
        demand: false,
        multiplier: 3,
        mine: 9,
        yours,
        min_tx: FAST,
        min_rx: FAST,
    }
}

#[test]
fn each_flag_is_read_for_what_it_is() {
    let written = bfd(7).packet().write();
    let with = |bit: u8| {
        let mut bytes = written;
        bytes[1] |= bit;
        Packet::read(&bytes)
    };
    assert!(
        with(0x08).is_some(),
        "C: the peer's BFD does not share fate with its control plane"
    );
    assert_eq!(with(0x04), None, "A: no authentication is used");
    assert!(
        with(0x02).is_some_and(|packet| packet.demand),
        "D: the peer asks for demand mode"
    );
    assert_eq!(with(0x01), None, "M: reserved for multipoint");
    assert!(with(0x20).is_some_and(|packet| packet.poll && !packet.fin));
    assert!(with(0x10).is_some_and(|packet| packet.fin && !packet.poll));
}

#[test]
fn a_packet_shorter_than_its_length_or_than_24_bytes_is_not_read() {
    let written = bfd(7).packet().write();
    let mut short = written;
    short[3] = 23;
    assert_eq!(Packet::read(&short), None, "a length under 24");
    let mut long = written;
    long[3] = 25;
    assert_eq!(Packet::read(&long), None, "a length past the bytes");
    let mut padded = written.to_vec();
    padded.extend_from_slice(&[0; 4]);
    assert!(
        Packet::read(&padded).is_some(),
        "bytes past the length are left"
    );
}

#[test]
fn the_peers_admin_down_is_no_failure_of_the_path() {
    let now = Instant::now();
    let mut down = bfd(1);
    assert_eq!(down.received(&peer(State::AdminDown, 1), now), None);
    assert_eq!(down.state(), State::Down);

    let mut init = bfd(1);
    init.received(&peer(State::Down, 0), now);
    assert_eq!(init.state(), State::Init);
    assert_eq!(init.received(&peer(State::AdminDown, 1), now), None);
    assert_eq!(init.state(), State::Down);

    let (mut up, mut b) = up_pair(now);
    let mut admin = b.packet();
    admin.state = State::AdminDown;
    let change = up.received(&admin, now);
    assert_eq!(change, Some(Change::Down(Why::PeerAdminDown)));
    assert!(!Why::PeerAdminDown.is_path_failure());
    assert!(Why::DetectionTimeExpired.is_path_failure());
    assert!(Why::NeighborSignaledDown.is_path_failure());
}

#[test]
fn a_down_with_no_discriminator_of_ours_takes_an_up_session_down() {
    let now = Instant::now();
    let (mut a, _) = up_pair(now);
    assert_eq!(
        a.received(&peer(State::Down, 0), now),
        Some(Change::Down(Why::NeighborSignaledDown)),
        "RFC 5880 6.8.6 takes it: only the hop limit of 255 keeps it to the link"
    );
}

#[test]
fn a_session_left_in_init_falls_back_to_down() {
    let now = Instant::now();
    let mut a = bfd(1);
    a.received(&peer(State::Down, 0), now);
    assert_eq!(a.state(), State::Init);
    let deadline = a.deadline().expect("a deadline in init");
    assert_eq!(a.expired(deadline - Duration::from_millis(1)), None);
    assert_eq!(a.expired(deadline), None, "never up, so no change is said");
    assert_eq!(a.state(), State::Down);
}

#[test]
fn a_peer_slowing_down_by_a_poll_is_given_the_longer_detection_time() {
    let now = Instant::now();
    let (mut a, mut b) = up_pair(now);
    for _ in 0..3 {
        talk(&mut a, &mut b, now);
    }
    let mut slower = b.packet();
    slower.poll = true;
    slower.min_tx = Duration::from_secs(2);
    a.received(&slower, now);
    assert_eq!(a.detection(), Duration::from_secs(6));
    assert!(a.must_answer());
    assert!(a.packet().fin);
}

#[test]
fn a_peer_that_wants_nothing_is_sent_nothing() {
    let now = Instant::now();
    let mut a = bfd(1);
    let mut quiet = peer(State::Down, 0);
    quiet.min_rx = Duration::ZERO;
    a.received(&quiet, now);
    assert_eq!(a.interval(), None);
}

#[test]
fn a_final_without_a_poll_changes_nothing() {
    let now = Instant::now();
    let (mut a, mut b) = up_pair(now);
    for _ in 0..3 {
        talk(&mut a, &mut b, now);
    }
    let mut fin = b.packet();
    fin.fin = true;
    assert_eq!(a.received(&fin, now), None);
    assert_eq!(a.state(), State::Up);
    assert!(!a.packet().poll);
}

#[test]
fn a_peer_in_demand_mode_is_sent_nothing_periodic_once_both_are_up_and_still_answered() {
    let now = Instant::now();
    let (mut a, mut b) = up_pair(now);
    for _ in 0..3 {
        talk(&mut a, &mut b, now);
    }
    assert!(a.interval().is_some());
    let mut demanding = b.packet();
    demanding.demand = true;
    demanding.poll = true;
    assert_eq!(a.received(&demanding, now), None);
    assert_eq!(a.state(), State::Up);
    assert_eq!(a.interval(), None, "nothing periodic while both are up");
    assert!(a.must_answer(), "a Poll is answered all the same");
    assert!(a.packet().fin);
    let mut down = b.packet();
    down.demand = true;
    down.state = State::Down;
    a.received(&down, now);
    assert!(
        a.interval().is_some(),
        "periodic again once not both are up"
    );
}
