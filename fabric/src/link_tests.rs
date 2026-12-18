use super::*;

#[test]
fn a_router_advertisement_says_no_default_route_and_our_hardware_address() {
    let packet = advertisement([0x76, 0x4d, 0xea, 0x24, 0x4d, 0x10]);
    assert_eq!(packet[0], 134, "a router advertisement");
    assert_eq!(
        &packet[6..8],
        [0, 0],
        "a router lifetime of 0: no default router"
    );
    assert_eq!(
        &packet[16..18],
        [1, 1],
        "the source link-layer address option"
    );
    assert_eq!(&packet[18..], [0x76, 0x4d, 0xea, 0x24, 0x4d, 0x10]);
    assert_eq!(
        packet[4], 0,
        "a current hop limit of 0, which hosts leave as it was (RFC 4861 6.3.4)"
    );
}

#[test]
fn the_switch_is_found_by_its_advertisement_from_a_link_local_address_not_ours() {
    let own: Ipv6Addr = "fe80::f051:afff:fee9:4128".parse().expect("an address");
    let switch: Ipv6Addr = "fe80::ac2c:9dff:fe45:d085".parse().expect("an address");
    let theirs = advertisement([2, 0, 0, 0, 0, 1]);
    assert_eq!(advertised_by(&theirs, switch, own, LINK), Some(switch));
    assert_eq!(
        advertised_by(&theirs, own, own, LINK),
        None,
        "our own advertisement"
    );
    assert_eq!(
        advertised_by(
            &theirs,
            "2001:db8::1".parse().expect("an address"),
            own,
            LINK
        ),
        None,
        "not on the link"
    );
    let mut solicitation = theirs;
    solicitation[0] = 135;
    assert_eq!(
        advertised_by(&solicitation, switch, own, LINK),
        None,
        "not an advertisement"
    );
    assert_eq!(
        advertised_by(&theirs, switch, own, Some(254)),
        None,
        "it came from beyond the link"
    );
    assert_eq!(advertised_by(&theirs, switch, own, None), None);
    let mut coded = theirs;
    coded[1] = 1;
    assert_eq!(
        advertised_by(&coded, switch, own, LINK),
        None,
        "a code other than 0"
    );
}

const LINK: Option<i32> = Some(255);

#[test]
fn of_two_connections_the_rule_keeps_ours_when_our_identifier_is_higher() {
    let mut connections = Connections::new(Ipv4Addr::new(10, 255, 0, 12));
    connections.add(1, Opened::ByUs);
    connections.add(2, Opened::ByThem);
    let switch = Ipv4Addr::new(10, 255, 0, 1);
    assert_eq!(connections.agreed(1, switch), [2]);
    assert_eq!(connections.agreed(2, switch), [2]);
}

#[test]
fn of_two_connections_the_rule_keeps_theirs_when_their_identifier_is_higher() {
    let mut connections = Connections::new(Ipv4Addr::new(10, 255, 0, 1));
    connections.add(1, Opened::ByUs);
    connections.add(2, Opened::ByThem);
    let switch = Ipv4Addr::new(10, 255, 1, 1);
    assert_eq!(connections.agreed(2, switch), [1]);
    assert_eq!(connections.agreed(1, switch), [1]);
}

#[test]
fn a_connection_agreed_beside_an_established_session_is_the_one_closed() {
    let mut connections = Connections::new(Ipv4Addr::new(10, 255, 0, 1));
    connections.add(1, Opened::ByUs);
    assert_eq!(connections.up(1), Some(vec![]));
    connections.add(2, Opened::ByThem);
    assert_eq!(connections.agreed(2, Ipv4Addr::new(10, 255, 1, 1)), [2]);
    assert!(!connections.ended(2), "not the session");
    assert!(connections.ended(1), "the session");
    assert_eq!(connections.session(), None);
}

#[test]
fn a_connection_told_to_close_that_comes_up_all_the_same_is_never_the_session() {
    let mut connections = Connections::new(Ipv4Addr::new(10, 255, 0, 1));
    connections.add(1, Opened::ByUs);
    connections.add(2, Opened::ByThem);
    assert_eq!(connections.agreed(1, Ipv4Addr::new(10, 255, 1, 1)), [1]);
    assert_eq!(
        connections.up(1),
        None,
        "it lost the collision before it came up"
    );
    assert_eq!(connections.session(), None);
    assert_eq!(connections.up(2), Some(vec![1]));
    assert_eq!(connections.session(), Some(2));
    connections.add(3, Opened::ByUs);
    assert_eq!(connections.up(3), None, "another is the session");
}

#[tokio::test]
async fn a_check_is_heard_only_when_it_came_over_this_link() {
    let receiving = UdpSocket::bind("[::1]:0").await.expect("bound");
    hearing_hops(&receiving).expect("hop limits heard");
    let at = receiving.local_addr().expect("an address");
    let mut buffer = [0u8; 64];
    for (hops, came_over_this_link) in [(255, true), (254, false), (64, false)] {
        let sending = UdpSocket::bind("[::1]:0").await.expect("bound");
        socket2::SockRef::from(&sending)
            .set_unicast_hops_v6(hops)
            .expect("hops set");
        sending.send_to(&[1, 2, 3], at).await.expect("sent");
        let received = receive(&receiving, &mut buffer).await.expect("received");
        assert_eq!(received.length, 3);
        assert_eq!(received.hops, Some(i32::try_from(hops).expect("small")));
        assert_eq!(
            received.came_over_this_link(),
            came_over_this_link,
            "{hops}"
        );
    }
}

#[tokio::test]
async fn a_session_whose_task_panics_is_taken_as_closed_and_ended() {
    let (events, _events_in) = mpsc::channel(1);
    let mut running = Running {
        commands: BTreeMap::new(),
        tasks: JoinSet::new(),
        ids: BTreeMap::new(),
        events,
        next: 0,
    };
    let mut connections = Connections::new(Ipv4Addr::new(10, 255, 0, 1));
    connections.add(7, Opened::ByUs);
    assert_eq!(connections.up(7), Some(vec![]));
    running.spawn(7, async { panic!("a session's task fails") });
    let joined = running.tasks.join_next_with_id().await.expect("joined");
    assert_eq!(running.finished(joined), Some((7, Ended::Closed)));
    assert!(connections.ended(7), "it was the session: Down is told");
    assert_eq!(connections.session(), None, "no ghost is left");
}

#[test]
fn a_connection_that_has_ended_is_never_the_session() {
    let mut connections = Connections::new(Ipv4Addr::new(10, 255, 0, 1));
    let switch = Ipv4Addr::new(10, 255, 1, 1);
    connections.add(1, Opened::ByUs);
    assert!(
        connections.agreed(1, switch).is_empty(),
        "alone: nothing to close"
    );
    connections.add(2, Opened::ByThem);
    assert!(
        !connections.ended(1),
        "the switch closed it, and its end came before its Up"
    );
    assert_eq!(
        connections.up(1),
        None,
        "the Up of a connection gone is not taken"
    );
    assert_eq!(connections.session(), None);
    assert_eq!(
        connections.up(2),
        Some(vec![]),
        "the live one is the session"
    );
    assert_eq!(connections.session(), Some(2));
}

#[test]
fn what_a_link_begins_to_take_after_begin_is_said_once() {
    use crate::host::Advertised;
    let nothing = BTreeSet::new();
    let mtu = BTreeSet::from([Advertised::Mtu]);
    let more = BTreeSet::from([Advertised::Mtu, Advertised::DefaultRoute]);
    assert_eq!(begun(&nothing, &mtu), [Advertised::Mtu]);
    assert!(begun(&mtu, &mtu).is_empty(), "said once, not at each tick");
    assert_eq!(begun(&mtu, &more), [Advertised::DefaultRoute]);
    assert!(begun(&more, &nothing).is_empty());
    assert_eq!(
        begun(&nothing, &mtu),
        [Advertised::Mtu],
        "said again once it stopped and began again"
    );
}

#[test]
fn a_check_coming_up_sends_within_the_interval_it_now_promises() {
    let now = tokio::time::Instant::now();
    let fast = Duration::from_millis(300);
    let slow_due = Some(now + Duration::from_secs(1));
    let next = no_later(slow_due, Some(fast), now).expect("a packet is due");
    assert!(
        next <= now + fast,
        "a packet still due on the slow schedule is brought within 300 ms: the switch expires the check after 900"
    );
    assert_eq!(
        no_later(Some(now + Duration::from_millis(100)), Some(fast), now),
        Some(now + Duration::from_millis(100)),
        "one due sooner stays"
    );
    assert_eq!(
        no_later(None, Some(fast), now),
        Some(now),
        "none due: at once"
    );
    assert_eq!(
        no_later(slow_due, None, now),
        None,
        "a peer that wants none is sent none"
    );
}

#[test]
fn a_discriminator_is_had_even_when_no_random_one_can_be_drawn() {
    let mut asked = 0;
    let made = discriminator_from(|| {
        asked += 1;
        Err(getrandom::Error::UNSUPPORTED)
    });
    assert_eq!(asked, DRAWS, "asked a few times, then no more");
    assert_ne!(made.get(), 0);
    let mut first = true;
    let drawn = discriminator_from(|| {
        let zero = first;
        first = false;
        Ok(if zero { 0 } else { 7 })
    });
    assert_eq!(drawn.get(), 7, "a zero drawn is drawn again");
}
