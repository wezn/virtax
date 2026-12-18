use std::num::NonZeroU32;
use std::time::Duration;

use crate::codec::{EvpnRoute, Message, MpReach, MpUnreach};
use tokio::sync::mpsc::UnboundedReceiver;

use super::*;
use crate::config::{AsNumber, EndpointAddress, Node, Value, Written};
use crate::reconcile::Gate;
use crate::session::Agreed;
use crate::testing::Fake;
use crate::wire::{RouterAddress, Targets};

type Speaker = Core<
    Fake<Ipv4Net, crate::rib::Hops>,
    Fake<(Vni, Ipv4Net), BTreeSet<crate::rib::Reaching>>,
    Fake<Ipv4Addr, ()>,
>;

struct Bench {
    core: Speaker,
    up1: UnboundedReceiver<Carried>,
    _up2: UnboundedReceiver<Carried>,
    _dir: tempfile::TempDir,
    record: PathBuf,
}

fn config() -> EvpnConfig {
    Written {
        as_number: Some(Value::Number(65012)),
        endpoint: Some(Value::Text("10.255.0.12".to_owned())),
        links: vec!["up1".to_owned(), "up2".to_owned()],
    }
    .read(Node {
        address: None,
        machines: virtax_fabric_endpoint::Block::parse("10.64.0.0/10").expect("a block"),
    })
    .expect("an endpoint")
}

fn own() -> Own {
    Own {
        as_number: AsNumber::new(NonZeroU32::new(65012).expect("not zero")),
        endpoint: EndpointAddress::new(Ipv4Addr::new(10, 255, 0, 12)).expect("an endpoint"),
        router: RouterAddress::new([2, 0, 10, 255, 0, 12]),
    }
}

fn states() -> BTreeMap<Link, (u32, bool)> {
    BTreeMap::from([(Link::new("up1"), (4, true)), (Link::new("up2"), (5, true))])
}

fn bench() -> Bench {
    bench_after(|_| {})
}

fn bench_after(before: impl FnOnce(&std::path::Path)) -> Bench {
    let dir = tempfile::tempdir().expect("a directory");
    let record = dir.path().join("speaker.json");
    before(&record);
    let (to_up1, up1) = mpsc::unbounded_channel();
    let (to_up2, up2) = mpsc::unbounded_channel();
    let carried = BTreeMap::from([(Link::new("up1"), to_up1), (Link::new("up2"), to_up2)]);
    let reconciler = Reconciler::new(
        Fake::default(),
        Fake::default(),
        Fake::<Ipv4Addr, ()>::default(),
    )
    .expect("read back");
    let core = Core::new(
        &config(),
        own(),
        carried,
        Record::load(record.clone()),
        reconciler,
        Gate::Open,
        &states(),
    );
    Bench {
        core,
        up1,
        _up2: up2,
        _dir: dir,
        record,
    }
}

fn connected(network: &str, vni: u32, range: &str, nets: &[&str]) -> Connected {
    Connected {
        network: NetworkId::new(network),
        vni: Vni::new(vni).expect("a VNI"),
        import: BTreeSet::from([format!("65100:{vni}").parse().expect("a target")]),
        export: Targets::new(BTreeSet::from([format!("65100:{vni}")
            .parse()
            .expect("a target")]))
        .expect("few targets"),
        range: range.parse().expect("a block"),
        nets: nets
            .iter()
            .map(|net| net.parse().expect("an address"))
            .collect(),
    }
}

fn up(bench: &mut Bench) {
    let agreed = Agreed {
        peer_as: AsNumber::new(NonZeroU32::new(65201).expect("not zero")),
        peer_id: Ipv4Addr::new(10, 255, 1, 1),
        hold: Duration::from_secs(9),
        peer_restart: None,
    };
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Up {
            agreed,
            own: "fe80::1".parse().expect("an address"),
            index: 4,
        },
    );
}

fn drain(receiver: &mut UnboundedReceiver<Carried>) -> Vec<(Vec<Message>, bool)> {
    let mut sent = Vec::new();
    while let Ok(Carried::Send(messages, ack)) = receiver.try_recv() {
        let acknowledged = ack.is_some();
        if let Some(ack) = ack {
            let _ = ack.send(());
        }
        sent.push((messages, acknowledged));
    }
    sent
}

fn evpn_blocks(messages: &[Message]) -> (Vec<Ipv4Net>, Vec<Ipv4Net>) {
    let block_of = |route: &EvpnRoute| match route {
        EvpnRoute::Prefix(prefix) => Some(prefix.block),
        EvpnRoute::Host(_) | EvpnRoute::Other { .. } => None,
    };
    let (mut announced, mut withdrawn) = (Vec::new(), Vec::new());
    for message in messages {
        let Message::Update(update) = message else {
            continue;
        };
        if let Some(MpReach::Evpn { routes, .. }) = &update.reach {
            announced.extend(routes.iter().filter_map(block_of));
        }
        if let Some(MpUnreach::Evpn(routes)) = &update.unreach {
            withdrawn.extend(routes.iter().filter_map(block_of));
        }
    }
    announced.sort();
    withdrawn.sort();
    (announced, withdrawn)
}

fn blocks(texts: &[&str]) -> Vec<Ipv4Net> {
    let mut blocks: Vec<Ipv4Net> = texts
        .iter()
        .map(|text| text.parse().expect("a block"))
        .collect();
    blocks.sort();
    blocks
}

#[tokio::test]
async fn a_session_that_comes_up_is_told_everything_and_that_it_is_all() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"]),
        answer,
    ));
    up(&mut bench);
    let sent = drain(&mut bench.up1);
    let [(messages, false)] = sent.as_slice() else {
        panic!("one send, unacknowledged: {sent:?}")
    };
    assert_eq!(
        evpn_blocks(messages).0,
        blocks(&["10.50.8.0/24", "10.50.8.20/32"])
    );
    assert_eq!(
        messages.last(),
        Some(&end_of_rib(Family::Evpn)),
        "End-of-RIB for both families last"
    );
    assert_eq!(messages[messages.len() - 2], end_of_rib(Family::Ipv4));
}

#[tokio::test]
async fn holding_the_first_net_announces_it_and_the_range_and_answers_once_sent() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &[]),
        answer,
    ));
    up(&mut bench);
    drain(&mut bench.up1);
    let (answer, answered) = oneshot::channel();
    let Pending {
        sent: waiting,
        answer: reply,
    } = bench
        .core
        .request(Request::Hold(
            NetworkId::new("net-a"),
            Ipv4Addr::new(10, 50, 8, 20),
            answer,
        ))
        .expect("an answer that waits");
    assert_eq!(waiting.len(), 1, "one session up");
    let sent = drain(&mut bench.up1);
    let [(messages, true)] = sent.as_slice() else {
        panic!("one acknowledged send: {sent:?}")
    };
    assert_eq!(
        evpn_blocks(messages),
        (blocks(&["10.50.8.0/24", "10.50.8.20/32"]), vec![])
    );
    for one in waiting {
        one.await.expect("sent");
    }
    reply();
    assert_eq!(
        answered.await.expect("answered"),
        Ok(Ipv4Addr::new(10, 50, 8, 20))
    );
}

#[tokio::test]
async fn with_no_session_up_a_hold_is_answered_at_once() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &[]),
        answer,
    ));
    let (answer, _) = oneshot::channel();
    let Pending { sent: waiting, .. } = bench
        .core
        .request(Request::Hold(
            NetworkId::new("net-a"),
            Ipv4Addr::new(10, 50, 8, 20),
            answer,
        ))
        .expect("an answer");
    assert!(waiting.is_empty());
}

#[tokio::test]
async fn releasing_the_last_net_withdraws_it_and_the_range() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"]),
        answer,
    ));
    up(&mut bench);
    drain(&mut bench.up1);
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Release(
        NetworkId::new("net-a"),
        Ipv4Addr::new(10, 50, 8, 20),
        answer,
    ));
    let sent = drain(&mut bench.up1);
    assert_eq!(
        evpn_blocks(&sent[0].0),
        (vec![], blocks(&["10.50.8.0/24", "10.50.8.20/32"]))
    );
}

#[tokio::test]
async fn knowing_withdraws_only_what_is_forgotten() {
    let mut bench = bench();
    for (network, vni, range, net) in [
        ("net-a", 1001, "10.50.8.0/24", "10.50.8.20"),
        ("net-b", 1002, "10.60.8.0/24", "10.60.8.5"),
    ] {
        let (answer, _) = oneshot::channel();
        bench.core.request(Request::Connect(
            connected(network, vni, range, &[net]),
            answer,
        ));
    }
    up(&mut bench);
    drain(&mut bench.up1);
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Know(
        vec![connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"])],
        answer,
    ));
    let sent = drain(&mut bench.up1);
    assert_eq!(
        evpn_blocks(&sent[0].0),
        (vec![], blocks(&["10.60.8.0/24", "10.60.8.5/32"])),
        "only net-b's"
    );
}

#[tokio::test]
async fn each_network_keeps_its_mark_across_a_restart() {
    let mut bench = bench();
    for network in ["net-a", "net-b"] {
        let (answer, _) = oneshot::channel();
        bench.core.request(Request::Connect(
            connected(network, 1001, "10.50.8.0/24", &[]),
            answer,
        ));
    }
    let before = Record::load(bench.record.clone());
    let marks: Vec<Mark> = before.networks.values().map(|(mark, _)| *mark).collect();
    assert_eq!(marks, [Mark::new(1), Mark::new(2)]);
    let (answer, _) = oneshot::channel();
    bench
        .core
        .request(Request::Disconnect(NetworkId::new("net-a"), answer));
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-c", 1003, "10.70.8.0/24", &[]),
        answer,
    ));
    let after = Record::load(bench.record.clone());
    assert_eq!(
        after.networks[&NetworkId::new("net-b")].0,
        Mark::new(2),
        "net-b keeps its mark"
    );
    assert_eq!(
        after.networks[&NetworkId::new("net-c")].0,
        Mark::new(1),
        "a freed mark is given again"
    );
}

#[tokio::test]
async fn a_network_the_speaker_was_not_told_of_is_said_so() {
    let mut bench = bench();
    let (answer, answered) = oneshot::channel();
    bench
        .core
        .request(Request::Disconnect(NetworkId::new("net-x"), answer));
    assert_eq!(
        answered.await.expect("answered"),
        Err(Refused::NotTold(NetworkId::new("net-x")))
    );
    let (answer, answered) = oneshot::channel();
    assert!(
        bench
            .core
            .request(Request::Hold(
                NetworkId::new("net-x"),
                Ipv4Addr::new(10, 0, 0, 1),
                answer
            ))
            .is_none()
    );
    assert_eq!(
        answered.await.expect("answered"),
        Err(Refused::NotTold(NetworkId::new("net-x")))
    );
}

#[tokio::test]
async fn seen_says_each_link_and_what_each_network_learned_and_announces() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20", "10.50.8.21"]),
        answer,
    ));
    up(&mut bench);
    let reach = crate::wire::Reach {
        block: "10.60.1.0/24".parse().expect("a block"),
        vni: Vni::new(1001).expect("a VNI"),
        endpoint: Ipv4Addr::new(10, 255, 0, 1),
        router: RouterAddress::new([2, 0, 0, 0, 0, 1]),
        targets: BTreeSet::from(["65100:1001".parse().expect("a target")]),
    };
    let key = crate::wire::EvpnKey::Prefix {
        distinguisher: crate::wire::Distinguisher::Ipv4 {
            address: Ipv4Addr::new(10, 255, 0, 1),
            number: 2,
        },
        tag: 0,
        block: reach.block,
    };
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Heard(crate::wire::Heard::Changes(vec![
            crate::wire::Change::Evpn {
                key,
                reach: Some(reach),
            },
        ])),
    );
    let seen = bench.core.seen();
    let links: Vec<(Link, bool, usize)> = seen
        .links
        .iter()
        .map(|state| (state.link.clone(), state.up, state.passed_over))
        .collect();
    assert_eq!(
        links,
        [(Link::new("up1"), true, 0), (Link::new("up2"), false, 0)]
    );
    assert_eq!(seen.connected, [(NetworkId::new("net-a"), 1, 3)]);
}

#[tokio::test]
async fn the_switchs_admin_down_leaves_the_link_and_a_failed_check_takes_it_out() {
    let table = Fake::default();
    let dir = tempfile::tempdir().expect("a directory");
    let (to_up1, _up1) = mpsc::unbounded_channel();
    let (to_up2, _up2) = mpsc::unbounded_channel();
    let carried = BTreeMap::from([(Link::new("up1"), to_up1), (Link::new("up2"), to_up2)]);
    let reconciler = Reconciler::new(
        table.clone(),
        Fake::default(),
        Fake::<Ipv4Addr, ()>::default(),
    )
    .expect("read back");
    let mut bench = Bench {
        core: Core::new(
            &config(),
            own(),
            carried,
            Record::load(dir.path().join("speaker.json")),
            reconciler,
            Gate::Open,
            &states(),
        ),
        up1: mpsc::unbounded_channel().1,
        _up2: mpsc::unbounded_channel().1,
        _dir: dir,
        record: std::path::PathBuf::new(),
    };
    up(&mut bench);
    let up1 = Link::new("up1");
    let far: Ipv4Net = "10.255.0.1/32".parse().expect("a block");
    bench
        .core
        .link(&up1, LinkEvent::Checked(crate::bfd::Change::Up));
    bench.core.link(
        &up1,
        LinkEvent::Heard(crate::wire::Heard::Changes(vec![
            crate::wire::Change::Endpoint {
                block: far,
                way: Some(crate::wire::Way {
                    next_hop: "fe80::9".parse().expect("an address"),
                    path_length: 1,
                }),
            },
        ])),
    );
    assert!(table.held.borrow().contains_key(&far), "the way is kept");
    bench.core.link(
        &up1,
        LinkEvent::Checked(crate::bfd::Change::Down(crate::bfd::Why::PeerAdminDown)),
    );
    assert!(
        table.held.borrow().contains_key(&far),
        "the switch's admin down is no failure of the path"
    );
    bench.core.link(
        &up1,
        LinkEvent::Checked(crate::bfd::Change::Down(
            crate::bfd::Why::DetectionTimeExpired,
        )),
    );
    assert!(
        !table.held.borrow().contains_key(&far),
        "a failed check takes it out"
    );
}

#[tokio::test]
async fn a_route_the_kernel_dropped_is_put_back_after_a_link_event() {
    let table = Fake::default();
    let dir = tempfile::tempdir().expect("a directory");
    let (to_up1, _up1) = mpsc::unbounded_channel();
    let carried = BTreeMap::from([(Link::new("up1"), to_up1)]);
    let reconciler = Reconciler::new(
        table.clone(),
        Fake::default(),
        Fake::<Ipv4Addr, ()>::default(),
    )
    .expect("read back");
    let mut bench = Bench {
        core: Core::new(
            &config(),
            own(),
            carried,
            Record::load(dir.path().join("speaker.json")),
            reconciler,
            Gate::Open,
            &states(),
        ),
        up1: mpsc::unbounded_channel().1,
        _up2: mpsc::unbounded_channel().1,
        _dir: dir,
        record: std::path::PathBuf::new(),
    };
    up(&mut bench);
    let up1 = Link::new("up1");
    let far: Ipv4Net = "10.255.0.1/32".parse().expect("a block");
    bench.core.link(
        &up1,
        LinkEvent::Heard(crate::wire::Heard::Changes(vec![
            crate::wire::Change::Endpoint {
                block: far,
                way: Some(crate::wire::Way {
                    next_hop: "fe80::9".parse().expect("an address"),
                    path_length: 1,
                }),
            },
        ])),
    );
    table.held.borrow_mut().clear();
    bench.core.reconcile();
    assert!(
        !table.held.borrow().contains_key(&far),
        "not read again yet"
    );
    bench.core.link(&up1, LinkEvent::Carrier(true));
    assert!(
        table.held.borrow().contains_key(&far),
        "read again and put back"
    );
}

#[tokio::test]
async fn a_summary_the_switch_tells_is_said_in_what_the_speaker_sees() {
    let mut bench = bench();
    up(&mut bench);
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Heard(crate::wire::Heard::Changes(vec![
            crate::wire::Change::Endpoint {
                block: "10.255.0.0/24".parse().expect("a block"),
                way: Some(crate::wire::Way {
                    next_hop: "fe80::9".parse().expect("an address"),
                    path_length: 1,
                }),
            },
        ])),
    );
    assert_eq!(bench.core.seen().links[0].passed_over, 1);
}

fn is_evpn_end(message: &Message) -> bool {
    *message == end_of_rib(Family::Evpn)
}

fn sent_evpn_end(sent: &[(Vec<Message>, bool)]) -> bool {
    sent.iter()
        .any(|(messages, _)| messages.iter().any(is_evpn_end))
}

#[tokio::test(start_paused = true)]
async fn a_record_that_cannot_be_read_is_set_aside_and_holds_the_evpn_end_until_know() {
    for damage in [
        &b"{ not json"[..],
        &br#"{"announced": ["10.50.8.0/24"]}"#[..],
    ] {
        let mut bench = bench_after(|record| {
            std::fs::write(record, damage).expect("written");
        });
        assert_eq!(bench.core.record.found(), Found::SetAside);
        let aside = std::fs::read_dir(bench.record.parent().expect("a directory"))
            .expect("listed")
            .filter_map(Result::ok)
            .any(|entry| entry.file_name().to_string_lossy().contains("set-aside"));
        assert!(aside, "kept beside, not taken as empty");
        up(&mut bench);
        let sent = drain(&mut bench.up1);
        assert!(!sent_evpn_end(&sent), "the EVPN End-of-RIB is held");
        let (answer, _) = oneshot::channel();
        bench.core.request(Request::Know(
            vec![connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"])],
            answer,
        ));
        let sent = drain(&mut bench.up1);
        assert!(sent_evpn_end(&sent), "said once the worker's know came");
        let (messages, _) = sent.last().expect("sent");
        assert!(
            is_evpn_end(messages.last().expect("a message")),
            "after the routes"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_evpn_end_held_for_a_set_aside_record_is_said_when_the_restart_time_has_passed() {
    let mut bench = bench_after(|record| {
        std::fs::write(record, b"\x00\x01").expect("written");
    });
    up(&mut bench);
    drain(&mut bench.up1);
    tokio::time::advance(Duration::from_secs(119)).await;
    bench.core.reconcile();
    assert!(!sent_evpn_end(&drain(&mut bench.up1)));
    tokio::time::advance(Duration::from_secs(2)).await;
    bench.core.reconcile();
    assert!(sent_evpn_end(&drain(&mut bench.up1)));
}

#[tokio::test]
async fn a_record_that_is_read_is_announced_with_the_evpn_end_at_once() {
    let mut first = bench();
    let (answer, _) = oneshot::channel();
    first.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"]),
        answer,
    ));
    let kept = std::fs::read(&first.record).expect("recorded");
    let mut bench = bench_after(|record| std::fs::write(record, &kept).expect("written"));
    assert_eq!(bench.core.record.found(), Found::Read);
    up(&mut bench);
    let sent = drain(&mut bench.up1);
    assert!(sent_evpn_end(&sent));
    assert_eq!(
        evpn_blocks(&sent[0].0).0,
        blocks(&["10.50.8.0/24", "10.50.8.20/32"])
    );
}

#[tokio::test]
async fn a_change_of_targets_announces_again_and_withdraws_nothing() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"]),
        answer,
    ));
    up(&mut bench);
    drain(&mut bench.up1);
    let mut changed = connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"]);
    changed.export =
        Targets::new(BTreeSet::from(["65100:7".parse().expect("a target")])).expect("few targets");
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(changed, answer));
    let sent = drain(&mut bench.up1);
    assert_eq!(
        evpn_blocks(&sent[0].0),
        (blocks(&["10.50.8.0/24", "10.50.8.20/32"]), vec![]),
        "announced again under the new targets, which replaces"
    );
}

#[tokio::test]
async fn knowing_no_network_withdraws_everything() {
    let mut bench = bench();
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &["10.50.8.20"]),
        answer,
    ));
    up(&mut bench);
    drain(&mut bench.up1);
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Know(vec![], answer));
    let sent = drain(&mut bench.up1);
    assert_eq!(
        evpn_blocks(&sent[0].0),
        (vec![], blocks(&["10.50.8.0/24", "10.50.8.20/32"]))
    );
}

#[tokio::test]
async fn a_record_that_cannot_be_written_changes_nothing_and_a_restart_reads_what_was_announced() {
    use std::os::unix::fs::PermissionsExt;
    if crate::testing::as_root() {
        eprintln!(
            "a_record_that_cannot_be_written_changes_nothing_and_a_restart_reads_what_was_announced skipped: root writes into a read-only directory"
        );
        return;
    }
    let mut bench = bench();
    both_up(&mut bench, false);
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &[]),
        answer,
    ));
    while bench.up1.try_recv().is_ok() {}
    let kept = std::fs::read(&bench.record).expect("recorded");
    let directory = bench.record.parent().expect("a directory").to_owned();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o500))
        .expect("made read-only");
    let (answer, mut answered) = oneshot::channel();
    let pending = bench.core.request(Request::Connect(
        connected("net-b", 1002, "10.60.8.0/24", &[]),
        answer,
    ));
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
        .expect("made writable again");
    assert!(pending.is_none(), "nothing waits to be sent");
    assert!(
        matches!(answered.try_recv(), Ok(Err(Refused::NotRecorded(_)))),
        "the worker is answered that it was not recorded, and asks again"
    );
    assert!(bench.up1.try_recv().is_err(), "nothing is told a switch");
    let networks = |seen: Seen| -> Vec<String> {
        seen.connected
            .into_iter()
            .map(|(network, _, _)| network.to_string())
            .collect()
    };
    assert_eq!(
        networks(bench.core.seen()),
        ["net-a"],
        "the speaker is as it was"
    );
    assert_eq!(
        std::fs::read(&bench.record).expect("still there"),
        kept,
        "the record before stays whole"
    );
    let restarted =
        bench_after(|record| std::fs::write(record, &kept).expect("the record carried over"));
    assert_eq!(restarted.core.record.found(), Found::Read);
    assert_eq!(
        networks(restarted.core.seen()),
        ["net-a"],
        "a restart reads exactly what the switches were told"
    );
}

#[tokio::test]
async fn a_network_for_which_no_mark_is_left_is_not_announced() {
    let mut bench = bench();
    let template = connected("net-x", 1001, "10.50.8.0/24", &[]);
    for number in 1..=u16::MAX {
        let network = NetworkId::new(format!("net-{number}"));
        bench.core.record.networks.insert(
            network.clone(),
            (
                Mark::new(number),
                Connected {
                    network,
                    ..template.clone()
                },
            ),
        );
    }
    bench.core.record.put(connected(
        "one-too-many",
        1001,
        "10.50.8.0/24",
        &["10.50.8.20"],
    ));
    assert!(
        !bench
            .core
            .record
            .networks
            .contains_key(&NetworkId::new("one-too-many"))
    );
}

fn table_bench(gate: Gate, table: &Fake<Ipv4Net, crate::rib::Hops>) -> Bench {
    let dir = tempfile::tempdir().expect("a directory");
    let record = dir.path().join("speaker.json");
    let (to_up1, up1) = mpsc::unbounded_channel();
    let (to_up2, up2) = mpsc::unbounded_channel();
    let carried = BTreeMap::from([(Link::new("up1"), to_up1), (Link::new("up2"), to_up2)]);
    let reconciler = Reconciler::new(
        table.clone(),
        Fake::default(),
        Fake::<Ipv4Addr, ()>::default(),
    )
    .expect("read back");
    Bench {
        core: Core::new(
            &config(),
            own(),
            carried,
            Record::load(record.clone()),
            reconciler,
            gate,
            &states(),
        ),
        up1,
        _up2: up2,
        _dir: dir,
        record,
    }
}

fn agreed(restarts: bool) -> Agreed {
    Agreed {
        peer_as: AsNumber::new(NonZeroU32::new(65201).expect("not zero")),
        peer_id: Ipv4Addr::new(10, 255, 1, 1),
        hold: Duration::from_secs(9),
        peer_restart: restarts.then_some(crate::session::PeerRestart::fresh()),
    }
}

fn both_up(bench: &mut Bench, restarts: bool) {
    for (link, index) in [("up1", 4), ("up2", 5)] {
        bench.core.link(
            &Link::new(link),
            LinkEvent::Up {
                agreed: agreed(restarts),
                own: "fe80::1".parse().expect("an address"),
                index,
            },
        );
    }
}

fn far() -> Ipv4Net {
    "10.255.0.1/32".parse().expect("a block")
}

fn way_on(index: u32) -> crate::rib::Hops {
    crate::rib::Hops::from([(index, "fe80::9".parse().expect("an address"))])
}

#[tokio::test]
async fn every_apply_is_given_the_links_that_carry_now() {
    let table = Fake::default();
    table.held.borrow_mut().insert(far(), way_on(5));
    let mut bench = table_bench(
        Gate::Restarting {
            until: Instant::now() + Duration::from_secs(120),
        },
        &table,
    );
    both_up(&mut bench, true);
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Heard(crate::wire::Heard::Changes(vec![
            crate::wire::Change::Endpoint {
                block: far(),
                way: Some(crate::wire::Way {
                    next_hop: "fe80::9".parse().expect("an address"),
                    path_length: 1,
                }),
            },
        ])),
    );
    assert_eq!(table.held.borrow()[&far()], way_on(5), "held as it was");
    bench
        .core
        .link(&Link::new("up2"), LinkEvent::Carrier(false));
    assert_eq!(
        table.held.borrow()[&far()],
        way_on(4),
        "the way over the link that lost its carrier goes at once"
    );
}

#[tokio::test(start_paused = true)]
async fn the_host_is_read_again_every_ten_seconds() {
    let table = Fake::default();
    let mut bench = table_bench(Gate::Open, &table);
    both_up(&mut bench, false);
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Heard(crate::wire::Heard::Changes(vec![
            crate::wire::Change::Endpoint {
                block: far(),
                way: Some(crate::wire::Way {
                    next_hop: "fe80::9".parse().expect("an address"),
                    path_length: 1,
                }),
            },
        ])),
    );
    table.held.borrow_mut().clear();
    tokio::time::advance(Duration::from_secs(5)).await;
    bench.core.reconcile();
    assert!(
        !table.held.borrow().contains_key(&far()),
        "not yet read again"
    );
    tokio::time::advance(Duration::from_secs(6)).await;
    bench.core.reconcile();
    assert!(
        table.held.borrow().contains_key(&far()),
        "read again and put back"
    );
}

#[tokio::test]
async fn a_switch_is_waited_for_until_its_end_of_rib_with_restart_support_or_without() {
    for restarts in [true, false] {
        let mut bench = bench();
        both_up(&mut bench, restarts);
        assert!(
            !bench.core.rib.all_said(),
            "restart support {restarts}: its End-of-RIB is waited for"
        );
    }
}

fn heard(bench: &mut Bench, link: &str, heard: crate::wire::Heard) {
    bench.core.link(&Link::new(link), LinkEvent::Heard(heard));
}

#[tokio::test]
async fn after_a_restart_nothing_kept_goes_before_switches_without_restart_support_have_said_all() {
    let table = Fake::default();
    table.held.borrow_mut().insert(far(), way_on(4));
    let mut bench = table_bench(
        Gate::Restarting {
            until: Instant::now() + Duration::from_secs(120),
        },
        &table,
    );
    both_up(&mut bench, false);
    assert!(
        table.held.borrow().contains_key(&far()),
        "kept when switches without restart support come up"
    );
    let other: Ipv4Net = "10.255.0.2/32".parse().expect("a block");
    heard(
        &mut bench,
        "up1",
        crate::wire::Heard::Changes(vec![crate::wire::Change::Endpoint {
            block: other,
            way: Some(crate::wire::Way {
                next_hop: "fe80::9".parse().expect("an address"),
                path_length: 1,
            }),
        }]),
    );
    assert!(
        table.held.borrow().contains_key(&other),
        "what is heard is put at once"
    );
    assert!(
        table.held.borrow().contains_key(&far()),
        "and what was kept is not missing while the switches still tell"
    );
    for (link, family) in [
        ("up1", Family::Ipv4),
        ("up1", Family::Evpn),
        ("up2", Family::Ipv4),
    ] {
        heard(&mut bench, link, crate::wire::Heard::EndOfRib(family));
        assert!(
            table.held.borrow().contains_key(&far()),
            "kept until every link has said all: {link} {family:?}"
        );
    }
    heard(
        &mut bench,
        "up2",
        crate::wire::Heard::EndOfRib(Family::Evpn),
    );
    assert!(
        !table.held.borrow().contains_key(&far()),
        "told by no switch once all have said all: taken away"
    );
}

#[tokio::test]
async fn a_missing_record_with_routes_on_the_host_holds_the_evpn_end_until_know() {
    let table = Fake::default();
    table.held.borrow_mut().insert(far(), way_on(4));
    let mut bench = table_bench(Gate::Open, &table);
    assert_eq!(bench.core.record.found(), Found::Missing);
    up(&mut bench);
    assert!(
        !sent_evpn_end(&drain(&mut bench.up1)),
        "routes of ours on the host and no record: held as for one set aside"
    );
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Know(vec![], answer));
    assert!(sent_evpn_end(&drain(&mut bench.up1)));
}

#[tokio::test]
async fn a_missing_record_on_a_fresh_host_holds_nothing() {
    let mut bench = bench();
    up(&mut bench);
    assert!(sent_evpn_end(&drain(&mut bench.up1)));
}

#[test]
fn two_records_set_aside_at_once_never_share_a_name() {
    let dir = tempfile::tempdir().expect("a directory");
    let record = dir.path().join("speaker.json");
    for _ in 0..2 {
        std::fs::write(&record, b"{").expect("written");
        let _ = Record::load(record.clone());
    }
    let aside = std::fs::read_dir(dir.path())
        .expect("listed")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().contains("set-aside"))
        .count();
    assert_eq!(aside, 2);
}

#[tokio::test]
async fn an_address_outside_its_networks_range_is_refused_and_not_announced() {
    let mut bench = bench();
    both_up(&mut bench, false);
    let (answer, _) = oneshot::channel();
    bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &[]),
        answer,
    ));
    drain(&mut bench.up1);
    let (answer, mut answered) = oneshot::channel();
    let pending = bench.core.request(Request::Hold(
        NetworkId::new("net-a"),
        "10.60.8.5".parse().expect("an address"),
        answer,
    ));
    assert!(pending.is_none());
    assert!(matches!(
        answered.try_recv(),
        Ok(Err(Refused::OutsideRange { .. }))
    ));
    assert!(drain(&mut bench.up1).is_empty(), "nothing is told a switch");
}

#[tokio::test(start_paused = true)]
async fn seen_says_how_long_each_session_has_held_without_a_break() {
    let mut bench = bench();
    let held = |bench: &Bench| -> Vec<(String, Option<u64>)> {
        bench
            .core
            .seen()
            .links
            .into_iter()
            .map(|state| {
                (
                    state.link.to_string(),
                    state.held.map(|held| held.as_secs()),
                )
            })
            .collect()
    };
    let up = |bench: &mut Bench, link: &str, index: u32| {
        bench.core.link(
            &Link::new(link),
            LinkEvent::Up {
                agreed: agreed(false),
                own: "fe80::1".parse().expect("an address"),
                index,
            },
        );
    };
    up(&mut bench, "up1", 4);
    tokio::time::advance(Duration::from_secs(12)).await;
    assert_eq!(
        held(&bench),
        [("up1".to_owned(), Some(12)), ("up2".to_owned(), None)],
        "held while up; nothing for a link whose session is not"
    );
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Down(crate::session::Ended::Closed),
    );
    assert_eq!(held(&bench)[0], ("up1".to_owned(), None), "a break ends it");
    up(&mut bench, "up1", 4);
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(
        held(&bench)[0],
        ("up1".to_owned(), Some(3)),
        "and it counts anew"
    );
}

#[tokio::test]
async fn a_record_renamed_whose_directory_cannot_be_synced_is_recorded_and_said_so() {
    use std::os::unix::fs::PermissionsExt;
    if crate::testing::as_root() {
        eprintln!(
            "a_record_renamed_whose_directory_cannot_be_synced_is_recorded_and_said_so skipped: root reads any directory"
        );
        return;
    }
    let mut bench = bench();
    let directory = bench.record.parent().expect("a directory").to_owned();
    // Written into and renamed in, but not opened to be synced.
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o300))
        .expect("made unreadable");
    let (answer, mut answered) = oneshot::channel();
    let pending = bench.core.request(Request::Connect(
        connected("net-a", 1001, "10.50.8.0/24", &[]),
        answer,
    ));
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
        .expect("made readable again");
    if let Some(pending) = pending {
        (pending.answer)();
    }
    assert!(
        matches!(answered.try_recv(), Ok(Ok(_))),
        "the answer is that it was recorded"
    );
    let kept = std::fs::read(&bench.record).expect("the record");
    let restarted = bench_after(|record| std::fs::write(record, &kept).expect("carried over"));
    let networks: Vec<String> = restarted
        .core
        .seen()
        .connected
        .into_iter()
        .map(|(network, _, _)| network.to_string())
        .collect();
    assert_eq!(networks, ["net-a"], "and a restart reads it so");
}

#[tokio::test(start_paused = true)]
async fn a_flap_between_two_looks_starts_the_count_anew() {
    let mut bench = bench();
    let up = |bench: &mut Bench| {
        bench.core.link(
            &Link::new("up1"),
            LinkEvent::Up {
                agreed: agreed(false),
                own: "fe80::1".parse().expect("an address"),
                index: 4,
            },
        );
    };
    let held = |bench: &Bench| bench.core.seen().links[0].held.map(|held| held.as_secs());
    up(&mut bench);
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(held(&bench), Some(30));
    // Down and up again, faster than anyone looks.
    bench.core.link(
        &Link::new("up1"),
        LinkEvent::Down(crate::session::Ended::Closed),
    );
    tokio::time::advance(Duration::from_millis(200)).await;
    up(&mut bench);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        held(&bench),
        Some(2),
        "held since the flap, not since the first up: a worker starting now does not take it as up at once"
    );
    // A session that comes up again without a Down between (a collision's winner) starts it anew too.
    up(&mut bench);
    assert_eq!(held(&bench), Some(0));
}
