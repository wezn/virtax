use std::num::NonZeroU32;
use std::process::Command;
use std::sync::mpsc as threads;
use std::time::Duration;

use nix::sched::{CloneFlags, unshare};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::*;
use crate::config::AsNumber;
use crate::session::{HoldTime, Restart};

const INSIDE: &str = "VIRTAX_FABRIC_IN_NAMESPACES";

/// Runs the test again inside a user and network namespace of its own, where a
/// user without privilege may make links. True when this is the run inside.
fn namespaced(test: &str) -> bool {
    namespaced_at(&format!("link::space::{test}"))
}

/// The programs the namespace tests run, and the Ubuntu package of each.
const NEEDED: [(&str, &str); 3] = [
    ("unshare", "util-linux"),
    ("nsenter", "util-linux"),
    ("ip", "iproute2"),
];

/// Sets a setting of this network namespace's, as `sysctl -w` would, without that program.
pub(crate) fn set_here(setting: &str, value: &str) {
    let path = format!("/proc/sys/{}", setting.replace('.', "/"));
    std::fs::write(&path, value).unwrap_or_else(|error| panic!("{path}: {error}"));
}

/// As `namespaced`, for a test named by its whole path.
pub(crate) fn namespaced_at(name: &str) -> bool {
    if std::env::var_os(INSIDE).is_some() {
        return true;
    }
    let test = name;
    if crate::testing::as_root() {
        eprintln!(
            "{test} skipped: run as root; it makes its namespaces as a user (./check runs it so)"
        );
        return false;
    }
    for (program, package) in NEEDED {
        if Command::new(program).arg("--version").output().is_err() {
            eprintln!(
                "{test} skipped: {program} is not installed here (./setup installs {package})"
            );
            return false;
        }
    }
    let Ok(exe) = std::env::current_exe() else {
        panic!("the test binary cannot be found")
    };
    let ran = Command::new("unshare")
        .args(["--user", "--map-root-user", "--net", "--"])
        .arg(exe)
        .args(["--exact", name, "--nocapture", "--test-threads", "1"])
        .env(INSIDE, "1")
        .output();
    match ran {
        Err(error) => eprintln!("{test} skipped: unshare cannot be run here: {error}"),
        Ok(out) => {
            let said = String::from_utf8_lossy(&out.stderr);
            let told = String::from_utf8_lossy(&out.stdout);
            let refused = !out.status.success()
                && said.contains("unshare")
                && said.contains("Operation not permitted");
            if refused {
                eprintln!("{test} skipped: the kernel refuses an unprivileged namespace: {said}");
            } else {
                assert!(
                    out.status.success() && told.contains("1 passed"),
                    "{told}\n{said}"
                );
            }
        }
    }
    false
}

pub(crate) fn run_here(program: &str, args: &[&str]) {
    let out = Command::new(program)
        .args(args)
        .output()
        .unwrap_or_else(|error| panic!("{program} cannot be run: {error}"));
    assert!(
        out.status.success(),
        "{program} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

pub(crate) fn there(tid: u32, args: &[&str]) {
    let net = format!("--net=/proc/{tid}/ns/net");
    let mut all = vec![net.as_str()];
    all.extend_from_slice(args);
    run_here("nsenter", &all);
}

fn own_tid() -> u32 {
    std::fs::read_link("/proc/thread-self")
        .ok()
        .and_then(|path| path.file_name()?.to_str()?.parse().ok())
        .unwrap_or_else(|| panic!("this thread's id cannot be read"))
}

/// A thread in a network namespace of its own, which runs `body` once told to.
pub(crate) fn elsewhere(body: impl FnOnce() + Send + 'static) -> (u32, threads::Sender<()>) {
    let (tid_out, tid_in) = threads::channel();
    let (go, gone) = threads::channel::<()>();
    std::thread::spawn(move || {
        unshare(CloneFlags::CLONE_NEWNET).unwrap_or_else(|error| panic!("no namespace: {error}"));
        tid_out
            .send(own_tid())
            .unwrap_or_else(|_| panic!("the test is gone"));
        if gone.recv().is_ok() {
            body();
        }
    });
    let tid = tid_in
        .recv()
        .unwrap_or_else(|_| panic!("the other namespace was not made"));
    (tid, go)
}

/// Two namespaces joined by a veth pair, `left` here and `right` in the other.
pub(crate) fn cabled(tid: u32) {
    run_here("ip", &["link", "set", "lo", "up"]);
    set_here("net.ipv6.conf.default.accept_dad", "0");
    there(tid, &["ip", "link", "set", "lo", "up"]);
    there(
        tid,
        &[
            "sh",
            "-c",
            "echo 0 > /proc/sys/net/ipv6/conf/default/accept_dad",
        ],
    );
    run_here(
        "ip",
        &[
            "link",
            "add",
            "left",
            "type",
            "veth",
            "peer",
            "name",
            "right",
            "netns",
            &tid.to_string(),
        ],
    );
    run_here("ip", &["link", "set", "left", "up"]);
    there(tid, &["ip", "link", "set", "right", "up"]);
}

pub(crate) fn settings(last: u8, hold: u16) -> Settings {
    Settings {
        as_number: AsNumber::new(
            NonZeroU32::new(65010 + u32::from(last)).unwrap_or(NonZeroU32::MIN),
        ),
        router_id: Ipv4Addr::new(10, 255, 0, last),
        hold: HoldTime::new(hold).unwrap_or_else(|| panic!("a hold time")),
        restart: Restart::Fresh,
        most_routes: 1000,
    }
}

pub(crate) type Told = UnboundedReceiver<(Link, LinkEvent)>;

fn speaker(link: &str, settings: Settings) -> (Told, UnboundedSender<Carried>) {
    let (events, told) = unbounded_channel();
    let (carried, carried_in) = unbounded_channel();
    tokio::spawn(run(Link::new(link), settings, false, carried_in, events));
    (told, carried)
}

pub(crate) fn speaker_elsewhere(
    link: &'static str,
    settings: Settings,
) -> (u32, threads::Sender<()>, Told) {
    let (events, told) = unbounded_channel();
    let (tid, go) = elsewhere(move || {
        let (_carried, carried_in) = unbounded_channel();
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            panic!("no runtime")
        };
        runtime.block_on(run(Link::new(link), settings, false, carried_in, events));
    });
    (tid, go, told)
}

pub(crate) async fn until(
    told: &mut Told,
    within: Duration,
    wanted: impl Fn(&LinkEvent) -> bool,
) -> bool {
    timeout(within, async {
        while let Some((_, event)) = told.recv().await {
            if wanted(&event) {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

pub(crate) fn is_up(event: &LinkEvent) -> bool {
    matches!(event, LinkEvent::Up { .. })
}

pub(crate) fn is_down(event: &LinkEvent) -> bool {
    matches!(event, LinkEvent::Down(_))
}

fn connections_opened(tid: Option<u32>) -> u64 {
    let path = tid.map_or_else(
        || "/proc/thread-self/net/snmp".to_owned(),
        |tid| format!("/proc/{tid}/net/snmp"),
    );
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let mut tcp = text.lines().filter(|line| line.starts_with("Tcp:"));
    let (Some(names), Some(values)) = (tcp.next(), tcp.next()) else {
        panic!("no TCP counters")
    };
    names
        .split_whitespace()
        .zip(values.split_whitespace())
        .find_map(|(name, value)| (name == "ActiveOpens").then(|| value.parse().ok())?)
        .unwrap_or_else(|| panic!("no count of connections opened"))
}

/// Waits until a session is up on both ends and nothing more is said for two
/// seconds: both ends opening at once may end one session before they settle.
async fn settle(left: &mut Told, right: &mut Told) -> bool {
    let (mut left_up, mut right_up) = (false, false);
    let began = Instant::now();
    while began.elapsed() < Duration::from_secs(40) {
        let heard = timeout(Duration::from_secs(2), async {
            tokio::select! {
                Some((_, event)) = left.recv() => (true, event),
                Some((_, event)) = right.recv() => (false, event),
            }
        })
        .await;
        match &heard {
            Ok((side, event)) => eprintln!(
                "EVENT {} {:?} {event:?}",
                if *side { "left" } else { "right" },
                began.elapsed()
            ),
            Err(_) => eprintln!("QUIET {left_up} {right_up} {:?}", began.elapsed()),
        }
        match heard {
            Err(_) if left_up && right_up => return true,
            Err(_) => {}
            Ok((true, event)) if is_up(&event) => left_up = true,
            Ok((true, event)) if is_down(&event) => left_up = false,
            Ok((false, event)) if is_up(&event) => right_up = true,
            Ok((false, event)) if is_down(&event) => right_up = false,
            Ok(_) => {}
        }
    }
    false
}

pub(crate) fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("no runtime: {error}"))
}

#[test]
fn two_ends_keep_one_connection_once_the_session_is_up() {
    if !namespaced("two_ends_keep_one_connection_once_the_session_is_up") {
        return;
    }
    let (tid, go, mut right) = speaker_elsewhere("right", settings(12, 3));
    cabled(tid);
    let _ = go.send(());
    runtime().block_on(async {
        let (mut left, _carried) = speaker("left", settings(11, 3));
        assert!(
            settle(&mut left, &mut right).await,
            "the two ends settle on one session"
        );
        let before = connections_opened(None) + connections_opened(Some(tid));
        // Twice the hold agreed: a session one end has and the other has not ends by then.
        sleep(Duration::from_secs(6)).await;
        let opened =
            (connections_opened(None) + connections_opened(Some(tid))).saturating_sub(before);
        assert_eq!(
            opened, 0,
            "connections opened while the session is up: one is opened again and again"
        );
        assert!(
            !until(&mut left, Duration::from_millis(100), is_down).await,
            "the session stays, keepalives passing each way"
        );
        assert!(
            !until(&mut right, Duration::from_millis(100), is_down).await,
            "on both ends"
        );
    });
}

#[test]
fn a_link_deleted_and_made_again_says_its_session_went_and_comes_back() {
    if !namespaced("a_link_deleted_and_made_again_says_its_session_went_and_comes_back") {
        return;
    }
    let (tid, go, mut right) = speaker_elsewhere("right", settings(12, 90));
    cabled(tid);
    let _ = go.send(());
    runtime().block_on(async {
        let (mut left, _carried) = speaker("left", settings(11, 90));
        assert!(
            until(&mut left, Duration::from_secs(20), is_up).await,
            "left up"
        );
        assert!(
            until(&mut right, Duration::from_secs(20), is_up).await,
            "right up"
        );
        run_here("ip", &["link", "del", "left"]);
        assert!(
            until(&mut left, Duration::from_secs(10), is_down).await,
            "the session's going is said, though its hold time of 90 s has not run out"
        );
        cabled(tid);
        assert!(
            until(&mut left, Duration::from_secs(30), is_up).await,
            "up again on the new link"
        );
    });
}

fn advertise_elsewhere(hops: u32, seconds: u64) -> bool {
    let mut netlink = Netlink::open().unwrap_or_else(|error| panic!("no netlink: {error}"));
    let Ok(Some((index, hardware, _))) = netlink.link_named("right") else {
        panic!("no right link")
    };
    let socket = Socket::new(Domain::IPV6, Type::RAW, Some(Protocol::ICMPV6))
        .unwrap_or_else(|error| panic!("no raw socket: {error}"));
    socket
        .set_multicast_hops_v6(hops)
        .unwrap_or_else(|error| panic!("{error}"));
    socket
        .set_multicast_if_v6(index)
        .unwrap_or_else(|error| panic!("{error}"));
    let listener =
        std::net::TcpListener::bind("[::]:179").unwrap_or_else(|error| panic!("{error}"));
    listener
        .set_nonblocking(true)
        .unwrap_or_else(|error| panic!("{error}"));
    let all_nodes = SockAddr::from(SocketAddrV6::new(ALL_NODES, 0, 0, index));
    for _ in 0..seconds * 4 {
        let _ = socket.send_to(&advertisement(hardware), &all_nodes);
        std::thread::sleep(Duration::from_millis(250));
        if listener.accept().is_ok() {
            return true;
        }
    }
    false
}

#[test]
fn an_advertisement_from_beyond_the_link_finds_no_switch() {
    if !namespaced("an_advertisement_from_beyond_the_link_finds_no_switch") {
        return;
    }
    let (heard, results) = threads::channel();
    let (tid, go) = elsewhere(move || {
        let far = advertise_elsewhere(254, 4);
        let near = advertise_elsewhere(255, 6);
        let _ = heard.send((far, near));
    });
    cabled(tid);
    runtime().block_on(async {
        let (_left, _carried) = speaker("left", settings(11, 9));
        sleep(Duration::from_secs(1)).await;
        let _ = go.send(());
        let (far, near) = tokio::task::spawn_blocking(move || results.recv())
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .unwrap_or_else(|_| panic!("the other side ended"));
        assert!(!far, "an advertisement with a hop limit of 254 was taken");
        assert!(
            near,
            "an advertisement with a hop limit of 255 was not taken"
        );
    });
}

#[test]
fn a_link_taken_down_and_up_says_its_carrier_again_when_it_begins_again() {
    if !namespaced("a_link_taken_down_and_up_says_its_carrier_again_when_it_begins_again") {
        return;
    }
    let (tid, go, mut right) = speaker_elsewhere("right", settings(12, 90));
    cabled(tid);
    let _ = go.send(());
    runtime().block_on(async {
        let (mut left, _carried) = speaker("left", settings(11, 90));
        // Both ends open at once, and the collision may end the first session a moment
        // after it is up: only once that has settled is the next session that ends the
        // link's doing. Taken down and up again within it, the link would be back before
        // its task looked, rightly saying nothing.
        assert!(
            settle(&mut left, &mut right).await,
            "the two ends settle on one session"
        );
        run_here("ip", &["link", "set", "left", "down"]);
        assert!(
            until(&mut left, Duration::from_secs(10), is_down).await,
            "the link's task began again, its link-local address gone"
        );
        run_here("ip", &["link", "set", "left", "up"]);
        assert!(
            until(&mut left, Duration::from_secs(20), |event| matches!(
                event,
                LinkEvent::Carrier(true)
            ))
            .await,
            "the link that began again says it has carrier"
        );
        assert!(
            until(&mut left, Duration::from_secs(30), is_up).await,
            "and its session comes up again"
        );
    });
}

#[test]
fn a_link_that_begins_to_take_from_advertisements_after_begin_is_found_at_the_next_look() {
    if !namespaced(
        "a_link_that_begins_to_take_from_advertisements_after_begin_is_found_at_the_next_look",
    ) {
        return;
    }
    run_here(
        "ip",
        &["link", "add", "d0", "type", "veth", "peer", "name", "d1"],
    );
    for setting in [
        "accept_ra",
        "accept_ra_defrtr",
        "accept_ra_pinfo",
        "autoconf",
        "accept_ra_mtu",
        "accept_ra_rt_info_max_plen",
    ] {
        set_here(&format!("net.ipv6.conf.d0.{setting}"), "0");
    }
    let link = Link::new("d0");
    let mut taken = BTreeSet::new();
    assert!(
        crate::link::begun_to_take(&link, &mut taken).is_empty(),
        "as the installer leaves it"
    );
    set_here("net.ipv6.conf.d0.accept_ra", "1");
    set_here("net.ipv6.conf.d0.accept_ra_mtu", "1");
    assert_eq!(
        crate::link::begun_to_take(&link, &mut taken),
        [crate::host::Advertised::Mtu],
        "its MTU, begun after begin"
    );
    assert!(
        crate::link::begun_to_take(&link, &mut taken).is_empty(),
        "said once, not at every look"
    );
}

fn checking_speaker(
    link: &str,
    settings: Settings,
) -> (Told, UnboundedSender<Carried>, tokio::task::JoinHandle<()>) {
    let (events, told) = unbounded_channel();
    let (carried, carried_in) = unbounded_channel();
    let task = tokio::spawn(run(Link::new(link), settings, true, carried_in, events));
    (told, carried, task)
}

fn checked_up(event: &LinkEvent) -> bool {
    matches!(event, LinkEvent::Checked(crate::bfd::Change::Up))
}

fn checked_down(event: &LinkEvent) -> bool {
    matches!(event, LinkEvent::Checked(crate::bfd::Change::Down(_)))
}

/// Each time a link's check begins, the switch is promised a packet every 300 ms
/// and expires the check after three missed: the check never fails as it comes up.
/// Six starts, the left end begun anew each time, and neither end's check may go
/// down in the three seconds after both are up.
#[test]
fn a_check_never_fails_as_it_comes_up() {
    if !namespaced("a_check_never_fails_as_it_comes_up") {
        return;
    }
    let (events, mut right) = unbounded_channel();
    let (tid, go) = elsewhere(move || {
        let (_carried, carried_in) = unbounded_channel();
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            panic!("no runtime")
        };
        runtime.block_on(run(
            Link::new("right"),
            settings(12, 9),
            true,
            carried_in,
            events,
        ));
    });
    cabled(tid);
    let _ = go.send(());
    runtime().block_on(async {
        for start in 1..=6 {
            let (mut left, _carried, task) = checking_speaker("left", settings(11, 9));
            assert!(
                until(&mut left, Duration::from_secs(20), checked_up).await,
                "start {start}: the left end's check comes up"
            );
            assert!(
                until(&mut right, Duration::from_secs(10), checked_up).await,
                "start {start}: and the right end's"
            );
            assert!(
                !until(&mut left, Duration::from_secs(3), checked_down).await,
                "start {start}: the left end's check failed as it came up"
            );
            assert!(
                !until(&mut right, Duration::from_millis(10), checked_down).await,
                "start {start}: the right end's check failed as it came up"
            );
            task.abort();
            let _ = task.await;
        }
    });
}
