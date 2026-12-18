use super::*;

#[test]
fn a_route_of_ours_carries_our_protocol_and_our_metric_and_only_such_are_read_back() {
    let ours = KernelTable::message("10.255.0.1/32".parse().expect("a block"));
    assert_eq!(ours.header.protocol, RouteProtocol::Other(PROTOCOL));
    assert_eq!(ours.header.table, MAIN);
    assert!(ours.attributes.contains(&RouteAttribute::Priority(METRIC)));
    assert!(is_ours(&ours));
    let mut operators = ours.clone();
    operators
        .attributes
        .retain(|attribute| !matches!(attribute, RouteAttribute::Priority(_)));
    assert!(!is_ours(&operators), "an operator's route of metric 0");
    let mut other_protocol = ours.clone();
    other_protocol.header.protocol = RouteProtocol::Boot;
    assert!(!is_ours(&other_protocol));
    let mut other_table = ours;
    other_table.header.table = 100;
    assert!(!is_ours(&other_table));
}

#[test]
#[ignore = "needs root: makes a BPF map; ./check runs it with sudo"]
fn as_root_the_learned_map_the_speaker_makes_is_the_shape_the_loader_keeps() {
    let pins = std::path::PathBuf::from(format!(
        "/sys/fs/bpf/virtax-fabric-test-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&pins).expect("a pin directory in the bpffs");
    let made = LearnedMap::make(&pins);
    let info = aya::maps::MapInfo::from_pin(pins.join(LEARNED));
    let _ = std::fs::remove_file(pins.join(LEARNED));
    let _ = std::fs::remove_dir(&pins);
    made.expect("made and pinned");
    let info = info.expect("pinned");
    assert_eq!(
        (
            info.key_size(),
            info.value_size(),
            info.max_entries(),
            info.map_flags()
        ),
        (
            u32::try_from(size_of::<Key<Reached>>()).expect("small"),
            u32::try_from(size_of::<Ways>()).expect("small"),
            LEARNED_SHAPE.entries,
            LEARNED_SHAPE.flags
        ),
        "the crate's shape, which the worker's loader keeps"
    );
    assert!(matches!(info.map_type(), Ok(aya::maps::MapType::LpmTrie)));
}

#[test]
fn a_link_takes_from_advertisements_only_what_its_settings_let_it() {
    let defaults = Advertisements {
        accept: 1,
        forwarding: false,
        default_router: true,
        prefixes: true,
        autoconf: true,
        route_length: 0,
        mtu: true,
        least_hop_limit: 1,
    };
    assert_eq!(
        defaults.taken().into_iter().collect::<Vec<_>>(),
        [
            Advertised::DefaultRoute,
            Advertised::Address,
            Advertised::OnLinkRoutes,
            Advertised::Mtu,
            Advertised::HopLimit,
        ],
        "a fresh link takes a default route, an address, routes, its MTU and its hop limit"
    );
    let installed = Advertisements {
        default_router: false,
        prefixes: false,
        mtu: false,
        ..defaults
    };
    assert!(
        Advertisements {
            accept: 0,
            ..defaults
        }
        .taken()
        .is_empty(),
        "as the installer leaves a link: accept_ra 0"
    );
    assert!(
        !Advertisements {
            least_hop_limit: 256,
            ..defaults
        }
        .taken()
        .contains(&Advertised::HopLimit),
        "from 256 no hop limit is taken"
    );
    assert!(
        !Advertisements {
            default_router: false,
            ..defaults
        }
        .taken()
        .contains(&Advertised::HopLimit),
        "nor without a default route"
    );
    assert!(
        installed.taken().is_empty(),
        "a link that reads advertisements and takes nothing from them"
    );
    assert_eq!(
        Advertisements {
            autoconf: false,
            ..defaults
        }
        .taken()
        .into_iter()
        .collect::<Vec<_>>(),
        [
            Advertised::DefaultRoute,
            Advertised::OnLinkRoutes,
            Advertised::Mtu,
            Advertised::HopLimit
        ]
    );
    assert_eq!(
        Advertisements {
            route_length: 64,
            ..installed
        }
        .taken()
        .into_iter()
        .collect::<Vec<_>>(),
        [Advertised::Routes]
    );
    assert!(
        Advertisements {
            accept: 0,
            ..defaults
        }
        .taken()
        .is_empty(),
        "advertisements not read"
    );
    assert!(
        Advertisements {
            forwarding: true,
            ..defaults
        }
        .taken()
        .is_empty(),
        "a forwarding link reads them only at 2"
    );
    assert_eq!(
        Advertisements {
            accept: 2,
            forwarding: true,
            ..defaults
        }
        .taken(),
        defaults.taken()
    );
}

#[test]
fn routes_taken_from_advertisements_are_never_read_back_or_touched_as_the_speakers() {
    use crate::link::space::{namespaced_at, run_here};

    if !namespaced_at(
        "host::tests::routes_taken_from_advertisements_are_never_read_back_or_touched_as_the_speakers",
    ) {
        return;
    }
    run_here("ip", &["link", "set", "lo", "up"]);
    std::fs::write("/proc/sys/net/ipv6/conf/default/accept_dad", "0").expect("set");
    run_here(
        "ip",
        &[
            "link", "add", "left", "type", "veth", "peer", "name", "right",
        ],
    );
    run_here("ip", &["link", "set", "right", "up"]);
    run_here("ip", &["link", "set", "left", "up"]);
    run_here("ip", &["address", "add", "10.255.0.11/32", "dev", "lo"]);
    let advertised: [&[&str]; 3] = [
        &[
            "-6", "route", "add", "default", "via", "fe80::1", "dev", "left", "proto", "ra",
            "metric", "1024",
        ],
        &[
            "-6",
            "route",
            "add",
            "2001:db8:1::/64",
            "dev",
            "left",
            "proto",
            "ra",
        ],
        &[
            "-6",
            "route",
            "add",
            "2001:db8:2::/48",
            "via",
            "fe80::1",
            "dev",
            "left",
            "proto",
            "ra",
        ],
    ];
    for route in advertised {
        run_here("ip", route);
    }
    let shown = || {
        let out = std::process::Command::new("ip")
            .args(["-6", "route", "show", "proto", "ra"])
            .output()
            .expect("ip");
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    let before = shown();
    assert_eq!(before.lines().count(), 3, "{before}");
    let index = Netlink::open()
        .expect("netlink")
        .link_named("left")
        .expect("read")
        .expect("the link")
        .0;
    let endpoint = EndpointAddress::new(Ipv4Addr::new(10, 255, 0, 11)).expect("an endpoint");
    let mut table = KernelTable::open(endpoint).expect("a table");
    assert!(
        table.read().expect("read").is_empty(),
        "nothing of ours yet"
    );
    let block: Ipv4Net = "10.255.0.12/32".parse().expect("a block");
    let hops: Hops = [(index, "fe80::1".parse().expect("an address"))].into();
    table.put(block, &hops).expect("put");
    assert_eq!(
        table.read().expect("read"),
        BTreeMap::from([(block, hops)]),
        "only the speaker's own route is read back"
    );
    table.take(block).expect("taken");
    assert!(table.read().expect("read").is_empty());
    assert_eq!(shown(), before, "the advertised routes are as they were");
}

#[test]
#[ignore = "needs root: makes a BPF map; ./check runs it with sudo"]
fn as_root_the_far_endpoints_map_the_speaker_makes_is_the_shape_the_loader_keeps() {
    let pins = std::path::PathBuf::from(format!(
        "/sys/fs/bpf/virtax-fabric-endpoints-test-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&pins).expect("a pin directory in the bpffs");
    let made = EndpointsMap::make(&pins).and_then(|mut map| {
        map.put(Ipv4Addr::new(10, 255, 0, 12))?;
        map.read()
    });
    let info = aya::maps::MapInfo::from_pin(pins.join(ENDPOINTS));
    let _ = std::fs::remove_file(pins.join(ENDPOINTS));
    let _ = std::fs::remove_dir(&pins);
    assert_eq!(
        made.expect("made, pinned and written"),
        BTreeSet::from([Ipv4Addr::new(10, 255, 0, 12)])
    );
    let info = info.expect("pinned");
    assert_eq!(
        (
            info.key_size(),
            info.value_size(),
            info.max_entries(),
            info.map_flags()
        ),
        (4, 1, ENDPOINTS_SHAPE.entries, ENDPOINTS_SHAPE.flags),
        "the crate's shape, which the worker's loader keeps"
    );
    assert!(matches!(info.map_type(), Ok(aya::maps::MapType::Hash)));
}

#[test]
fn a_map_that_refuses_for_want_of_room_is_said_full() {
    let refusal = |code| {
        MapError::SyscallError(aya::sys::SyscallError {
            call: "bpf_map_update_elem",
            io_error: io::Error::from_raw_os_error(code),
        })
    };
    for code in [libc::E2BIG, libc::ENOSPC] {
        assert_eq!(refused(refusal(code), 7).kind(), io::ErrorKind::StorageFull);
    }
    assert_ne!(
        refused(refusal(libc::EPERM), 7).kind(),
        io::ErrorKind::StorageFull
    );
}
