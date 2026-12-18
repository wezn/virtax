use super::*;

const BLOCK: &str = "10.64.0.0/10";

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

fn evpn(vni: u32, import: &[&str], export: &[&str]) -> model::Extern {
    model::Extern {
        kind: Some(model::extern_::Kind::Evpn(model::Evpn {
            vni,
            import: import.iter().map(|target| String::from(*target)).collect(),
            export: export.iter().map(|target| String::from(*target)).collect(),
        })),
    }
}

fn connected(state: &mut State, id: &str, range: Option<&str>, vni: u32) -> Outcome {
    apply_to(
        state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from(id),
            range: range.map(String::from),
            extern_: Some(evpn(vni, &["65000:1"], &["65000:2"])),
            own: Some(String::from(BLOCK)),
            ..Default::default()
        })),
    )
}

fn own(state: &mut State, id: &str, range: Option<&str>) -> Outcome {
    apply_to(
        state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from(id),
            range: range.map(String::from),
            ..Default::default()
        })),
    )
}

fn refused(outcome: &Outcome) -> &Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(_) => panic!("done: {outcome:?}"),
    }
}

fn done<M: Message + Default>(outcome: &Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().expect("the answer reads"),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn worker(state: &mut State, name: &str) {
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::proto::Applies { from: 5, to: 7 }),
        })),
    ));
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus: 8,
            memory_total: 16 << 30,
            ..Default::default()
        })),
    ));
    built(state, name, 7);
}

/// `name` says its build applies the fifth rules to `to`.
fn built(state: &mut State, name: &str, to: u32) {
    done::<proto::Noted>(&apply_to(
        state,
        change(Change::Built(proto::Built {
            node: String::from(name),
            build: format!("b{to}"),
            applies: Some(crate::proto::Applies { from: 5, to }),
            size: None,
        })),
    ));
}

fn endpoint(state: &mut State, name: &str, up: bool) -> Outcome {
    apply_to(
        state,
        change(Change::EndpointSaid(proto::EndpointSaid {
            node: String::from(name),
            endpoint: Some(proto::EndpointSeen {
                r#as: 4_200_001_021,
                endpoint: String::from("192.0.2.21"),
                links: vec![
                    proto::LinkSeen {
                        link: String::from("ens6f0np0"),
                        up: false,
                    },
                    proto::LinkSeen {
                        link: String::from("ens6f1np1"),
                        up,
                    },
                ],
            }),
        })),
    )
}

fn disk(state: &mut State, id: &str) {
    done::<model::Disk>(&apply_to(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            size: 1 << 30,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
            ..Default::default()
        })),
    ));
    let _ = apply_to(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Ready(proto::ReadyDisk {
                disk: String::from(id),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    );
}

fn net(network: &str, address: &str) -> proto::NewDevice {
    proto::NewDevice {
        kind: Some(proto::new_device::Kind::Net(proto::NewNet {
            name: format!("eth-{network}"),
            network: String::from(network),
            address: String::from(address),
            pick_from: String::from(BLOCK),
            ..Default::default()
        })),
    }
}

fn machine(state: &mut State, id: &str, nets: Vec<proto::NewDevice>, on: &str) -> Outcome {
    disk(state, &format!("{id}-disk"));
    apply_to(
        state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: format!("{id}-disk"),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 28,
                        most: None,
                    }),
                })),
            }),
            devices: nets,
            on: String::from(on),
            ..Default::default()
        })),
    )
}

fn addresses(placed: &proto::Placed) -> Vec<(Option<u32>, String)> {
    nets(placed.shape.as_ref())
        .map(|net| (net.scope, net.address.clone().unwrap_or_default()))
        .collect()
}

#[test]
fn below_the_seventh_rules_a_network_is_made_as_before_whatever_the_change_says_of_a_fabric() {
    for rules in [5, 6] {
        let mut state = at(rules);
        let made: model::Network = done(&connected(&mut state, "n-1", None, 10042));
        assert_eq!(made.extern_, None, "rules {rules}");
        let kept = state.table::<Networks>().get(&String::from("n-1")).cloned();
        assert_eq!(kept.and_then(|kept| kept.extern_), None, "rules {rules}");
        let said = endpoint(&mut state, "w-1", true);
        assert_eq!(
            refused(&said).detail_type,
            "virtax.cluster.Malformed",
            "rules {rules}: an endpoint is a change of the seventh rules"
        );
    }
}

#[test]
fn a_connected_network_needs_a_range_outside_the_cluster_s_own_addresses() {
    let mut state = at(7);
    assert_eq!(
        refused(&connected(&mut state, "n-1", None, 10042)).detail_type,
        "virtax.machine.NoRangeGiven"
    );
    let inside = connected(&mut state, "n-1", Some("10.64.4.0/24"), 10042);
    assert_eq!(
        refused(&inside).detail_type,
        "virtax.machine.InOwnAddresses"
    );
    let detail: model::InOwnAddresses = refused(&inside).decode().expect("its detail");
    assert_eq!(detail.addresses, BLOCK);
    let made: model::Network = done(&connected(&mut state, "n-1", Some("172.16.4.0/24"), 10042));
    let Some(model::extern_seen::Kind::Evpn(seen)) = made.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("answered as connected");
    };
    assert_eq!(
        (seen.vni, seen.import, seen.export),
        (
            10042,
            vec![String::from("65000:1")],
            vec![String::from("65000:2")]
        )
    );
    assert_eq!(
        (seen.routes, seen.said),
        (Some(model::Routes::default()), None),
        "nothing seen is ever in what is agreed: zeros, and no time"
    );
}

#[test]
fn what_a_caller_says_of_the_fabric_is_judged_for_its_form() {
    let mut state = at(7);
    let try_with = |state: &mut State, extern_: model::Extern| {
        apply_to(
            state,
            change(Change::CreateNetwork(proto::CreateNetwork {
                id: String::from("n-x"),
                range: Some(String::from("172.16.0.0/24")),
                extern_: Some(extern_),
                own: Some(String::from(BLOCK)),
                ..Default::default()
            })),
        )
    };
    let seventeen: Vec<String> = (1..=17).map(|n| format!("1:{n}")).collect();
    let seventeen: Vec<&str> = seventeen.iter().map(String::as_str).collect();
    for (extern_, failure) in [
        (evpn(0, &["1:1"], &["1:1"]), "virtax.machine.NotAVni"),
        (
            evpn(16_777_216, &["1:1"], &["1:1"]),
            "virtax.machine.NotAVni",
        ),
        (evpn(1, &[], &["1:1"]), "virtax.machine.NoTargets"),
        (evpn(1, &["1:1"], &[]), "virtax.machine.NoTargets"),
        (
            evpn(1, &["70000:70000"], &["1:1"]),
            "virtax.machine.NotATarget",
        ),
        (evpn(1, &["1:1"], &["a:1"]), "virtax.machine.NotATarget"),
        (evpn(1, &["1"], &["1:1"]), "virtax.machine.NotATarget"),
        (evpn(1, &seventeen, &["1:1"]), "virtax.machine.OverLimit"),
        (evpn(1, &["1:1"], &seventeen), "virtax.machine.OverLimit"),
    ] {
        assert_eq!(
            refused(&try_with(&mut state, extern_.clone())).detail_type,
            failure,
            "{extern_:?}"
        );
    }
    for target in ["65535:4294967295", "4294967295:65535", "0:0"] {
        assert!(fabric::is_target(target), "{target}");
    }
    for target in ["65536:65536", "4294967296:1", ":1", "1:", "+1:1", "1:1:1"] {
        assert!(!fabric::is_target(target), "{target}");
    }
}

#[test]
fn targets_are_counted_by_value_as_the_fabric_counts_them_and_kept_as_written() {
    let mut state = at(7);
    let sixteen: Vec<String> = (1..=16).map(|n| format!("1:{n}")).collect();
    let mut written: Vec<&str> = sixteen.iter().map(String::as_str).collect();
    written.extend(["01:1", "1:01", "1:1"]);
    let made = apply_to(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from("n-x"),
            range: Some(String::from("172.16.0.0/24")),
            extern_: Some(evpn(1, &written, &written)),
            own: Some(String::from(BLOCK)),
            ..Default::default()
        })),
    );
    let made: model::Network = done(&made);
    let Some(model::extern_seen::Kind::Evpn(kept)) = made.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("connected");
    };
    assert_eq!(
        kept.import, written,
        "sixteen targets, three of them written twice, are taken and kept as written"
    );
    assert_eq!(kept.export, written);
}

#[test]
fn a_range_and_an_address_are_one_network_s_and_one_net_s_within_their_scope_alone() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<model::Network>(&connected(&mut state, "b", Some("172.16.4.0/24"), 10043));
    assert_eq!(
        refused(&connected(&mut state, "c", Some("172.16.4.128/25"), 10042)).detail_type,
        "virtax.machine.RangeTaken",
        "within one routed network, as within the cluster"
    );
    done::<model::Network>(&own(&mut state, "mine", None));
    done::<model::Network>(&connected(&mut state, "d", Some("172.16.9.0/24"), 10044));
    let one: proto::Placed = done(&machine(&mut state, "m-1", vec![net("a", "")], ""));
    let two: proto::Placed = done(&machine(&mut state, "m-2", vec![net("b", "")], ""));
    assert_eq!(addresses(&one), [(Some(10042), String::from("172.16.4.0"))]);
    assert_eq!(
        addresses(&two),
        [(Some(10043), String::from("172.16.4.0"))],
        "the same address in another scope is no hindrance"
    );
    let taken = machine(&mut state, "m-3", vec![net("a", "172.16.4.0")], "");
    assert_eq!(refused(&taken).detail_type, "virtax.machine.AddressTaken");
    let mine: proto::Placed = done(&machine(&mut state, "m-4", vec![net("mine", "")], ""));
    assert_eq!(addresses(&mine), [(None, String::from("10.64.0.2"))]);
    let both: proto::Placed = done(&machine(
        &mut state,
        "m-5",
        vec![net("d", "172.16.9.9"), net("mine", "172.16.9.9")],
        "",
    ));
    assert_eq!(
        addresses(&both),
        [
            (Some(10044), String::from("172.16.9.9")),
            (None, String::from("172.16.9.9"))
        ],
        "one machine may have one address in two scopes"
    );
}

#[test]
fn a_connected_network_s_targets_change_whole_and_a_network_of_the_cluster_s_own_never_connects() {
    let mut state = at(7);
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<model::Network>(&own(&mut state, "mine", None));
    let update = |state: &mut State, network: &str, import: Option<&[&str]>| {
        apply_to(
            state,
            change(Change::UpdateNetwork(proto::UpdateNetwork {
                network: String::from(network),
                described: None,
                extern_: Some(model::ExternChange {
                    kind: Some(model::extern_change::Kind::Evpn(model::EvpnChange {
                        import: import.map(|targets| model::Targets {
                            targets: targets.iter().map(|target| String::from(*target)).collect(),
                        }),
                        export: None,
                    })),
                }),
            })),
        )
    };
    assert_eq!(
        refused(&update(&mut state, "mine", Some(&["1:1"]))).detail_type,
        "virtax.machine.NotConnected"
    );
    assert_eq!(
        refused(&update(&mut state, "a", Some(&[]))).detail_type,
        "virtax.machine.NoTargets"
    );
    let changed: model::Network = done(&update(&mut state, "a", Some(&["65000:9", "65000:8"])));
    let Some(model::extern_seen::Kind::Evpn(seen)) =
        changed.extern_.and_then(|extern_| extern_.kind)
    else {
        panic!("still connected");
    };
    assert_eq!(seen.import, ["65000:9", "65000:8"]);
    assert_eq!(seen.export, ["65000:2"], "a list not given stays as it was");
    assert_eq!(seen.vni, 10042);
}

#[test]
fn a_machine_of_a_connected_network_goes_only_on_a_worker_whose_endpoint_has_a_session_up() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    worker(&mut state, "w-2");
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    let nowhere = machine(&mut state, "m-1", vec![net("a", "")], "w-1");
    no_session(&nowhere);
    done::<proto::Noted>(&endpoint(&mut state, "w-2", false));
    let down = machine(&mut state, "m-2", vec![net("a", "")], "");
    no_session(&down);
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    let placed: proto::Placed = done(&machine(&mut state, "m-3", vec![net("a", "")], ""));
    assert_eq!(placed.on.as_deref(), Some("w-2"));
    let plain: proto::Placed = done(&machine(&mut state, "m-4", Vec::new(), "w-1"));
    assert_eq!(
        plain.on.as_deref(),
        Some("w-1"),
        "a machine of no fabric goes anywhere"
    );
}

#[test]
fn a_running_machine_on_a_worker_with_no_session_up_is_not_given_a_connected_net() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<proto::Placed>(&machine(&mut state, "m-1", Vec::new(), "w-1"));
    let plugged = apply_to(
        &mut state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m-1"),
            device: Some(net("a", "")),
        })),
    );
    let refusal = refused(&plugged);
    assert_eq!(refusal.detail_type, "virtax.machine.NoEndpointThere");
    let detail: model::NoEndpointThere = refusal.decode().expect("its detail");
    assert_eq!(detail.node, "w-1");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    let plugged: proto::Placed = done(&apply_to(
        &mut state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m-1"),
            device: Some(net("a", "")),
        })),
    ));
    assert_eq!(
        addresses(&plugged),
        [(Some(10042), String::from("172.16.4.0"))]
    );
}

#[test]
fn a_worker_s_endpoint_is_kept_as_it_last_said_and_none_takes_it_away() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    let member = |state: &State| {
        state
            .table::<Members>()
            .get(&String::from("w-1"))
            .and_then(|member| member.endpoint.clone())
    };
    assert!(member(&state).is_some_and(|endpoint| endpoint.links[1].up));
    done::<proto::Noted>(&apply_to(
        &mut state,
        change(Change::EndpointSaid(proto::EndpointSaid {
            node: String::from("w-1"),
            endpoint: None,
        })),
    ));
    assert_eq!(member(&state), None);
    assert_eq!(
        refused(&endpoint(&mut state, "nobody", true)).detail_type,
        "virtax.cluster.NoSuchNode"
    );
}

#[test]
fn no_port_host_or_gateway_is_pointed_at_a_net_of_a_connected_network() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<model::Network>(&own(&mut state, "mine", None));
    done::<proto::Placed>(&machine(
        &mut state,
        "m-1",
        vec![net("a", ""), net("mine", "")],
        "",
    ));
    done::<proto::Placed>(&machine(&mut state, "m-2", vec![net("mine", "")], ""));
    let port = |machine: &str, net: &str| proto::Target {
        machine: String::from(machine),
        net: String::from(net),
        port: 80,
    };
    let connected = public::target(&state, Some(&port("m-1", "eth-a"))).expect_err("refused");
    assert_eq!(connected.detail_type, "virtax.machine.NetConnected");
    let detail: model::NetConnected = connected.decode().expect("its detail");
    assert_eq!(
        (detail.machine.as_str(), detail.net.as_str()),
        ("m-1", "eth-a")
    );
    assert!(
        public::target(&state, Some(&port("m-1", "eth-mine"))).is_ok(),
        "the machine's net on a network of the cluster's own is reached as ever"
    );
    let host = |machine: &str| proto::HostTarget {
        machine: String::from(machine),
        port: 80,
    };
    assert_eq!(
        public::host_target(&state, Some(&host("m-1")))
            .expect_err("a host reaches a machine by its first net")
            .detail_type,
        "virtax.machine.NetConnected"
    );
    assert!(public::host_target(&state, Some(&host("m-2"))).is_ok());
    assert_eq!(
        public::landing(&state, Some(&String::from("m-1")))
            .expect_err("so does an SSH gateway")
            .detail_type,
        "virtax.machine.NetConnected"
    );
}

/// NoRoom, keeping its reason, its why saying in the spec's words that no
/// session is up: of every worker that could take it, or of the one named.
fn no_session(outcome: &Outcome) {
    let refusal = refused(outcome);
    assert_eq!(refusal.detail_type, "virtax.machine.NoRoom");
    assert_eq!(refusal.reason, "no worker has room for the machine");
    let detail: model::NoRoom = refusal.decode().expect("its detail");
    assert!(
        matches!(
            detail.why.as_deref(),
            Some(
                "no worker that could take it has an endpoint in the fabric with a session up"
                    | "its host has no endpoint in the fabric with a session up"
            )
        ),
        "{:?}",
        detail.why
    );
}

#[test]
fn of_a_connected_network_s_range_failures_the_first_in_the_spec_s_order_is_said() {
    let mut state = at(7);
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<model::Network>(&connected(&mut state, "b", Some("10.63.0.0/16"), 10043));
    let both = connected(&mut state, "c", Some("10.0.0.0/8"), 10043);
    assert_eq!(
        refused(&both).detail_type,
        "virtax.machine.RangeTaken",
        "taken within its scope and inside the cluster's own: RangeTaken comes first"
    );
    let none = connected(&mut state, "d", None, 10043);
    assert_eq!(refused(&none).detail_type, "virtax.machine.NoRangeGiven");
    let own = connected(&mut state, "e", Some("10.64.0.0/24"), 10044);
    assert_eq!(refused(&own).detail_type, "virtax.machine.InOwnAddresses");
}

fn plug(state: &mut State, machine: &str, device: proto::NewDevice) -> Outcome {
    apply_to(
        state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from(machine),
            device: Some(device),
        })),
    )
}

fn unplug(state: &mut State, machine: &str, name: &str) -> Outcome {
    apply_to(
        state,
        change(Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from(machine),
            name: String::from(name),
        })),
    )
}

fn host_at(state: &mut State, machine: &str) {
    state
        .put::<crate::state::Hosts>(proto::Host {
            id: format!("host-{machine}"),
            hostname: format!("{machine}.example.com"),
            to: Some(proto::HostTarget {
                machine: String::from(machine),
                port: 80,
            }),
            ..Default::default()
        })
        .expect("a fresh host");
}

fn port_at(state: &mut State, machine: &str, net: &str) {
    let Ok(_) = state.put::<crate::state::Ports>(proto::PublicPort {
        id: format!("port-{machine}"),
        to: Some(proto::Target {
            machine: String::from(machine),
            net: String::from(net),
            port: 80,
        }),
        ..Default::default()
    });
}

fn net_named(name: &str, network: &str) -> proto::NewDevice {
    proto::NewDevice {
        kind: Some(proto::new_device::Kind::Net(proto::NewNet {
            name: String::from(name),
            network: String::from(network),
            pick_from: String::from(BLOCK),
            ..Default::default()
        })),
    }
}

fn net_connected(outcome: &Outcome, net: &str) {
    let refusal = refused(outcome);
    assert_eq!(refusal.detail_type, "virtax.machine.NetConnected");
    let detail: model::NetConnected = refusal.decode().expect("its detail");
    assert_eq!(detail.net, net);
}

#[test]
fn no_plug_or_unplug_leaves_the_cluster_s_way_in_pointing_at_a_connected_net() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<model::Network>(&own(&mut state, "mine", None));

    done::<proto::Placed>(&machine(
        &mut state,
        "m-1",
        vec![net_named("eth-mine", "mine")],
        "",
    ));
    host_at(&mut state, "m-1");
    net_connected(
        &unplug(&mut state, "m-1", "eth-mine")
            .pipe_done_or(|| plug(&mut state, "m-1", net_named("eth-mine", "a"))),
        "eth-mine",
    );

    done::<proto::Placed>(&machine(
        &mut state,
        "m-2",
        vec![net_named("eth0", "mine"), net_named("eth1", "a")],
        "",
    ));
    host_at(&mut state, "m-2");
    net_connected(&unplug(&mut state, "m-2", "eth0"), "eth1");
    done::<proto::Placed>(&unplug(&mut state, "m-2", "eth1"));

    done::<proto::Placed>(&machine(
        &mut state,
        "m-3",
        vec![net_named("eth0", "mine")],
        "",
    ));
    port_at(&mut state, "m-3", "eth9");
    net_connected(&plug(&mut state, "m-3", net_named("eth9", "a")), "eth9");
    done::<proto::Placed>(&plug(&mut state, "m-3", net_named("eth8", "a")));

    done::<proto::Placed>(&machine(&mut state, "m-4", Vec::new(), ""));
    let Ok(_) = state.put::<crate::state::Gateways>(proto::KeptGateway {
        gateway: Some(proto::Gateway {
            id: String::from("gw-1"),
            to: Some(String::from("m-4")),
            ..Default::default()
        }),
        ..Default::default()
    });
    net_connected(&plug(&mut state, "m-4", net_named("eth0", "a")), "eth0");
    done::<proto::Placed>(&plug(&mut state, "m-4", net_named("eth0", "mine")));
    done::<proto::Placed>(&plug(&mut state, "m-4", net_named("eth1", "a")));
}

trait DoneOr {
    fn pipe_done_or(self, then: impl FnOnce() -> Outcome) -> Outcome;
}

impl DoneOr for Outcome {
    fn pipe_done_or(self, then: impl FnOnce() -> Outcome) -> Outcome {
        match self {
            Outcome::Done(_) => then(),
            refused => refused,
        }
    }
}

#[test]
fn an_endpoint_said_by_a_node_that_is_no_worker_is_refused_and_one_that_changes_nothing_writes_nothing()
 {
    let mut state = at(7);
    worker(&mut state, "w-1");
    done::<proto::Member>(&apply_to(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("ing-1"),
            at: String::from("10.0.0.8"),
            kind: proto::NodeKind::Ingress as i32,
            applies: Some(crate::proto::Applies { from: 5, to: 7 }),
        })),
    ));
    assert_eq!(
        refused(&endpoint(&mut state, "ing-1", true)).detail_type,
        "virtax.cluster.NotWorker"
    );
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    drop(state.take_touched());
    let cost = crate::state::cost_of(|| {
        done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    });
    assert_eq!(
        cost.written, 0,
        "the same endpoint said again writes nothing"
    );
}

#[test]
fn a_machine_of_a_connected_network_is_started_and_moved_only_where_a_session_is_up() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    worker(&mut state, "w-2");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    let made: proto::Placed = done(&machine(&mut state, "m-1", vec![net("a", "")], ""));
    assert_eq!(made.on.as_deref(), Some("w-1"));
    done::<proto::Placed>(&apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from("m-1"),
                to: Phase::Running as i32,
                on: String::from("w-1"),
            })),
            ..Default::default()
        })),
    ));

    let moved = apply_to(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m-1"),
            to: String::from("w-2"),
            ..Default::default()
        })),
    );
    no_session(&moved);

    let _ = apply_to(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m-1"),
            force: true,
            grace: 0,
        })),
    );
    let _ = apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from("m-1"),
                to: Phase::Stopped as i32,
                on: String::from("w-1"),
            })),
            ..Default::default()
        })),
    );
    done::<proto::Noted>(&endpoint(&mut state, "w-1", false));
    let start = |state: &mut State, on: &str| {
        apply_to(
            state,
            change(Change::StartMachine(proto::StartMachine {
                machine: String::from("m-1"),
                on: String::from(on),
            })),
        )
    };
    no_session(&start(&mut state, ""));
    no_session(&start(&mut state, "w-1"));
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    no_session(&start(&mut state, ""));
    let on = |state: &State| {
        state
            .table::<Machines>()
            .get(&String::from("m-1"))
            .and_then(|machine| machine.on.clone())
    };
    assert_eq!(
        on(&state),
        None,
        "w-1 holds its disk and has no session up: the answer says the session, not the disk"
    );
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    let _ = start(&mut state, "");
    assert_eq!(
        on(&state).as_deref(),
        Some("w-1"),
        "started where its disk is once that worker's session is up"
    );
}

#[test]
fn two_networks_of_one_routed_network_may_not_overlap_and_one_of_another_may() {
    let mut state = at(7);
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    assert_eq!(
        refused(&connected(&mut state, "b", Some("172.16.4.0/25"), 10042)).detail_type,
        "virtax.machine.RangeTaken"
    );
    let detail: model::RangeTaken =
        refused(&connected(&mut state, "b", Some("172.16.0.0/16"), 10042))
            .decode()
            .expect("its detail");
    assert_eq!(detail.network.as_deref(), Some("a"));
    done::<model::Network>(&connected(&mut state, "c", Some("172.16.0.0/16"), 10043));
}

#[test]
fn in_a_roll_a_worker_back_on_another_build_takes_machines_of_a_connected_network_at_once() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    worker(&mut state, "w-2");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    let made: proto::Placed = done(&machine(&mut state, "m-1", vec![net("a", "")], "w-1"));
    assert_eq!(made.on.as_deref(), Some("w-1"));
    done::<proto::Placed>(&apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from("m-1"),
                to: Phase::Running as i32,
                on: String::from("w-1"),
            })),
            ..Default::default()
        })),
    ));

    let back = crate::proposer::built_told(
        &state,
        "w-2",
        "b7-next",
        Some(crate::proto::Applies { from: 5, to: 7 }),
        None,
    )
    .expect("w-2's new build is told");
    done::<proto::Noted>(&apply_to(&mut state, change(Change::Built(back))));
    let member = |state: &State, name: &str| {
        state
            .table::<Members>()
            .get(&String::from(name))
            .map(|member| (member.build.clone(), member.applies))
    };
    assert_eq!(
        member(&state, "w-2"),
        Some((
            Some(String::from("b7-next")),
            Some(crate::proto::Applies { from: 5, to: 7 })
        )),
        "w-2 keeps a range on its new build"
    );
    assert_eq!(
        member(&state, "w-1").and_then(|(build, _)| build),
        Some(String::from("b7")),
        "while w-1 still runs the old one"
    );

    let placed: proto::Placed = done(&machine(&mut state, "m-2", vec![net("a", "")], "w-2"));
    assert_eq!(
        placed.on.as_deref(),
        Some("w-2"),
        "a machine of the connected network is placed on the worker already rolled"
    );
    let moved = apply_to(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m-1"),
            to: String::from("w-2"),
            ..Default::default()
        })),
    );
    assert!(
        matches!(moved, Outcome::Done(_)),
        "and one is moved there to empty the worker still to roll: {moved:?}"
    );
}

#[test]
fn a_worker_whose_build_cannot_follow_the_seventh_rules_is_never_named_for_a_connected_net() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    worker(&mut state, "w-2");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    built(&mut state, "w-2", 6);
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));

    let placed: proto::Placed = done(&machine(&mut state, "m-1", vec![net("a", "")], ""));
    assert_eq!(
        placed.on.as_deref(),
        Some("w-1"),
        "never the worker of an older build"
    );
    let named = machine(&mut state, "m-2", vec![net("a", "")], "w-2");
    let refusal = refused(&named);
    assert_eq!(refusal.detail_type, "virtax.machine.NoRoom");
    let detail: model::NoRoom = refusal.decode().expect("its detail");
    assert_eq!(
        detail.why.as_deref(),
        Some("it runs a build that does not know connected networks")
    );

    done::<proto::Placed>(&apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Transition(proto::Transition {
                machine: String::from("m-1"),
                to: Phase::Running as i32,
                on: String::from("w-1"),
            })),
            ..Default::default()
        })),
    ));
    let moved = apply_to(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m-1"),
            to: String::from("w-2"),
            ..Default::default()
        })),
    );
    assert_eq!(refused(&moved).detail_type, "virtax.machine.NoRoom");

    let plain: proto::Placed = done(&machine(&mut state, "m-3", Vec::new(), "w-2"));
    assert_eq!(
        plain.on.as_deref(),
        Some("w-2"),
        "a machine of no fabric goes there as ever"
    );
    let plugged = apply_to(
        &mut state,
        change(Change::PlugDevice(proto::PlugDevice {
            machine: String::from("m-3"),
            device: Some(net("a", "")),
        })),
    );
    assert_eq!(
        refused(&plugged).detail_type,
        "virtax.machine.NoEndpointThere"
    );

    built(&mut state, "w-1", 6);
    let nowhere = machine(&mut state, "m-4", vec![net("a", "")], "");
    assert_eq!(
        refused(&nowhere).detail_type,
        "virtax.machine.NoRoom",
        "a worker put back to an older build takes no more of them"
    );
    let detail: model::NoRoom = refused(&nowhere).decode().expect("its detail");
    assert_eq!(
        detail.why.as_deref(),
        Some("no worker that could take it runs a build that knows connected networks")
    );
    let member = state
        .table::<Members>()
        .get(&String::from("w-1"))
        .cloned()
        .expect("a member");
    assert_eq!(
        member.applies.map(|applies| applies.to),
        Some(6),
        "what the state shows of it: the rules its build says it applies"
    );
    assert!(!fabric::follows_seventh(&state, &member));
}

#[test]
fn a_machine_waiting_for_a_named_worker_says_the_session_and_is_settled_there_once_one_is_up() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    worker(&mut state, "w-2");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<proto::Placed>(&machine(&mut state, "m-1", vec![net("a", "")], ""));
    let report = |state: &mut State, reported: proto::reported::Reported| {
        let _ = apply_to(
            state,
            change(Change::Reported(proto::Reported {
                reported: Some(reported),
                ..Default::default()
            })),
        );
    };
    let to = |phase: Phase| {
        proto::reported::Reported::Transition(proto::Transition {
            machine: String::from("m-1"),
            to: phase as i32,
            on: String::from("w-1"),
        })
    };
    report(&mut state, to(Phase::Running));
    let _ = apply_to(
        &mut state,
        change(Change::StopMachine(proto::StopMachine {
            machine: String::from("m-1"),
            force: true,
            grace: 0,
        })),
    );
    report(&mut state, to(Phase::Stopped));
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    done::<proto::Wanted>(&apply_to(
        &mut state,
        change(Change::StartMachine(proto::StartMachine {
            machine: String::from("m-1"),
            on: String::from("w-2"),
        })),
    ));
    done::<proto::Noted>(&endpoint(&mut state, "w-2", false));
    report(
        &mut state,
        proto::reported::Reported::Dropped(proto::reported::Dropped {
            node: String::from("w-1"),
            volumes: vec![String::from("m-1-disk")],
        }),
    );
    let machine = |state: &State| {
        state
            .table::<Machines>()
            .get(&String::from("m-1"))
            .cloned()
            .expect("the machine")
    };
    assert_eq!(machine(&state).on, None);
    assert_eq!(
        machine(&state).waiting.as_deref(),
        Some("w-2 has no room for it: its host has no endpoint in the fabric with a session up"),
        "its waiting words say the session"
    );
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    assert_eq!(
        machine(&state).on.as_deref(),
        Some("w-2"),
        "settled on the worker it named once its session is up"
    );
}

#[test]
fn a_hibernated_machine_of_a_connected_network_wakes_only_where_a_session_is_up() {
    let mut state = at(7);
    worker(&mut state, "w-1");
    worker(&mut state, "w-2");
    done::<proto::Noted>(&endpoint(&mut state, "w-1", true));
    done::<model::Network>(&connected(&mut state, "a", Some("172.16.4.0/24"), 10042));
    done::<proto::Placed>(&machine(&mut state, "m-1", vec![net("a", "")], ""));
    let report = |state: &mut State, reported: proto::reported::Reported| {
        apply_to(
            state,
            change(Change::Reported(proto::Reported {
                reported: Some(reported),
                ..Default::default()
            })),
        )
    };
    let to = |phase: Phase| {
        proto::reported::Reported::Transition(proto::Transition {
            machine: String::from("m-1"),
            to: phase as i32,
            on: String::from("w-1"),
        })
    };
    done::<proto::Placed>(&report(&mut state, to(Phase::Running)));
    done::<proto::Wanted>(&apply_to(
        &mut state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m-1"),
        })),
    ));
    done::<proto::Noted>(&report(
        &mut state,
        proto::reported::Reported::Taken(proto::TakenHere {
            point: String::from("m-1.hibernate.1"),
            of: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 20,
                    layers: vec![String::from("m-1.a")],
                }],
                disks: Vec::new(),
            }),
            machine: String::from("m-1"),
        }),
    ));
    done::<proto::Noted>(&report(
        &mut state,
        proto::reported::Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at: 0,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::State(String::from(
                    "m-1.hibernate.1",
                ))),
            }),
            by: String::from("w-1"),
            also: Vec::new(),
        }),
    ));
    done::<proto::Noted>(&report(
        &mut state,
        proto::reported::Reported::Kept(String::from("m-1.hibernate.1")),
    ));
    done::<proto::Placed>(&report(&mut state, to(Phase::Hibernated)));
    let _ = report(
        &mut state,
        proto::reported::Reported::Dropped(proto::reported::Dropped {
            node: String::from("w-1"),
            volumes: vec![String::from("m-1-disk")],
        }),
    );
    done::<proto::Noted>(&endpoint(&mut state, "w-1", false));
    let wake = |state: &mut State, on: &str| {
        apply_to(
            state,
            change(Change::WakeMachine(proto::WakeMachine {
                machine: String::from("m-1"),
                on: String::from(on),
            })),
        )
    };
    no_session(&wake(&mut state, ""));
    no_session(&wake(&mut state, "w-2"));
    done::<proto::Noted>(&endpoint(&mut state, "w-2", true));
    let _ = wake(&mut state, "");
    let woken = state
        .table::<Machines>()
        .get(&String::from("m-1"))
        .and_then(|machine| machine.on.clone());
    assert_eq!(
        woken.as_deref(),
        Some("w-2"),
        "woken where a session is up and the build follows the seventh rules"
    );
}
