use std::net::Ipv4Addr;

use tempfile::TempDir;
use virtax_cluster::Configuration;

use crate::one_host::{OneHost, Prefix, all_on_one, host_address, pick, place, seen};
use crate::render::render_all;
use crate::spec::ClusterSpec;
use crate::state::ClusterState;

const SINGLE_NODE: &str = include_str!("../single-node.example.toml");

/// What a host with a cluster's worker on it said: `ip -o -4 addr show`, `---`, `ip -4 route show table all`.
const A_HOST: &str = "1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever
2: ens3    inet 192.168.100.10/24 brd 192.168.100.255 scope global ens3\\       valid_lft forever preferred_lft forever
4: virtax-net0    inet 10.64.0.1/32 scope global virtax-net0\\       valid_lft forever preferred_lft forever
---
default via 192.168.100.1 dev ens3 proto static
10.64.0.2 dev virtax-net0 proto 157 scope link src 192.168.100.10
192.168.100.0/24 dev ens3 proto kernel scope link src 192.168.100.10
local 10.64.0.1 dev virtax-net0 table local proto kernel scope host src 10.64.0.1
local 127.0.0.0/8 dev lo table local proto kernel scope host src 127.0.0.1
local 127.0.0.1 dev lo table local proto kernel scope host src 127.0.0.1
broadcast 127.255.255.255 dev lo table local proto kernel scope link src 127.0.0.1
local 192.168.100.10 dev ens3 table local proto kernel scope host src 192.168.100.10
broadcast 192.168.100.255 dev ens3 table local proto kernel scope link src 192.168.100.10
";

fn machines() -> Vec<(Prefix, String)> {
    vec![(
        Prefix::parse("10.64.0.0/10").expect("a block"),
        "the machines' addresses".to_owned(),
    )]
}

fn range(text: &str) -> Prefix {
    Prefix::parse(text).expect("a range")
}

#[test]
fn a_host_s_addresses_and_routes_are_read_and_its_default_route_left_out() {
    let seen = seen(A_HOST);
    assert_eq!(
        seen.addresses,
        [
            (range("127.0.0.1/8"), "lo".to_owned()),
            (range("192.168.100.10/24"), "ens3".to_owned()),
            (range("10.64.0.1/32"), "virtax-net0".to_owned()),
        ]
    );
    assert_eq!(seen.routes.len(), 8, "{:?}", seen.routes);
    assert!(
        seen.routes
            .contains(&(range("10.64.0.2/32"), "virtax-net0".to_owned()))
    );
    assert!(
        seen.routes
            .iter()
            .all(|(to, _)| !to.meets(range("8.8.8.8/32"))),
        "no default route"
    );
    assert_eq!(pick(&seen, &machines()), Ok(range("10.255.255.248/29")));
}

#[test]
fn the_first_range_that_meets_nothing_of_the_host_is_picked() {
    let host = |more_addresses: &str, more_routes: &str| {
        seen(&format!(
            "2: ens3    inet 192.0.2.10/24 scope global ens3\n{more_addresses}---\n192.0.2.0/24 dev ens3 proto kernel\n{more_routes}"
        ))
    };
    assert_eq!(
        pick(
            &host("3: wg0    inet 10.255.255.250/32 scope global wg0\n", ""),
            &machines()
        ),
        Ok(range("172.31.255.248/29")),
        "an address of the host in the first"
    );
    assert_eq!(
        pick(
            &host("", "10.0.0.0/8 via 192.0.2.1 dev ens3\n"),
            &machines()
        ),
        Ok(range("172.31.255.248/29")),
        "a route of the host over the first"
    );
    assert_eq!(
        pick(
            &host("", ""),
            &[(range("10.0.0.0/8"), "the machines' addresses".to_owned())]
        ),
        Ok(range("172.31.255.248/29")),
        "the machines' addresses over the first"
    );
    assert_eq!(
        pick(
            &host(
                "",
                "10.0.0.0/8 via 192.0.2.1 dev ens3\n172.16.0.0/12 dev docker0\nunreachable 192.168.0.0/16\n"
            ),
            &machines()
        ),
        Err(vec![
            "10.255.255.248/29 meets the host's route to 10.0.0.0/8 on ens3".to_owned(),
            "172.31.255.248/29 meets the host's route to 172.16.0.0/12 on docker0".to_owned(),
            "192.168.255.248/29 meets the host's route to 192.168.0.0/16".to_owned(),
        ]),
        "none free: each named with what it meets"
    );
}

#[test]
fn the_range_the_host_already_carries_for_its_nodes_is_kept() {
    let host = seen(
        "2: ens3    inet 192.0.2.10/24 scope global ens3\n7: vx-ing    inet 172.31.255.249/29 scope global vx-ing\n8: vx-ing    inet 172.31.255.251/29 scope global vx-ing\n---\n172.31.255.248/29 dev vx-ing proto kernel\n",
    );
    assert_eq!(pick(&host, &machines()), Ok(range("172.31.255.248/29")));
}

#[test]
fn nodes_are_on_one_host_when_their_hosts_say_one_host() {
    assert!(all_on_one(&[
        "machine abc 1",
        "machine abc 1",
        "machine abc 1"
    ]));
    assert!(!all_on_one(&[
        "machine abc 1",
        "machine abd 1",
        "machine abc 1"
    ]));
    assert!(
        !all_on_one(&["machine abc 1", "machine abc 2"]),
        "one machine id, two boots: two hosts cloned alike"
    );
    assert!(
        !all_on_one(&["machine abc 1"]),
        "one node is no single node of three"
    );
    assert!(
        !all_on_one(&["node c", "node c"]),
        "a host that says nothing of itself is a host of its own"
    );
}

#[test]
fn a_single_node_s_nodes_take_their_own_addresses_and_the_api_stays_on_the_host_s() {
    let mut spec = ClusterSpec::parse(SINGLE_NODE).expect("the single-node starter");
    let host = host_address(&spec).expect("one address");
    assert_eq!(host, Ipv4Addr::new(192, 0, 2, 10));
    let one = OneHost {
        host,
        range: range("10.255.255.248/29"),
    };
    place(&mut spec, one).expect("placed");
    spec.validate().expect("still a cluster");
    assert_eq!(spec.worker[0].at, Ipv4Addr::new(10, 255, 255, 249));
    assert_eq!(spec.ingress[0].at, "10.255.255.250");
    assert_eq!(spec.control[0].at, "10.255.255.251");
    assert_eq!(
        spec.ingress[0].addresses,
        ["192.0.2.10"],
        "the outside address is the host's"
    );
    let temp = TempDir::new().expect("a directory");
    let state = ClusterState::load_or_init(temp.path(), true).expect("a state");
    let rendered = render_all(&spec, &state).expect("rendered and read back");
    let control: Configuration =
        toml::from_str(&rendered.controls[0].control_toml).expect("control reads it");
    assert_eq!(control.own.at.as_str(), "10.255.255.251");
    assert_eq!(control.own.listen.to_string(), "10.255.255.251");
    assert_eq!(
        control.own.api_listen.map(|at| at.to_string()).as_deref(),
        Some("192.0.2.10:7400"),
        "vx and the SDKs reach the API at the host's own address"
    );
    assert_eq!(
        control
            .common
            .controls
            .iter()
            .map(|control| control.at.as_str())
            .collect::<Vec<_>>(),
        ["10.255.255.251"]
    );
    let worker: Configuration =
        toml::from_str(&rendered.workers[0].worker_toml).expect("the worker reads it");
    assert_eq!(worker.own.at.as_str(), "10.255.255.249");
    let ingress: Configuration =
        toml::from_str(&rendered.ingress[0].ingress_toml).expect("the ingress reads it");
    assert_eq!(ingress.own.at.as_str(), "10.255.255.250");
}

#[test]
fn an_api_listen_the_file_says_is_kept_on_a_single_node() {
    let with = SINGLE_NODE.replacen(
        "name = \"ctl-0\"\n",
        "name = \"ctl-0\"\napi_listen = \"192.0.2.10:8400\"\n",
        1,
    );
    let mut spec = ClusterSpec::parse(&with).expect("valid");
    place(
        &mut spec,
        OneHost {
            host: Ipv4Addr::new(192, 0, 2, 10),
            range: range("10.255.255.248/29"),
        },
    )
    .expect("placed");
    assert_eq!(
        spec.control[0]
            .api_listen
            .map(|at| at.to_string())
            .as_deref(),
        Some("192.0.2.10:8400")
    );
}

#[test]
fn nodes_on_one_host_that_say_different_addresses_are_refused_by_name() {
    let with = SINGLE_NODE.replacen(
        "name = \"worker-0\"\n",
        "name = \"worker-0\"\nat = \"192.0.2.11\"\n",
        1,
    );
    let spec = ClusterSpec::parse(&with).expect("the file alone is valid");
    let refused = format!("{:#}", host_address(&spec).expect_err("refused"));
    assert!(
        refused.starts_with(
            "the nodes of this file are all on one host but do not say one address: 'ctl-0' says 192.0.2.10 and 'worker-0' says 192.0.2.11"
        ),
        "{refused}"
    );
}

#[test]
fn a_single_node_s_network_is_given_its_card_addresses_and_spans_and_its_nodes_their_flags() {
    let mut spec = ClusterSpec::parse(&SINGLE_NODE.replace(
        "only = [{ from = 30000, to = 32767 }]",
        "only = [{ from = 30000, to = 32767 }, { from = 25565, to = 25565 }]",
    ))
    .expect("the single-node starter");
    place(
        &mut spec,
        OneHost {
            host: Ipv4Addr::new(192, 0, 2, 10),
            range: range("10.255.255.248/29"),
        },
    )
    .expect("placed");
    let single = spec.single_node.as_ref().expect("a single node");
    assert_eq!(
        single.env(),
        "VIRTAX_SINGLE_NODE_ARGS=\"--card eth0 --address 192.0.2.10 --worker-at 10.255.255.249 --ingress-at 10.255.255.250 --control-at 10.255.255.251 --prefix 29 --public-ports 30000-32767 --public-ports 25565-25565\"\n"
    );
    let temp = TempDir::new().expect("a directory");
    let state = ClusterState::load_or_init(temp.path(), true).expect("a state");
    let rendered = render_all(&spec, &state).expect("rendered");
    assert_eq!(
        rendered.workers[0].worker_env,
        "VIRTAX_WORKER_ARGS=\"--outside eth0 --public-ports 30000-32767 --public-ports 25565-25565 --single-node-pins /sys/fs/bpf/virtax-single-node\"\n"
    );
    assert_eq!(
        rendered.ingress[0].ingress_env,
        "VIRTAX_INGRESS_ARGS=\"--edge vx-ing0 --pins /sys/fs/bpf/virtax-ingress --single-node-pins /sys/fs/bpf/virtax-single-node\"\n"
    );
}

#[test]
fn a_single_node_without_the_worker_s_card_is_refused() {
    let mut spec =
        ClusterSpec::parse(&SINGLE_NODE.replace("outside = \"eth0\"\n", "")).expect("valid alone");
    let refused = format!(
        "{:#}",
        place(
            &mut spec,
            OneHost {
                host: Ipv4Addr::new(192, 0, 2, 10),
                range: range("10.255.255.248/29"),
            },
        )
        .expect_err("refused")
    );
    assert!(
        refused.starts_with("a single node needs the worker's outside"),
        "{refused}"
    );
}

#[test]
fn spans_that_cover_the_host_s_whole_local_port_range_leave_it_no_port_of_its_own() {
    use crate::one_host::{leaves_local_ports, local_port_range, spans};
    assert_eq!(local_port_range("32768\t60999\n"), Some((32768, 60999)));
    assert_eq!(local_port_range("60999 32768"), None);
    assert!(leaves_local_ports((32768, 60999), &[(30000, 32767)]));
    assert!(leaves_local_ports((32768, 60999), &[(10000, 60998)]));
    assert!(!leaves_local_ports((32768, 60999), &[(10000, 65535)]));
    assert!(!leaves_local_ports((32768, 60999), &[(1, 65535)]));
    let spec = ClusterSpec::parse(SINGLE_NODE).expect("the starter");
    assert_eq!(spans(&spec, Ipv4Addr::new(192, 0, 2, 10)), [(30000, 32767)]);
    assert_eq!(spans(&spec, Ipv4Addr::new(192, 0, 2, 11)), []);
    let whole = SINGLE_NODE.replace("only = [{ from = 30000, to = 32767 }]\n", "");
    let spec = ClusterSpec::parse(&whole).expect("a range with no only");
    assert_eq!(spans(&spec, Ipv4Addr::new(192, 0, 2, 10)), [(1, 65535)]);
}

#[test]
fn a_range_is_not_picked_where_it_meets_a_range_of_the_cluster() {
    use crate::one_host::cluster_blocks;
    let spec = ClusterSpec::parse(&SINGLE_NODE.replace(
        "blocks = [\"192.0.2.10/32\"]\nonly",
        "blocks = [\"10.255.255.250/32\"]\nonly",
    ))
    .expect("valid");
    let empty = seen("");
    assert_eq!(
        pick(&empty, &cluster_blocks(&spec).expect("blocks")),
        Ok(range("172.31.255.248/29"))
    );
}

#[test]
fn a_single_node_s_host_is_given_its_file_and_every_host_of_another_cluster_has_it_removed() {
    use crate::one_host::single_node_files;
    let mut spec = ClusterSpec::parse(SINGLE_NODE).expect("the starter");
    place(
        &mut spec,
        OneHost {
            host: Ipv4Addr::new(192, 0, 2, 10),
            range: range("10.255.255.248/29"),
        },
    )
    .expect("placed");
    let env = spec.single_node.as_ref().expect("a single node").env();
    assert_eq!(
        single_node_files(&spec),
        [("ubuntu@192.0.2.10".to_owned(), Some(env))]
    );
    let edited = SINGLE_NODE.replacen(
        "name = \"worker-0\"\n",
        "name = \"worker-0\"\nssh = \"ubuntu@192.0.2.20\"\nat = \"192.0.2.20\"\n",
        1,
    );
    let spec = ClusterSpec::parse(&edited).expect("a file edited to two hosts");
    assert_eq!(
        single_node_files(&spec),
        [
            ("ubuntu@192.0.2.10".to_owned(), None),
            ("ubuntu@192.0.2.20".to_owned(), None),
        ],
        "the host that was a single node has the file removed, and so the network taken off"
    );
}

/// The run writes nothing to a host before its last refusal: the single node's file is written after the check of
/// the only worker's machines, and no host file is written in `run` before the control nodes' install.
#[test]
fn a_single_node_s_file_is_written_after_the_last_refusal() {
    let up = include_str!("up.rs");
    let run = &up[up.find("pub async fn run(").expect("run")..];
    let run = &run[..run.find("\n}\n").expect("run ends")];
    let at = |step: &str| run.find(step).unwrap_or_else(|| panic!("run takes {step}"));
    let first_change = at("single_node_files(");
    for refusal in [
        "preflight(",
        "one_host::look(",
        "rules_followed(",
        "somewhere_to_move(",
    ] {
        assert!(
            at(refusal) < first_change,
            "{refusal} comes before the file"
        );
    }
    assert!(first_change < at("install_controls("));
    assert!(
        !run[..at("install_controls(")].contains("write_root_file"),
        "no host is written before the control nodes' install but the single node's file"
    );
}

/// The set-up's spans and the worker's are one fact given twice: both are made from the one list of spans.
#[test]
fn the_set_up_and_the_worker_are_given_the_same_spans() {
    let mut spec = ClusterSpec::parse(&SINGLE_NODE.replace(
        "only = [{ from = 30000, to = 32767 }]",
        "only = [{ from = 30000, to = 32767 }, { from = 25565, to = 25565 }]",
    ))
    .expect("valid");
    place(
        &mut spec,
        OneHost {
            host: Ipv4Addr::new(192, 0, 2, 10),
            range: range("10.255.255.248/29"),
        },
    )
    .expect("placed");
    let spans = |text: &str| -> Vec<String> {
        let words: Vec<&str> = text.split_whitespace().collect();
        words
            .windows(2)
            .filter(|pair| pair[0] == "--public-ports")
            .map(|pair| pair[1].trim_end_matches('"').to_owned())
            .collect()
    };
    let set_up = spans(&spec.single_node.as_ref().expect("a single node").env());
    let temp = TempDir::new().expect("a directory");
    let state = ClusterState::load_or_init(temp.path(), true).expect("a state");
    let worker = spans(&render_all(&spec, &state).expect("rendered").workers[0].worker_env);
    assert_eq!(set_up, ["30000-32767", "25565-25565"]);
    assert_eq!(worker, set_up);
}

#[test]
fn a_host_whose_firewalls_would_drop_the_single_node_is_warned_with_what_to_add() {
    use crate::one_host::firewall_warnings;
    let spans = [(30000, 32767), (25565, 25565)];
    assert!(
        firewall_warnings(
            "ufw Status: inactive\nforward -P FORWARD ACCEPT\n",
            &spans,
            "10.64.0.0/10"
        )
        .is_empty(),
        "nothing is said of a host that lets it all through"
    );
    assert!(
        firewall_warnings("ufw \nforward \n", &spans, "10.64.0.0/10").is_empty(),
        "nor of one without ufw or iptables"
    );
    let warned = firewall_warnings(
        "ufw Status: active\nforward -P FORWARD DROP\n",
        &spans,
        "10.64.0.0/10",
    );
    assert_eq!(warned.len(), 2);
    assert!(
        warned[0].starts_with("ufw is on: with its defaults it drops"),
        "{}",
        warned[0]
    );
    for rule in [
        "ufw allow 7400/tcp",
        "ufw allow 30000:32767/tcp",
        "ufw allow 25565/udp",
        "ufw allow in on vx-ing",
        "ufw allow from 10.64.0.0/10",
        "ufw route allow out on vx-ing",
        "ufw route allow to 10.64.0.0/10",
    ] {
        assert!(warned[0].contains(rule), "{rule}: {}", warned[0]);
    }
    assert!(
        warned[1].contains("iptables -I FORWARD -s 10.64.0.0/10 -j ACCEPT")
            && warned[1].contains("gone at the host's next start unless kept"),
        "without Docker, its chain is not offered: {}",
        warned[1]
    );
    let with_docker = firewall_warnings(
        "ufw Status: inactive\nforward -P FORWARD DROP\ndocker-user -N DOCKER-USER\n",
        &spans,
        "10.64.0.0/10",
    );
    assert_eq!(with_docker.len(), 1);
    assert!(
        with_docker[0].contains("iptables -I DOCKER-USER -s 10.64.0.0/10 -j ACCEPT"),
        "{}",
        with_docker[0]
    );
}

/// What `ss -Htlnp`, `---` and `ss -Hulnp` said on a single node's host, its nodes running.
const SOCKETS: &str = r#"LISTEN 0      4096    127.0.0.53%lo:53    0.0.0.0:* users:(("systemd-resolve",pid=520,fd=15))
LISTEN 0      4096          0.0.0.0:22    0.0.0.0:* users:(("sshd",pid=1464,fd=3),("systemd",pid=1,fd=166))
LISTEN 0      128    10.255.255.251:7400  0.0.0.0:* users:(("virtax-control",pid=1017,fd=17))
LISTEN 0      128    192.168.100.10:7400  0.0.0.0:* users:(("virtax-control",pid=1017,fd=18))
LISTEN 0      128    10.255.255.249:7402  0.0.0.0:* users:(("virtax-worker",pid=1099,fd=68))
LISTEN 0      4096             [::]:22       [::]:* users:(("sshd",pid=1464,fd=4),("systemd",pid=1,fd=167))
---
UNCONN 0      0                10.64.0.1:53   0.0.0.0:* users:(("virtax-worker",pid=1099,fd=73))
UNCONN 0      0      192.168.100.10%ens3:68   0.0.0.0:* users:(("systemd-network",pid=646,fd=11))
UNCONN 0      0                  0.0.0.0:6082 0.0.0.0:*
"#;

#[test]
fn spans_that_take_a_port_the_host_listens_on_are_named_with_its_program() {
    use crate::one_host::{listening, taken_ports};
    let sockets = listening(SOCKETS);
    let host = Ipv4Addr::new(192, 168, 100, 10);
    assert!(
        taken_ports(&sockets, &[(30000, 32767)], host).is_empty(),
        "the starter's span takes nothing of the host's"
    );
    assert_eq!(
        taken_ports(&sockets, &[(22, 22)], host),
        ["sshd on 0.0.0.0:22/tcp"],
        "sshd's socket on [::] alone is IPv6's"
    );
    assert_eq!(
        taken_ports(&sockets, &[(60, 100)], host),
        ["systemd-network on 192.168.100.10:68/udp"]
    );
    assert_eq!(
        taken_ports(&sockets, &[(6082, 6082)], host),
        ["the kernel on 0.0.0.0:6082/udp"]
    );
    assert!(
        taken_ports(&sockets, &[(53, 53), (7402, 7402)], host).is_empty(),
        "what listens at addresses of its own is not the host address's"
    );
}

#[test]
fn a_single_node_s_range_for_ports_names_its_ports_and_none_of_the_api_s_or_the_console_s() {
    let one = OneHost {
        host: Ipv4Addr::new(192, 0, 2, 10),
        range: range("10.255.255.248/29"),
    };
    let refused = |text: &str| {
        let mut spec = ClusterSpec::parse(text).expect("the file alone is valid");
        format!("{:#}", place(&mut spec, one).expect_err("refused"))
    };
    let unbounded = SINGLE_NODE.replace("only = [{ from = 30000, to = 32767 }]\n", "");
    assert!(
        refused(&unbounded).starts_with(
            "the range for ports 'ports' on the host's address says no only, so it would give out every port of the address, the host's own ssh server among them"
        ),
        "{}",
        refused(&unbounded)
    );
    let api = SINGLE_NODE.replace(
        "only = [{ from = 30000, to = 32767 }]",
        "only = [{ from = 7000, to = 7450 }]",
    );
    assert_eq!(
        refused(&api),
        "the range for ports gives out 7000-7450 of the host's address, which holds the API's port 7400: give out ports apart from it"
    );
    let console = SINGLE_NODE.replace(
        "only = [{ from = 30000, to = 32767 }]",
        "only = [{ from = 30000, to = 32767 }, { from = 7480, to = 7480 }]",
    );
    assert!(refused(&console).contains("which holds the console's port 7480"));
}

#[test]
fn a_host_where_firewalld_runs_is_warned_with_the_firewall_cmd_lines_that_let_the_single_node_through()
 {
    use crate::one_host::firewall_warnings;
    let spans = [(30000, 32767), (25565, 25565)];
    assert!(
        firewall_warnings(
            "ufw \nforward \nfirewalld not running\n",
            &spans,
            "10.64.0.0/10"
        )
        .is_empty(),
        "firewalld that does not run drops nothing"
    );
    let warned = firewall_warnings(
        "ufw \nforward -P FORWARD ACCEPT\nfirewalld running\n",
        &spans,
        "10.64.0.0/10",
    );
    assert_eq!(
        warned,
        [
            "firewalld runs: its zone for the host's card lets in only the services it names, so it drops, with no word, the API's callers, what reaches the public ports and hosts, and what machines send out; let them: firewall-cmd --permanent --add-port=7400/tcp --add-port=80/tcp --add-port=443/tcp --add-port=30000-32767/tcp --add-port=30000-32767/udp --add-port=25565/tcp --add-port=25565/udp; firewall-cmd --permanent --zone=trusted --add-interface=vx-ing; firewall-cmd --permanent --zone=trusted --add-source=10.64.0.0/10; firewall-cmd --reload"
        ]
    );
}
