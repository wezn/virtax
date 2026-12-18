//! A worker's endpoint in an EVPN fabric as the cluster file says it: what
//! the cluster part says once and a worker's own table says anew, what is
//! refused before any host is looked at, what each node's configuration is
//! given, what two nodes on one host may say, and the starter file's lines.

use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use tempfile::TempDir;
use virtax_cluster::Configuration;
use virtax_fabric_endpoint::{Endpoint, Link};

use crate::render::{RenderedCluster, render_all};
use crate::spec::ClusterSpec;
use crate::state::ClusterState;
use crate::up::{a_card_s_name, endpoint_probe, endpoints_by_host, links_check, strict_keys};

const EXAMPLE: &str = include_str!("../cluster.example.toml");

/// A cluster file with one control node, one ingress node and a worker for
/// each of `workers`, each given its own lines (its `evpn` table, say), and
/// `cluster` under `[cluster]`.
fn file(cluster: &str, workers: &[&str]) -> String {
    let mut text = format!(
        "[cluster]\n{cluster}\n\n[[control]]\nname = \"ctl-0\"\nssh = \"c0\"\nat = \"192.0.2.10\"\n\n"
    );
    for (n, own) in workers.iter().enumerate() {
        text.push_str(&format!(
            r#"[[worker]]
name = "worker-{n}"
ssh = "w{n}"
at = "192.0.2.2{n}"
{own}
[worker.storage.target]
paths = ["192.0.2.100:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-{n}"
host_id = "00000000-0000-4000-8000-00000000000{n}"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

"#
        ));
    }
    text.push_str(
        "[[ingress]]\nname = \"ingress-0\"\nssh = \"i0\"\nat = \"192.0.2.30\"\naddresses = [\"203.0.113.0/28\"]\n",
    );
    text
}

fn refusal(text: &str) -> String {
    format!(
        "{:#}",
        ClusterSpec::parse(text).expect_err("the cluster file is refused")
    )
}

fn rendered(text: &str) -> (ClusterSpec, RenderedCluster) {
    let spec = ClusterSpec::parse(text).expect("the cluster file is valid");
    let temp = TempDir::new().expect("a directory");
    let state =
        ClusterState::load_or_init(temp.path(), spec.cluster.issuers.is_empty()).expect("a state");
    let rendered = render_all(&spec, &state).expect("every node's configuration");
    (spec, rendered)
}

fn endpoint_of(worker_toml: &str) -> Option<Endpoint> {
    let read: Configuration = toml::from_str(worker_toml).expect("the worker's configuration");
    read.evpn().expect("an endpoint the worker takes")
}

fn links(names: &[&str]) -> Vec<Link> {
    names.iter().map(|name| Link::new(*name)).collect()
}

const LINKS: &str = "[cluster.evpn]\nlinks = [\"ens6f0np0\", \"ens6f1np1\"]";

#[test]
fn links_said_once_under_cluster_reach_every_worker_with_a_table_of_its_own() {
    let (_, rendered) = rendered(&file(
        LINKS,
        &[
            "evpn = { as = 4200001021, endpoint = \"10.255.0.21\" }",
            "evpn = { as = 4200001022, endpoint = \"10.255.0.22\" }",
            "",
        ],
    ));
    let first = endpoint_of(&rendered.workers[0].worker_toml).expect("worker-0's endpoint");
    assert_eq!(first.number.get(), 4_200_001_021);
    assert_eq!(first.address, Ipv4Addr::new(10, 255, 0, 21));
    assert_eq!(first.links, links(&["ens6f0np0", "ens6f1np1"]));
    let second = endpoint_of(&rendered.workers[1].worker_toml).expect("worker-1's endpoint");
    assert_eq!(second.address, Ipv4Addr::new(10, 255, 0, 22));
    assert_eq!(second.links, first.links);
    assert_eq!(
        endpoint_of(&rendered.workers[2].worker_toml),
        None,
        "the cluster part makes no host an endpoint by itself"
    );
    assert_eq!(rendered.workers[2].endpoint_env, None);
    assert_eq!(
        rendered.workers[0].endpoint_env.as_deref(),
        Some(
            "VIRTAX_ENDPOINT=10.255.0.21\nVIRTAX_LINKS='ens6f0np0 ens6f1np1'\nVIRTAX_NODE_AT=192.0.2.20\n"
        )
    );
}

#[test]
fn a_worker_s_own_table_wins_whole_over_the_cluster_part() {
    let (_, rendered) = rendered(&file(
        "[cluster.evpn]\nas = 65000\nlinks = [\"ens6f0np0\", \"ens6f1np1\"]",
        &[
            "evpn = { endpoint = \"10.255.0.21\" }",
            "evpn = { as = 4200001022, endpoint = \"10.255.0.22\", links = [\"ens1\"] }",
        ],
    ));
    let first = endpoint_of(&rendered.workers[0].worker_toml).expect("worker-0's endpoint");
    assert_eq!(first.number.get(), 65_000);
    assert_eq!(first.links, links(&["ens6f0np0", "ens6f1np1"]));
    let second = endpoint_of(&rendered.workers[1].worker_toml).expect("worker-1's endpoint");
    assert_eq!(second.number.get(), 4_200_001_022);
    assert_eq!(
        second.links,
        links(&["ens1"]),
        "a node that names links has those links and no others"
    );
}

#[test]
fn a_worker_whose_table_with_the_cluster_part_lacks_one_of_the_three_is_refused_by_its_name() {
    let lacks = |cluster: &str, own: &str| refusal(&file(cluster, &[own]));
    let no_as = lacks(LINKS, "evpn = { endpoint = \"10.255.0.21\" }");
    assert!(
        no_as.contains("worker 'worker-0' evpn")
            && no_as.contains("no AS number is given (as-missing)"),
        "{no_as}"
    );
    let no_endpoint = lacks(LINKS, "evpn = { as = 65000 }");
    assert!(
        no_endpoint.contains("no endpoint address is given (endpoint-missing)"),
        "{no_endpoint}"
    );
    let no_links = lacks("", "evpn = { as = 65000, endpoint = \"10.255.0.21\" }");
    assert!(
        no_links.contains("no link is given (links-missing)"),
        "{no_links}"
    );
}

#[test]
fn an_endpoint_wrong_in_a_way_the_file_alone_tells_is_refused_before_any_host_is_looked_at() {
    let wrong = |cluster: &str, own: &str| refusal(&file(cluster, &[own]));
    for (cluster, own, why) in [
        (
            LINKS,
            "evpn = { as = 23456, endpoint = \"10.255.0.21\" }",
            "as-not-a-number",
        ),
        (
            LINKS,
            "evpn = { as = 65000.5, endpoint = \"10.255.0.21\" }",
            "as-not-a-number",
        ),
        (
            LINKS,
            "evpn = { as = 65000, endpoint = \"10.255.0.0/24\" }",
            "endpoint-not-an-address",
        ),
        (
            LINKS,
            "evpn = { as = 65000, endpoint = \"192.0.2.20\" }",
            "endpoint-is-the-node",
        ),
        (
            LINKS,
            "evpn = { as = 65000, endpoint = \"10.64.0.9\" }",
            "endpoint-in-addresses",
        ),
        (
            "addresses = \"10.255.0.0/16\"\n[cluster.evpn]\nlinks = [\"ens1\"]",
            "evpn = { as = 65000, endpoint = \"10.255.0.21\" }",
            "endpoint-in-addresses",
        ),
        (
            "[cluster.evpn]\nlinks = [\"ens1\", \"ens2\", \"ens1\"]",
            "evpn = { as = 65000, endpoint = \"10.255.0.21\" }",
            "link-twice",
        ),
    ] {
        let said = wrong(cluster, own);
        assert!(said.contains(&format!("({why})")), "{why}: {said}");
    }
}

#[test]
fn links_written_as_one_word_are_a_file_that_cannot_be_read() {
    let said = refusal(&file(
        "[cluster.evpn]\nlinks = \"ens1\"",
        &["evpn = { as = 65000, endpoint = \"10.255.0.21\" }"],
    ));
    assert!(said.contains("failed to parse TOML"), "{said}");
    assert!(!said.contains("links-missing"), "{said}");
}

#[test]
fn only_a_worker_takes_an_evpn_table() {
    let control = file(LINKS, &[]).replace(
        "at = \"192.0.2.10\"\n",
        "at = \"192.0.2.10\"\nevpn = { as = 65000, endpoint = \"10.255.0.10\" }\n",
    );
    assert!(refusal(&control).contains("unknown field `evpn`"));
    let ingress = file(LINKS, &[]).replace(
        "at = \"192.0.2.30\"\n",
        "at = \"192.0.2.30\"\nevpn = { as = 65000, endpoint = \"10.255.0.30\" }\n",
    );
    assert!(refusal(&ingress).contains("unknown field `evpn`"));
}

#[test]
fn the_reserved_list_is_given_to_every_control_node_and_to_no_other() {
    let text = file(
        "[cluster.evpn]\nlinks = [\"ens1\"]\nreserved = { vnis = [18], targets = [\"65000:18\"] }",
        &["evpn = { as = 65000, endpoint = \"10.255.0.21\" }"],
    );
    let (_, rendered) = rendered(&text);
    let control: Configuration =
        toml::from_str(&rendered.controls[0].control_toml).expect("the control configuration");
    assert_eq!(
        control
            .common
            .reserved
            .vnis()
            .map(|vni| vni.get())
            .collect::<Vec<_>>(),
        vec![18]
    );
    assert_eq!(
        control
            .common
            .reserved
            .targets()
            .map(|target| target.to_string())
            .collect::<Vec<_>>(),
        vec!["65000:18"]
    );
    for other in [
        &rendered.workers[0].worker_toml,
        &rendered.ingress[0].ingress_toml,
    ] {
        let read: Configuration = toml::from_str(other).expect("the configuration");
        assert_eq!(read.common.reserved, Default::default());
    }
    let wrong = refusal(&text.replace("\"65000:18\"", "\"65000\""));
    assert!(wrong.contains("cluster.evpn.reserved"), "{wrong}");
}

#[test]
fn a_release_must_know_the_endpoint_and_the_reserved_list_before_they_are_written() {
    let plain = ClusterSpec::parse(&file(LINKS, &[""])).expect("valid");
    assert!(
        strict_keys(&plain).is_empty(),
        "the cluster part alone sets nothing a node reads"
    );
    let spec = ClusterSpec::parse(&file(
        "[cluster.evpn]\nlinks = [\"ens1\"]\nreserved = { vnis = [18] }",
        &["evpn = { as = 65000, endpoint = \"10.255.0.21\" }"],
    ))
    .expect("valid");
    let keys = strict_keys(&spec)
        .iter()
        .map(|key| key.knows)
        .collect::<Vec<_>>();
    assert_eq!(keys, vec!["own.evpn", "common.reserved"]);
}

fn endpoint(address: [u8; 4], number: &str) -> Endpoint {
    let text = file(
        LINKS,
        &[&format!(
            "evpn = {{ as = {number}, endpoint = \"{}\" }}",
            Ipv4Addr::from(address)
        )],
    );
    let spec = ClusterSpec::parse(&text).expect("valid");
    spec.worker[0]
        .endpoint(&spec.cluster)
        .expect("an endpoint")
        .expect("there")
}

fn named<T: Clone>(pairs: &[(&str, T)]) -> BTreeMap<String, T> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect()
}

#[test]
fn two_nodes_on_one_host_share_its_one_endpoint_and_may_not_say_two() {
    let one = endpoint([10, 255, 0, 21], "65000");
    let other = endpoint([10, 255, 0, 22], "65000");
    let hosts = named(&[
        ("worker-0", "machine a".to_owned()),
        ("worker-1", "machine a".to_owned()),
    ]);
    assert!(
        endpoints_by_host(
            &hosts,
            &named(&[("worker-0", one.clone()), ("worker-1", one.clone())])
        )
        .is_empty()
    );
    assert!(
        endpoints_by_host(&hosts, &named(&[("worker-0", one.clone())])).is_empty(),
        "one of them says it"
    );
    let refused = endpoints_by_host(&hosts, &named(&[("worker-0", one), ("worker-1", other)]));
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(
        refused[0].contains("'worker-0' and 'worker-1' are on one host"),
        "{refused:?}"
    );
}

#[test]
fn one_endpoint_address_on_two_workers_is_refused_when_the_file_is_read() {
    let said = refusal(&file(
        LINKS,
        &[
            "evpn = { as = 4200001021, endpoint = \"10.255.0.21\" }",
            "evpn = { as = 4200001022, endpoint = \"10.255.0.21\" }",
        ],
    ));
    assert!(
        said.contains("workers 'worker-0' and 'worker-1' give one endpoint address, 10.255.0.21"),
        "{said}"
    );
}

#[test]
fn a_link_no_card_can_be_named_is_no_card_of_the_host_s_without_asking_it() {
    for name in ["", ".", "..", "a/b", "a:1", "two words", "sixteen-letters!"] {
        assert!(!a_card_s_name(name), "{name:?}");
    }
    for name in ["ens6f0np0", "eth0", "enp1s0f1.100", "x"] {
        assert!(a_card_s_name(name), "{name:?}");
    }
    let mut bad = endpoint([10, 255, 0, 21], "65000");
    bad.links.push(Link::new("two words"));
    assert_eq!(
        links_check(Ipv4Addr::new(192, 0, 2, 20), &bad),
        "echo 'the host has no card named two words (link-not-there)' >&2\nexit 1\n"
    );
}

#[test]
fn a_worker_without_an_endpoint_is_changed_while_its_host_keeps_anything_of_one() {
    let (_, rendered) = rendered(&file(
        LINKS,
        &["evpn = { as = 65000, endpoint = \"10.255.0.21\" }", ""],
    ));
    let without = endpoint_probe(&rendered.workers[1]);
    assert!(
        without.starts_with(
            "[ ! -e /etc/virtax/endpoint.env ] || echo 'drain:endpoint.env changed'\n"
        ),
        "{without}"
    );
    assert!(
        without.contains("endpoint_left '' | while read -r what; do echo \"drain:the host is not taken back from its endpoint: $what\"; done"),
        "{without}"
    );
    let probe = endpoint_probe(&rendered.workers[0]);
    assert!(
        probe.contains("check_file '/etc/virtax/endpoint.env'"),
        "{probe}"
    );
    assert!(
        probe.contains("endpoint_differs '' '192.0.2.20' '10.255.0.21' 'ens6f0np0' 'ens6f1np1'"),
        "{probe}"
    );
    assert!(
        probe.contains("check_service virtax-speaker.service"),
        "{probe}"
    );
}

#[test]
fn the_starter_file_has_an_endpoint_commented_out_and_describes_a_cluster_without_one() {
    let spec = ClusterSpec::parse(EXAMPLE).expect("the starter file is valid");
    assert!(spec.cluster.evpn.is_none());
    assert!(spec.worker.iter().all(|node| node.evpn.is_none()));
    for line in [
        "# [cluster.evpn]",
        "# links = [\"ens6f0np0\", \"ens6f1np1\"]",
        "# evpn = { as = 4200001021, endpoint = \"10.255.0.21\" }",
    ] {
        assert!(EXAMPLE.lines().any(|said| said == line), "{line}");
    }
    let uncommented = EXAMPLE
        .replace("# [cluster.evpn]\n# links", "[cluster.evpn]\nlinks")
        .replace("# evpn = { as", "evpn = { as");
    let spec =
        ClusterSpec::parse(&uncommented).expect("the endpoint lines, uncommented, are valid");
    let endpoint = spec.worker[0]
        .endpoint(&spec.cluster)
        .expect("an endpoint")
        .expect("there");
    assert_eq!(endpoint.links, links(&["ens6f0np0", "ens6f1np1"]));
}

fn given(number: i64, endpoint: &str, links: &[&str]) -> crate::endpoint::Given {
    crate::endpoint::Given {
        ssh: "w0".to_owned(),
        at: Ipv4Addr::new(192, 0, 2, 20),
        number,
        endpoint: endpoint.to_owned(),
        links: links.iter().map(|link| (*link).to_owned()).collect(),
        addresses: None,
    }
}

#[test]
fn endpoint_up_judges_the_endpoint_by_the_same_rule_before_it_reaches_the_host() {
    let judged = |given: crate::endpoint::Given| {
        crate::endpoint::judged(&given).map_err(|error| format!("{error:#}"))
    };
    assert!(judged(given(4_200_001_021, "10.255.0.21", &["ens1", "ens2"])).is_ok());
    for (wrong, why) in [
        (given(23456, "10.255.0.21", &["ens1"]), "as-not-a-number"),
        (
            given(65000, "10.255.0.0/24", &["ens1"]),
            "endpoint-not-an-address",
        ),
        (
            given(65000, "192.0.2.20", &["ens1"]),
            "endpoint-is-the-node",
        ),
        (
            given(65000, "10.64.0.9", &["ens1"]),
            "endpoint-in-addresses",
        ),
        (given(65000, "10.255.0.21", &["ens1", "ens1"]), "link-twice"),
    ] {
        let said = judged(wrong).expect_err("refused");
        assert!(
            said.contains(&format!("({why})")) && said.contains("nothing is changed"),
            "{said}"
        );
    }
}

#[test]
fn endpoint_up_writes_no_speaker_s_unit_and_its_dry_run_replaces_every_change() {
    let script = crate::endpoint::up_script("VIRTAX_ENDPOINT=10.255.0.21\n", false, "");
    assert!(
        script.contains("endpoint_speaker=0\n"),
        "the speaker is run another way"
    );
    assert!(script.ends_with("ensure_endpoint\n"));
    let dry = crate::endpoint::up_script("VIRTAX_ENDPOINT=10.255.0.21\n", true, "");
    for stand_in in [
        "put_text() {",
        "endpoint_set() {",
        "ip() {",
        "systemctl() {",
        "nmcli() {",
        "rm() {",
        "endpoint_take_back_link() {",
    ] {
        let defined = dry.rfind(stand_in).expect(stand_in);
        assert!(
            defined > dry.find("ensure_endpoint() {").expect("the real one"),
            "{stand_in} is the dry run's, after the real one"
        );
    }
    let down = crate::endpoint::down_script(false, "");
    assert!(
        down.contains("a speaker runs on this host"),
        "down refuses under a running speaker"
    );
}
