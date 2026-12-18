use tempfile::TempDir;

use crate::render::{RenderedCluster, render_all};
use crate::spec::ClusterSpec;
use crate::state::ClusterState;
use crate::{Starter, chosen_starter, init};

const SINGLE_NODE: &str = include_str!("../single-node.example.toml");
const CLUSTER: &str = include_str!("../cluster.example.toml");

/// Every configuration the installer would write for `spec`, rendered with one state for both sides of a
/// comparison and read back by each node's own program.
fn rendered(spec: &ClusterSpec, state: &ClusterState) -> Vec<String> {
    let RenderedCluster {
        controls,
        workers,
        ingress,
    } = render_all(spec, state).expect("rendered and read back by each node's program");
    controls
        .into_iter()
        .flat_map(|control| [control.control_toml, control.console_env])
        .chain(
            workers
                .into_iter()
                .flat_map(|worker| [worker.worker_toml, worker.storage_toml, worker.worker_env]),
        )
        .chain(
            ingress
                .into_iter()
                .flat_map(|ingress| [ingress.ingress_toml, ingress.ingress_env]),
        )
        .collect()
}

fn refusal(text: &str) -> String {
    format!(
        "{:#}",
        ClusterSpec::parse(text).expect_err("the installer refuses the file")
    )
}

#[test]
fn the_single_node_starter_is_a_file_the_installer_reads_and_renders() {
    let spec = ClusterSpec::parse(SINGLE_NODE).expect("the single-node starter is valid");
    let nodes: Vec<(&str, &str, String)> = spec
        .control
        .iter()
        .map(|node| (node.name.as_str(), node.ssh.as_str(), node.at.clone()))
        .chain(
            spec.worker
                .iter()
                .map(|node| (node.name.as_str(), node.ssh.as_str(), node.at.to_string())),
        )
        .chain(
            spec.ingress
                .iter()
                .map(|node| (node.name.as_str(), node.ssh.as_str(), node.at.clone())),
        )
        .collect();
    assert_eq!(
        nodes,
        [
            ("ctl-0", "ubuntu@192.0.2.10", "192.0.2.10".to_owned()),
            ("worker-0", "ubuntu@192.0.2.10", "192.0.2.10".to_owned()),
            ("ingress-0", "ubuntu@192.0.2.10", "192.0.2.10".to_owned()),
        ],
        "the host and its address said once, in the cluster part"
    );
    let worker = &spec.worker[0];
    assert_eq!(worker.outside.as_deref(), Some("eth0"));
    assert!(worker.storage.target.is_none(), "no storage target");
    assert!(matches!(
        worker.storage.pools.get("local"),
        Some(crate::spec::StoragePoolSpec::File { file, .. }) if file == "/var/lib/virtax/pool.img"
    ));
    assert_eq!(spec.ingress[0].addresses, ["192.0.2.10"]);
    let blocks: Vec<&toml::Value> = spec
        .cluster
        .ranges
        .iter()
        .filter_map(|range| range.get("blocks"))
        .collect();
    assert_eq!(
        blocks,
        [
            &toml::Value::from(vec!["192.0.2.10/32"]),
            &toml::Value::from(vec!["192.0.2.10/32"])
        ],
        "the host's one address, for ports and for hosts"
    );
    assert!(spec.cluster.evpn.is_none() && worker.evpn.is_none());
    let temp = TempDir::new().expect("a directory");
    let state = ClusterState::load_or_init(temp.path(), true).expect("a state");
    rendered(&spec, &state);
    assert!(
        !SINGLE_NODE.contains("127."),
        "the starter says no loopback address"
    );
    for line in [
        "# [cluster.evpn]",
        "# links = [\"ens6f0np0\", \"ens6f1np1\"]",
        "# evpn = { as = 4200001021, endpoint = \"10.255.0.21\" }",
    ] {
        assert!(SINGLE_NODE.lines().any(|said| said == line), "{line}");
    }
    let uncommented = SINGLE_NODE
        .replace("# [cluster.evpn]\n# links", "[cluster.evpn]\nlinks")
        .replace("# evpn = { as", "evpn = { as");
    let spec =
        ClusterSpec::parse(&uncommented).expect("the endpoint lines, uncommented, are valid");
    assert!(
        spec.worker[0]
            .endpoint(&spec.cluster)
            .expect("an endpoint")
            .is_some()
    );
}

#[test]
fn the_full_cluster_starter_says_its_workers_storage_once_and_each_node_its_own() {
    let spec = ClusterSpec::parse(CLUSTER).expect("the cluster starter is valid");
    let worker = &spec.worker[0];
    let target = worker.storage.target.as_ref().expect("the shared target");
    assert_eq!(target.subsystem, "nqn.2024-08.example:virtax-block");
    assert_eq!(target.host_id, "00000000-0000-4000-8000-000000000001");
    assert_eq!(target.host_nqn, "nqn.2014-08.example:worker-0");
    assert!(worker.storage.pools.contains_key("storage-1"));
    assert_eq!(worker.outside.as_deref(), Some("eth0"));
    for kind in ["[[control]]", "[[worker]]", "[[ingress]]"] {
        let node = CLUSTER.split(kind).nth(1).expect("the node");
        assert!(
            node.contains("\nssh = ") && node.contains("\nat = "),
            "{kind}"
        );
    }
}

/// The same cluster said node by node and said once: every configuration the installer writes is the same.
#[test]
fn a_cluster_part_means_what_saying_it_in_every_node_means() {
    let node_by_node = r#"
[cluster]
name_servers = ["192.0.2.53"]

[[control]]
name = "c"
ssh = "root@h"
at = "192.0.2.1"
listen = "192.0.2.1"

[[worker]]
name = "w"
ssh = "root@h"
at = "192.0.2.1"
listen = "192.0.2.1"
outside = "eth0"
overcommit = 1.5
put_away = { file = "/var/lib/virtax/away", size = "1GiB" }

[worker.storage]
local = "/srv/storage"
push_before_stop_seconds = 60

[worker.storage.target]
paths = ["198.51.100.1:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:hosts"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.a]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[ingress]]
name = "i"
ssh = "root@h"
at = "192.0.2.1"
listen = "192.0.2.1"
addresses = ["203.0.113.1"]
"#;
    let said_once = r#"
[cluster]
name_servers = ["192.0.2.53"]
ssh = "root@h"
at = "192.0.2.1"
listen = "192.0.2.1"

[cluster.worker]
outside = "eth0"
overcommit = 1.5
put_away = { file = "/var/lib/virtax/away", size = "1GiB" }

[cluster.worker.storage]
local = "/srv/storage"
push_before_stop = 60

[cluster.worker.storage.target]
paths = ["198.51.100.1:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:hosts"

[cluster.worker.storage.pools.a]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[control]]
name = "c"

[[worker]]
name = "w"

[worker.storage.target]
host_id = "00000000-0000-4000-8000-000000000001"

[[ingress]]
name = "i"
addresses = ["203.0.113.1"]
"#;
    let temp = TempDir::new().expect("a directory");
    let state = ClusterState::load_or_init(temp.path(), true).expect("a state");
    let one = rendered(&ClusterSpec::parse(node_by_node).expect("valid"), &state);
    let other = rendered(&ClusterSpec::parse(said_once).expect("valid"), &state);
    assert_eq!(one, other);
}

#[test]
fn a_node_s_own_setting_wins_setting_by_setting() {
    let spec = ClusterSpec::parse(
        r#"
[cluster]
ssh = "root@h"
at = "192.0.2.1"

[cluster.worker]
outside = "eth0"

[cluster.worker.storage]
local = "/srv/storage"
push_before_stop = 60

[cluster.worker.storage.target]
paths = ["198.51.100.1:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:hosts"

[cluster.worker.storage.pools.a]
nguid = "00000000-0000-4000-8000-0000000000aa"

[cluster.worker.storage.pools.b]
nguid = "00000000-0000-4000-8000-0000000000bb"

[[control]]
name = "c"
ssh = "root@other"
at = "192.0.2.2"

[[worker]]
name = "w"
outside = "eth1"

[worker.storage]
push_before_stop_seconds = 30

[worker.storage.target]
host_nqn = "nqn.2014-08.example:w"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.b]
nguid = "00000000-0000-4000-8000-0000000000cc"
"#,
    )
    .expect("valid");
    assert_eq!(
        (spec.control[0].ssh.as_str(), spec.control[0].at.as_str()),
        ("root@other", "192.0.2.2")
    );
    let worker = &spec.worker[0];
    assert_eq!(worker.ssh, "root@h");
    assert_eq!(worker.outside.as_deref(), Some("eth1"));
    assert_eq!(worker.storage.local, "/srv/storage");
    assert_eq!(worker.storage.push_before_stop_seconds, Some(30));
    let target = worker.storage.target.as_ref().expect("a target");
    assert_eq!(target.paths.len(), 1);
    assert_eq!(target.subsystem, "nqn.2024-08.example:block");
    assert_eq!(target.host_nqn, "nqn.2014-08.example:w");
    let nguid = |pool: &str| match worker.storage.pools.get(pool) {
        Some(crate::spec::StoragePoolSpec::Namespace { nguid }) => nguid.clone(),
        other => panic!("{pool}: {other:?}"),
    };
    assert_eq!(
        worker.storage.pools.keys().collect::<Vec<_>>(),
        ["b"],
        "a worker that names its pools has those alone"
    );
    assert_eq!(nguid("b"), "00000000-0000-4000-8000-0000000000cc");
}

const ONE_OF_EACH: &str = r#"
[[control]]
name = "c"

[[worker]]
name = "w"

[worker.storage.pools.p]
file = "/var/lib/virtax/pool.img"
size = "1GiB"

[[ingress]]
name = "i"
addresses = ["203.0.113.1"]
"#;

#[test]
fn a_node_left_without_what_it_needs_is_refused_with_its_name() {
    let file = format!("[cluster]\nat = \"192.0.2.1\"\n{ONE_OF_EACH}");
    assert!(
        refusal(&file).contains(
            "control 'c' has no ssh: give it its own ssh, or say it once for every node as cluster.ssh"
        ),
        "{}",
        refusal(&file)
    );
    let file = format!("[cluster]\nssh = \"root@h\"\n{ONE_OF_EACH}");
    assert!(
        refusal(&file).contains("control 'c' has no at"),
        "{}",
        refusal(&file)
    );
    let file = format!(
        "[cluster]\nssh = \"root@h\"\nat = \"192.0.2.1\"\n{}",
        ONE_OF_EACH.replace(
            "[worker.storage.pools.p]\nfile = \"/var/lib/virtax/pool.img\"\nsize = \"1GiB\"\n",
            ""
        )
    );
    assert!(
        refusal(&file).contains("worker 'w' has no storage pools"),
        "{}",
        refusal(&file)
    );
    let file = r#"
[cluster]
ssh = "root@h"
at = "192.0.2.1"

[cluster.worker.storage.target]
paths = ["198.51.100.1:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:hosts"

[cluster.worker.storage.pools.a]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[control]]
name = "c"

[[worker]]
name = "w"
"#;
    assert!(
        refusal(file)
            .contains("worker 'w' storage.target has no host_id: a worker's host id is its own"),
        "{}",
        refusal(file)
    );
}

#[test]
fn what_is_a_node_s_own_is_never_said_in_the_cluster_part() {
    let with = |cluster: &str| {
        format!("[cluster]\nssh = \"root@h\"\nat = \"192.0.2.1\"\n{cluster}\n{ONE_OF_EACH}")
    };
    assert!(
        refusal(&with("[cluster.worker]\nname = \"w\"")).contains("cluster.worker cannot say name")
    );
    assert!(
        refusal(&with("[cluster.worker]\nspare = 2")).contains("cluster.worker cannot say spare")
    );
    assert!(
        refusal(&with(
            "[cluster.worker.storage.target]\nhost_id = \"00000000-0000-4000-8000-000000000001\""
        ))
        .contains(
            "cluster.worker.storage.target cannot say host_id: a worker's host id is its own"
        )
    );
    assert!(
        refusal(&with("[cluster.worker.storage]\nchunk = 4096"))
            .contains("cluster.worker.storage cannot say chunk")
    );
    assert!(
        refusal(&format!("[cluster]\nssh = 22\n{ONE_OF_EACH}"))
            .contains("cluster.ssh must be a string")
    );
}

#[test]
fn a_file_is_never_refused_for_nodes_at_one_address_reached_by_different_ssh() {
    let example = include_str!("../cluster.example.toml")
        .replace("at = \"192.0.2.20\"", "at = \"192.0.2.10\"")
        .replace("at = \"192.0.2.11\"", "at = \"192.0.2.10\"")
        .replacen(
            "\nssh = \"ubuntu@192.0.2.10\"",
            "\nssh = \"root@192.0.2.10\"",
            1,
        );
    let spec = ClusterSpec::parse(&example).expect("the file alone says nothing of hosts");
    assert_eq!(spec.control[0].ssh, "root@192.0.2.10");
    assert!(
        spec.worker
            .iter()
            .map(|node| node.at.to_string())
            .chain(spec.ingress.iter().map(|node| node.at.clone()))
            .all(|at| at == "192.0.2.10")
    );
}

#[test]
fn two_nodes_at_one_address_are_refused_when_their_hosts_say_two_hosts() {
    use crate::up::addresses_by_host;
    let hosts = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(name, host)| ((*name).to_owned(), (*host).to_owned()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let at = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(name, at)| ((*name).to_owned(), (*at).to_owned()))
            .collect::<Vec<_>>()
    };
    let addresses = at(&[("c", "192.0.2.1"), ("w", "192.0.2.1"), ("i", "192.0.2.2")]);
    assert!(
        addresses_by_host(
            &hosts(&[
                ("c", "machine a 1"),
                ("w", "machine a 1"),
                ("i", "machine b 2")
            ]),
            &addresses
        )
        .is_empty(),
        "nodes on one host share its address"
    );
    assert_eq!(
        addresses_by_host(
            &hosts(&[
                ("c", "machine a 1"),
                ("w", "machine b 2"),
                ("i", "machine b 2")
            ]),
            &addresses
        ),
        [
            "nodes 'c' and 'w' are both at 192.0.2.1 but are not on one host: two hosts cannot be at one address"
        ]
    );
}

#[test]
fn init_asks_which_starter_on_a_terminal_and_writes_the_full_cluster_without_one() {
    let ask = |example: Option<Starter>, terminal: bool, input: &str| {
        let mut asked = Vec::new();
        let chosen = chosen_starter(example, terminal, &mut input.as_bytes(), &mut asked);
        (
            chosen.map_err(|error| error.to_string()),
            String::from_utf8(asked).expect("text"),
        )
    };
    assert_eq!(
        ask(Some(Starter::SingleNode), true, ""),
        (Ok(Starter::SingleNode), String::new())
    );
    assert_eq!(ask(None, false, ""), (Ok(Starter::Cluster), String::new()));
    let (chosen, asked) = ask(None, true, "1\n");
    assert_eq!(chosen, Ok(Starter::SingleNode));
    assert_eq!(
        asked,
        "Which cluster file do you want to start from?\n  1. A single node (try Virtax quickly)\n  2. A full cluster (multi-node deployment for production-like workloads)\n> "
    );
    let (chosen, asked) = ask(None, true, "3\nsingle\n2\n");
    assert_eq!(chosen, Ok(Starter::Cluster));
    assert_eq!(
        asked.matches("Which cluster file").count(),
        3,
        "asked again on anything else"
    );
    let mut asked = Vec::new();
    let ended = chosen_starter(None, true, &mut "x\n".as_bytes(), &mut asked)
        .expect_err("input that ends first chooses nothing");
    let failure = ended
        .downcast_ref::<crate::failure::Failure>()
        .expect("NotChosen, a failure the spec names");
    assert_eq!(
        failure.problem(false),
        "error: no starter was chosen\n  offered: single-node, cluster\n"
    );
    assert_eq!(failure.exit(), 2, "invalid");

    let temp = TempDir::new().expect("a directory");
    let path = temp.path().join("deeper/cluster.toml");
    let mut asked = Vec::new();
    let written =
        init(&path, false, None, true, &mut "1\n".as_bytes(), &mut asked).expect("written");
    assert_eq!(written, Starter::SingleNode);
    assert_eq!(
        std::fs::read_to_string(&path).expect("the file"),
        SINGLE_NODE
    );
    let mut asked = Vec::new();
    let error =
        init(&path, false, None, true, &mut "2\n".as_bytes(), &mut asked).expect_err("there");
    assert!(error.to_string().contains("already exists"));
    assert!(
        asked.is_empty(),
        "a file there is looked for before anything is asked"
    );
    init(
        &path,
        true,
        Some(Starter::Cluster),
        true,
        &mut "".as_bytes(),
        &mut Vec::new(),
    )
    .expect("forced");
    assert_eq!(std::fs::read_to_string(&path).expect("the file"), CLUSTER);
}

/// A worker whose push_before_stop is over the most its storage server takes
/// is refused before any change, in words that say the most and why; the
/// most itself is taken.
#[test]
fn a_push_before_stop_over_the_most_is_refused_before_any_change() {
    const FILE: &str = r#"
[cluster]
ssh = "root@h"
at = "192.0.2.1"

[cluster.worker]
outside = "eth0"

[cluster.worker.storage]
local = "/srv/storage"
push_before_stop = 60

[cluster.worker.storage.target]
paths = ["198.51.100.1:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:hosts"

[cluster.worker.storage.pools.a]
nguid = "00000000-0000-4000-8000-0000000000aa"

[cluster.worker.storage.pools.b]
nguid = "00000000-0000-4000-8000-0000000000bb"

[[control]]
name = "c"
ssh = "root@other"
at = "192.0.2.2"

[[worker]]
name = "w"
outside = "eth1"

[worker.storage]
push_before_stop_seconds = 30

[worker.storage.target]
host_nqn = "nqn.2014-08.example:w"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.b]
nguid = "00000000-0000-4000-8000-0000000000cc"
"#;
    let over = FILE.replace(
        "push_before_stop_seconds = 30",
        "push_before_stop_seconds = 101",
    );
    let refused = ClusterSpec::parse(&over).expect_err("101 seconds is refused");
    let said = format!("{refused:#}");
    assert!(
        said.contains("at most 100 seconds") && said.contains("120 seconds"),
        "{said}"
    );
    let most = FILE.replace(
        "push_before_stop_seconds = 30",
        "push_before_stop_seconds = 100",
    );
    ClusterSpec::parse(&most).expect("100 seconds is taken");
}
