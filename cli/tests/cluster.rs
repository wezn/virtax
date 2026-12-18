use std::process::{Command, Output};

const CLI: &str = env!("CARGO_BIN_EXE_vx");

fn vx(words: &[&str]) -> Output {
    Command::new(CLI)
        .args(words)
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .env("HOME", std::env::temp_dir().join("vx-cluster-tests"))
        .env_remove("XDG_CONFIG_HOME")
        .output()
        .expect("vx runs")
}

fn usage(words: &[&str]) -> String {
    let output = vx(words);
    assert!(output.status.success());
    String::from_utf8(output.stdout).expect("text")
}

fn invalid(words: &[&str]) {
    let output = vx(words);
    assert_eq!(output.status.code(), Some(2));
    let problem = String::from_utf8(output.stderr).expect("text");
    assert!(problem.starts_with("error: "), "{problem}");
}

#[test]
fn node_lists_its_commands() {
    let usage = usage(&["node", "--help"]);
    for command in [
        "list", "join", "get", "undrain", "drain", "exclude", "include", "leave",
    ] {
        assert!(usage.contains(command), "{command}");
    }
}

#[test]
fn join_offers_its_kinds() {
    let usage = usage(&["node", "join", "--help"]);
    assert!(usage.contains("worker or ingress"));
    assert!(usage.contains("<NAME>") && usage.contains("<KIND>") && usage.contains("<AT>"));
}

#[test]
fn join_takes_only_a_worker_or_an_ingress_node() {
    invalid(&["node", "join", "c-1", "control", "10.0.0.1"]);
}

#[test]
fn cluster_lists_its_commands() {
    let usage = usage(&["cluster", "--help"]);
    assert!(usage.contains("leader") && usage.contains("events"));
}

#[test]
fn events_start_after_a_position() {
    let usage = usage(&["cluster", "events", "--help"]);
    for flag in ["--after", "--machine", "--node"] {
        assert!(usage.contains(flag), "{flag}");
    }
    invalid(&["cluster", "events", "--after", "soon"]);
}

mod fake_control;

use fake_control::{serve, text};

#[tokio::test(flavor = "multi_thread")]
async fn nodes_list_controls_then_members_by_name() {
    let fake = serve("127.42.0.1").await;
    let output = fake.vx(&["node", "list"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let listed = text(&output.stdout);
    let names: Vec<&str> = listed
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    assert_eq!(names, ["NAME", "c-1", "c-2", "i-1", "w-1", "w-2"]);
    assert!(
        listed.contains("w-2   worker   w-2.example  draining    excluded   alive"),
        "{listed}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn drain_says_the_worker_is_draining() {
    let fake = serve("127.42.0.2").await;
    let output = fake.vx(&["node", "drain", "w-3"]).await;
    assert_eq!(text(&output.stdout), "Worker w-3 is draining.\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn events_are_lines_as_they_arrive() {
    let fake = serve("127.42.0.3").await;
    let shown = fake
        .vx_lines(&["cluster", "events", "--after", "10"], 4)
        .await;
    assert_eq!(
        shown,
        "2027-01-01 00:00:00Z  11  machine-phase  m-1 stopped → running\n2027-01-01 00:00:01Z  12  disk-ready  d-1\n2027-01-01 00:00:02Z  13  machine-called-off  m-1 hibernation called off: the pool has no room for its memory\n2027-01-01 00:00:03Z  14  point-failed  p-1 of m-1 could not be kept: its machine stopped before all of the point was kept\n"
    );
    let shown = fake.vx_lines(&["cluster", "events", "--json"], 4).await;
    let lines: Vec<serde_json::Value> = shown
        .lines()
        .map(|line| serde_json::from_str(line).expect("a line of JSON"))
        .collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[2]["doing"], "hibernation");
    assert_eq!(lines[0]["what"], "machine-phase");
    assert_eq!(lines[0]["from"], "stopped");
    assert_eq!(lines[0]["to"], "running");
    assert_eq!(lines[1]["what"], "disk-ready");
    assert_eq!(lines[1]["disk"], "d-1");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_into_a_closed_pipe_ends_quietly() {
    let fake = serve("127.42.0.5").await;
    let (reader, writer) = std::io::pipe().expect("a pipe");
    drop(reader);
    let output = fake
        .command(&["node", "list"])
        .stdout(writer)
        .output()
        .await
        .expect("vx runs");
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(output.stderr.is_empty(), "{}", text(&output.stderr));
}

#[tokio::test(flavor = "multi_thread")]
async fn leader_goes_on_until_interrupted() {
    use tokio::io::AsyncBufReadExt;

    let fake = serve("127.42.0.4").await;
    let mut child = fake
        .command(&["cluster", "leader"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("vx starts");
    let stdout = child.stdout.take().expect("its output");
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    let first = lines.next_line().await.expect("a line").expect("a leader");
    assert_eq!(first, "c-1 (127.42.0.4) leads.");
    let pid = child.id().expect("a pid").to_string();
    let killed = tokio::process::Command::new("kill")
        .args(["-INT", &pid])
        .status()
        .await
        .expect("kill runs");
    assert!(killed.success());
    let status = child.wait().await.expect("vx ends");
    assert_eq!(status.code(), Some(130));
    assert_eq!(lines.next_line().await.expect("the end"), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn version_says_the_build_and_the_nodes_of_another() {
    let fake = serve("127.42.0.6").await;
    let output = fake
        .command(&["cluster", "version"])
        .output()
        .await
        .expect("vx runs");
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "The cluster runs build b-1.\nThese nodes run another build: w-2, i-1.\nIt applies changes by rules 1.\nA raise to rules 2 waits for: w-2, which applies up to 1; i-1, which has not said what it applies.\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_shows_its_processors_and_memory_once_it_has_said_them() {
    let fake = serve("127.42.0.31").await;
    let output = fake.vx(&["node", "get", "w-1"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "                Name: w-1\n                Kind: worker\n             Address: w-1.example\n          Membership: serving\n           Placement: included\n              Health: alive\n          Held up by: its own disk has no room for the cluster's changes\n          Processors: 8\n              Memory: 32 GiB\n       Memory in use: 10 GiB\n  Memory reclaimable: 3 GiB\n        Memory given: 40 GiB\n                Pool: 64 GiB\n           Pool free: 48 GiB\n                Disk: 1 TiB\n           Disk used: 200 GiB\n Not in the pool yet: 12 GiB\nCached from the pool: 150 GiB\n     Memory put away: 2 GiB\n    Room to put away: 30 GiB\n          Overcommit: 1.5\n\n"
    );
    let output = fake.vx(&["node", "get", "w-2"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(
        !shown.contains("Processors") && !shown.contains("Memory"),
        "{shown}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_without_a_limit_says_its_overcommit_is_disabled() {
    let fake = serve("127.42.0.32").await;
    let output = fake.vx(&["node", "get", "w-3"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains("Overcommit: disabled\n"),
        "{}",
        text(&output.stdout)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_pool_shows_each_volume_and_what_is_kept() {
    let fake = serve("127.42.0.33").await;
    let output = fake.vx(&["cluster", "pool"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "VOLUME  SIZE   USED     HANDED   FREE     WORKERS\nvast-0  4 TiB  100 GiB  128 GiB  3.9 TiB  w-1 60 GiB of 64 GiB, w-2 40 GiB of 64 GiB\nvast-1  4 TiB  0 B      0 B      4 TiB\nKept for new disks, points and memory: 256 GiB.\n"
    );
    let output = fake.vx(&["--json", "cluster", "pool"]).await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(answer["volumes"][0]["by"][0]["node"], "w-1");
    assert_eq!(answer["reserve"], 256u64 << 30);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_without_the_pool_says_so_in_words() {
    let fake = serve("127.42.0.34").await;
    let output = fake.vx(&["cluster", "pool"]).await;
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(
        text(&output.stderr),
        "error: the API does not do this yet\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn events_follow_again_from_the_last_one_when_the_stream_breaks() {
    let fake = serve("127.42.0.36").await;
    let shown = fake
        .vx_lines(&["cluster", "events", "--after", "10"], 6)
        .await;
    let positions: Vec<&str> = shown
        .lines()
        .map(|line| line.split_whitespace().nth(2).unwrap_or(""))
        .collect();
    assert_eq!(positions, ["11", "12", "13", "14", "15", "16"], "{shown}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_shows_its_endpoint_in_a_fabric_with_each_link() {
    let fake = serve("127.42.0.21").await;
    let output = fake.vx(&["node", "get", "w-4"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(
        shown.contains(
            "Fabric endpoint: 192.0.2.21\n      AS number: 4200001021\n   Fabric links: ens6f0np0 up, ens6f1np1 down\n"
        ),
        "{shown}"
    );
    let output = fake.vx(&["node", "get", "w-1"]).await;
    assert!(
        !text(&output.stdout).contains("Fabric"),
        "a worker without one shows no such line"
    );
    let output = fake.vx(&["node", "get", "w-4", "--json"]).await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    let endpoint = &answer["endpoint"];
    assert_eq!(endpoint["endpoint"], "192.0.2.21", "{answer}");
    assert_eq!(endpoint["as"], 4_200_001_021u64, "{answer}");
    assert_eq!(endpoint["links"][1]["up"], false, "{answer}");
}
