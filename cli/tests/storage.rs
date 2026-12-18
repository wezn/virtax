use std::process::{Command, Output};

const CLI: &str = env!("CARGO_BIN_EXE_vx");

fn vx(words: &[&str]) -> Output {
    Command::new(CLI)
        .args(words)
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .env("HOME", std::env::temp_dir().join("vx-storage-tests"))
        .env_remove("XDG_CONFIG_HOME")
        .output()
        .expect("vx runs")
}

fn usage(words: &[&str]) -> String {
    let output = vx(words);
    assert!(output.status.success());
    String::from_utf8(output.stdout).expect("text")
}

fn invalid(words: &[&str]) -> String {
    let output = vx(words);
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let problem = String::from_utf8(output.stderr).expect("text");
    assert!(problem.starts_with("error: "), "{problem}");
    problem
}

#[test]
fn disk_lists_its_commands() {
    let usage = usage(&["disk", "--help"]);
    for command in [
        "create",
        "from-image",
        "from-url",
        "copy",
        "grow",
        "get",
        "list",
        "update",
        "wait",
        "remove",
    ] {
        assert!(usage.contains(command), "{command}");
    }
}

#[test]
fn point_and_network_list_their_commands() {
    let points = usage(&["point", "--help"]);
    for command in ["get", "list", "update", "wait", "remove"] {
        assert!(points.contains(command), "{command}");
    }
    let networks = usage(&["network", "--help"]);
    for command in ["create", "get", "list", "update", "remove"] {
        assert!(networks.contains(command), "{command}");
    }
}

#[test]
fn from_image_has_its_flags() {
    let usage = usage(&["disk", "from-image", "--help"]);
    for flag in [
        "<IMAGE>",
        "--credentials",
        "--username",
        "--password",
        "--password-stdin",
        "--name",
        "--label",
        "--tag",
    ] {
        assert!(usage.contains(flag), "{flag}");
    }
}

#[test]
fn disk_list_has_its_switches() {
    let usage = usage(&["disk", "list", "--help"]);
    assert!(usage.contains("--frozen") && usage.contains("--unused"));
    assert!(usage.contains("only disks that no machine has as a block"));
}

#[test]
fn point_list_narrows_by_machine() {
    let usage = usage(&["point", "list", "--help"]);
    assert!(usage.contains("--machine") && usage.contains("only the points of this machine"));
}

#[test]
fn a_password_needs_a_username() {
    let problem = invalid(&["disk", "from-image", "nginx", "--password-stdin"]);
    assert_eq!(problem, "error: a password needs --username\n");
}

#[test]
fn saved_credentials_are_not_given_with_a_user() {
    let problem = invalid(&[
        "disk",
        "from-image",
        "ghcr.io/team/app",
        "--credentials",
        "rgc-1",
        "--username",
        "robot",
    ]);
    assert_eq!(
        problem,
        "error: give --credentials, or --username with a password, not both\n"
    );
}

#[test]
fn a_credential_takes_one_password() {
    let problem = invalid(&[
        "registry-credential",
        "create",
        "ghcr.io",
        "--username",
        "robot",
        "--password",
        "sto-1/ghcr",
        "--password-stdin",
    ]);
    assert_eq!(
        problem,
        "error: give --password or --password-stdin, not both\n"
    );
    let problem = invalid(&[
        "registry-credential",
        "create",
        "ghcr.io",
        "--username",
        "robot",
    ]);
    assert_eq!(
        problem,
        "error: give the password with --password or --password-stdin\n"
    );
    let problem = invalid(&[
        "registry-credential",
        "update",
        "rgc-1",
        "--password",
        "sto-1/ghcr",
        "--password-stdin",
    ]);
    assert_eq!(
        problem,
        "error: give --password or --password-stdin, not both\n"
    );
}

#[test]
fn registry_credentials_list_their_commands() {
    let group = usage(&["registry-credential", "--help"]);
    for command in ["create", "get", "list", "update", "remove"] {
        assert!(group.contains(command), "{command}");
    }
    let create = usage(&["registry-credential", "create", "--help"]);
    for flag in [
        "<REGISTRY>",
        "--username",
        "--password",
        "--password-stdin",
        "--name",
    ] {
        assert!(create.contains(flag), "{flag}");
    }
    assert!(
        usage(&["registry-credential", "list", "--help"]).contains("only those for this registry")
    );
}

#[test]
fn grow_needs_a_size() {
    invalid(&["disk", "grow", "d-1"]);
}

#[test]
fn update_takes_no_unknown_flag() {
    invalid(&["network", "update", "n-1", "--colour", "red"]);
}

mod fake_control;

use fake_control::{serve, text};

#[tokio::test(flavor = "multi_thread")]
async fn get_shows_a_disk() {
    let fake = serve("127.41.0.1").await;
    let output = fake.vx(&["disk", "get", "d-1"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "       ID: d-1\n     Name: web\n     Size: 20 GiB\n    State: ready\n    Image: docker.io/library/nginx:1.29\n  Command: nginx -g daemon off;\nVariables: PATH\n   Labels: team=edge\n\n"
    );
    let output = fake.vx(&["disk", "get", "d-1", "--json"]).await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(answer["id"], "d-1");
    assert_eq!(answer["says"]["image"], "docker.io/library/nginx:1.29");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_disk_is_missing() {
    let fake = serve("127.41.0.2").await;
    let output = fake.vx(&["disk", "get", "d-9"]).await;
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(text(&output.stderr), "error: no such disk\n  disk: d-9\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_fails_when_the_disk_could_not_be_made() {
    let fake = serve("127.41.0.3").await;
    let output = fake.vx(&["disk", "wait", "d-3"]).await;
    assert_eq!(output.status.code(), Some(4));
    assert!(output.stdout.is_empty());
    let said = text(&output.stderr);
    assert!(said.contains("Waiting for the disk d-3…"), "{said}");
    assert!(said.ends_with(
        "error: the disk could not be made\n  disk: d-3\n  why: the image does not exist\n"
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_list_says_so() {
    let fake = serve("127.41.0.4").await;
    let output = fake.vx(&["disk", "list", "--frozen"]).await;
    assert_eq!(text(&output.stdout), "No disks.\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn get_shows_a_point() {
    let fake = serve("127.41.0.5").await;
    let output = fake.vx(&["point", "get", "p-1"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "        ID: p-1\n   Machine: m-1\n     Ready: no\n      Kind: oci\nProcessors: 2\n    Memory: 1 GiB\n     Disks: boot  d-7\n      Tags: nightly\n\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_from_an_image_names_saved_credentials() {
    let fake = serve("127.41.0.6").await;
    let output = fake
        .vx(&[
            "disk",
            "from-image",
            "ghcr.io/team/app:1",
            "--credentials",
            "rgc-1",
        ])
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let output = fake
        .vx_in(
            &[
                "disk",
                "from-image",
                "ghcr.io/team/app:1",
                "--username",
                "robot",
                "--password-stdin",
            ],
            b"hunter2\n",
        )
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        fake.heard(),
        [
            "disk.from_image ghcr.io/team/app:1 credential=Some(\"rgc-1\") inline=None",
            "disk.from_image ghcr.io/team/app:1 credential=None inline=Some(\"robot text \\\"hunter2\\\"\")",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn credentials_for_another_registry_are_refused() {
    let fake = serve("127.41.0.7").await;
    let output = fake
        .vx(&[
            "disk",
            "from-image",
            "ghcr.io/team/app:1",
            "--credentials",
            "rgc-other",
        ])
        .await;
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stderr),
        "error: the credential is for another registry than the image's\n  credential: rgc-other\n  image: ghcr.io/team/app:1\n  registry: quay.io\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn registry_credentials_are_saved_shown_and_removed() {
    let fake = serve("127.41.0.8").await;
    let output = fake
        .vx_in(
            &[
                "registry-credential",
                "create",
                "ghcr.io",
                "--username",
                "robot",
                "--password-stdin",
                "--name",
                "builds",
            ],
            b"s3cret\n",
        )
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(shown.contains("Password: kept, never shown\n"), "{shown}");
    assert!(shown.contains("User name: robot\n"), "{shown}");
    assert!(!shown.contains("s3cret"), "{shown}");
    let output = fake
        .vx(&[
            "registry-credential",
            "update",
            "rgc-1",
            "--password",
            "sto-1/ghcr",
        ])
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("Password: from the secret sto-1/ghcr\n"));
    assert_eq!(
        fake.heard(),
        [
            "registry.create ghcr.io robot text \"s3cret\"",
            "registry.update rgc-1 None secret sto-1/ghcr",
        ]
    );
    let output = fake.vx(&["registry-credential", "get", "rgc-1"]).await;
    assert_eq!(
        text(&output.stdout),
        "       ID: rgc-1\n Registry: ghcr.io\nUser name: robot\n Password: from the secret sto-1/ghcr\n     Name: builds\n\n"
    );
    let output = fake
        .vx(&["registry-credential", "get", "rgc-1", "--json"])
        .await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(
        answer["secret"],
        serde_json::json!({"store": "sto-1", "name": "ghcr"})
    );
    assert_eq!(answer["username"], "robot");
    let output = fake.vx(&["registry-credential", "get", "rgc-9"]).await;
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(
        text(&output.stderr),
        "error: no such registry credential\n  credential: rgc-9\n"
    );
    let output = fake
        .vx(&["registry-credential", "list", "--registry", "docker.io"])
        .await;
    assert_eq!(
        text(&output.stdout),
        "ID     REGISTRY   USER   NAME\nrgc-2  docker.io  robot\n"
    );
    let output = fake.vx(&["registry-credential", "remove", "rgc-2"]).await;
    assert_eq!(
        text(&output.stdout),
        "Removed the registry credentials rgc-2.\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_says_what_it_waits_for() {
    let fake = serve("127.41.0.9").await;
    let output = fake.vx(&["disk", "get", "d-4"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let shown = text(&output.stdout);
    assert!(
        shown.contains("      State: making\nWaiting for: the pool has no room for its layer\n"),
        "{shown}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_point_says_why_and_its_wait_ends() {
    let fake = serve("127.41.0.10").await;
    let output = fake.vx(&["point", "get", "p-failed"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout).contains(
            "     Ready: no\n    Failed: its machine stopped before all of the point was kept\n"
        ),
        "{}",
        text(&output.stdout)
    );
    let output = fake.vx(&["point", "wait", "p-failed"]).await;
    assert_eq!(output.status.code(), Some(4));
    assert!(output.stdout.is_empty());
    assert!(
        text(&output.stderr).ends_with(
            "error: the point could not be kept, and never becomes ready\n  point: p-failed\n  why: its machine stopped before all of the point was kept\n"
        ),
        "{}",
        text(&output.stderr)
    );
    let output = fake.vx(&["point", "get", "p-1"]).await;
    assert!(!text(&output.stdout).contains("Failed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connected_network_shows_what_it_is_connected_to_and_what_its_hosts_said() {
    let fake = serve("127.41.0.21").await;
    let output = fake.vx(&["network", "get", "n-c"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "              ID: n-c\n            Name: fabric\n           Range: 10.200.0.0/24\n    Connected to: evpn 10042\n         Imports: 65000:10042, 65000:1\n         Exports: 65000:10042\n  Routes learned: 12\nRoutes announced: 3\n Fabric sessions: 3 of 4 up\n       Last said: 2027-01-15 08:00:00Z\n\n"
    );
    let output = fake.vx(&["network", "get", "n-1"]).await;
    assert_eq!(
        text(&output.stdout),
        "  ID: n-1\nName: office\n\n",
        "a network of the cluster's own has none of those lines"
    );
    let output = fake.vx(&["network", "list"]).await;
    let listed = text(&output.stdout);
    assert_eq!(
        listed,
        "ID   NAME    CONNECTED   LEARNED\nn-1  office\nn-c  fabric  evpn 10042  12\nn-u  newer   unknown\n",
        "no row ends in spaces"
    );
    let output = fake.vx(&["network", "get", "n-u"]).await;
    assert_eq!(
        text(&output.stdout),
        "          ID: n-u\n        Name: newer\n       Range: 10.201.0.0/24\nConnected to: unknown\n\n",
        "a kind this build does not know is connected, to unknown, and has none of a kind's own lines"
    );
    let output = fake.vx(&["network", "get", "n-u", "--json"]).await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(answer["extern"], serde_json::json!({ "kind": "unknown" }));
    let output = fake.vx(&["network", "get", "n-c", "--json"]).await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(
        answer["extern"],
        serde_json::json!({
            "kind": "evpn",
            "evpn": {
                "vni": 10042,
                "import": ["65000:10042", "65000:1"],
                "export": ["65000:10042"],
                "routes": { "learned": 12, "announced": 3 },
                "sessions": { "up": 3, "of": 4 },
                "said": "2027-01-15T08:00:00Z"
            }
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_network_is_connected_when_it_is_made_with_all_three_flags() {
    let fake = serve("127.41.0.22").await;
    let output = fake
        .vx(&[
            "network",
            "create",
            "--range",
            "10.200.0.0/24",
            "--evpn-vni",
            "10042",
            "--evpn-import",
            "65000:10042",
            "--evpn-import",
            "65000:1",
            "--evpn-export",
            "65000:10042",
        ])
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "              ID: n-new\n            Name: office\n           Range: 10.200.0.0/24\n    Connected to: evpn 10042\n         Imports: 65000:10042, 65000:1\n         Exports: 65000:10042\n  Routes learned: 0\nRoutes announced: 0\n Fabric sessions: 0 of 0 up\n\n",
        "no host has spoken of it yet: 0 routes and no line for when"
    );
    let output = fake
        .vx(&[
            "network",
            "create",
            "--range",
            "10.200.0.0/24",
            "--evpn-vni",
            "10042",
            "--evpn-import",
            "65000:10042",
            "--evpn-export",
            "65000:10042",
            "--json",
        ])
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let answer: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(
        answer["extern"],
        serde_json::json!({
            "kind": "evpn",
            "evpn": {
                "vni": 10042,
                "import": ["65000:10042"],
                "export": ["65000:10042"],
                "routes": { "learned": 0, "announced": 0 },
                "sessions": { "up": 0, "of": 0 }
            }
        }),
        "ExternSeen under the spec's names, and no said until a host has said it"
    );
    let heard = fake.heard();
    assert!(
        heard
            .iter()
            .any(|one| one.contains("network.create Some(\"10.200.0.0/24\")")
                && one.contains("vni: 10042")
                && one.contains("import: [\"65000:10042\", \"65000:1\"]")
                && one.contains("export: [\"65000:10042\"]")),
        "{heard:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn some_of_the_three_flags_without_the_others_is_refused_before_anything_is_asked() {
    let fake = serve("127.41.0.23").await;
    let output = fake
        .vx(&[
            "network",
            "create",
            "--range",
            "10.200.0.0/24",
            "--evpn-vni",
            "10042",
        ])
        .await;
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stderr),
        "error: a network is connected to an EVPN fabric with its number there and its targets together\n  lacks: --evpn-import, --evpn-export\n"
    );
    let output = fake
        .vx(&["network", "create", "--evpn-export", "65000:1", "--json"])
        .await;
    let answer: serde_json::Value = serde_json::from_slice(&output.stderr).expect("JSON");
    assert_eq!(answer["failure"], "invalid");
    assert_eq!(
        answer["lacks"],
        serde_json::json!(["--evpn-vni", "--evpn-import"])
    );
    assert!(
        fake.heard()
            .iter()
            .all(|one| !one.starts_with("network.create"))
    );
}

#[test]
fn a_route_target_is_two_numbers_with_a_colon_between() {
    let reason = invalid(&["network", "create", "--evpn-import", "65000-1"]);
    assert!(
        reason.contains(
            "'65000-1' is not a route target: two whole numbers with a colon between, a number up to 65535 and then one up to 4294967295 or a number up to 4294967295 and then one up to 65535, such as 65000:10042"
        ),
        "{reason}"
    );
    for wrong in ["65536:65536", "4294967296:1", "1:4294967296"] {
        let reason = invalid(&["network", "create", "--evpn-import", wrong]);
        assert!(
            reason.contains(&format!("'{wrong}' is not a route target")),
            "{wrong}: {reason}"
        );
    }
    for right in ["65535:4294967295", "4294967295:65535", "0:0"] {
        let output = vx(&["network", "create", "--evpn-import", right]);
        assert!(
            !String::from_utf8_lossy(&output.stderr).contains("is not a route target"),
            "{right}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connected_networks_targets_are_changed_and_a_networks_of_the_clusters_own_are_refused() {
    let fake = serve("127.41.0.24").await;
    let output = fake
        .vx(&["network", "update", "n-c", "--evpn-export", "65000:7"])
        .await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        text(&output.stdout)
            .contains("         Imports: 65000:10042, 65000:1\n         Exports: 65000:7\n"),
        "the list not given stays: {}",
        text(&output.stdout)
    );
    let output = fake
        .vx(&["network", "update", "n-1", "--evpn-import", "65000:7"])
        .await;
    assert_eq!(output.status.code(), Some(4));
    assert_eq!(
        text(&output.stderr),
        "error: the network is not connected to anything outside the cluster\n  network: n-1\n"
    );
    let heard = fake.heard();
    assert!(
        heard.iter().any(|one| one.starts_with("network.update n-c")
            && one.contains("import: None")
            && one.contains("export: Some(Targets { targets: [\"65000:7\"] })")),
        "{heard:?}"
    );
}
