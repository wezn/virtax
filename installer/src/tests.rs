use tempfile::TempDir;
use virtax_cluster::configuration::{
    Account, Issuer, MoveConnections, MoveReader, MoveWay, PutAway, Seconds, Size, Span,
    UsageReports,
};
use virtax_cluster::{Configuration, Overcommit};

use crate::render::render_all;
use crate::spec::ClusterSpec;
use crate::state::ClusterState;
use crate::write_starter_config;

const EXAMPLE: &str = include_str!("../cluster.example.toml");
const STORAGE_UNIT: &str = include_str!("../node/systemd/virtax-storage.service");
const WORKER_UNIT: &str = include_str!("../node/systemd/virtax-worker.service");
const CONSOLE_UNIT: &str = include_str!("../node/systemd/virtax-console.service");

#[test]
fn example_cluster_spec_validates_and_renders_valid_virtax_configs() {
    let spec = ClusterSpec::parse(EXAMPLE).expect("example cluster.toml should be valid");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), spec.cluster.issuers.is_empty())
        .expect("init state");

    let rendered = render_all(&spec, &state).expect("render cluster");
    assert_eq!(rendered.controls.len(), 1);
    assert_eq!(rendered.workers.len(), 1);
    assert_eq!(rendered.ingress.len(), 1);

    let control_cfg: Configuration =
        toml::from_str(&rendered.controls[0].control_toml).expect("valid control.toml");
    assert_eq!(control_cfg.own.name.as_str(), "ctl-0");
    assert_eq!(control_cfg.common.controls.len(), 1);
    assert_eq!(control_cfg.common.issuers.len(), 1);
    assert_eq!(
        control_cfg
            .common
            .default_issuer
            .as_ref()
            .map(|i| i.as_str()),
        Some("default")
    );
    assert!(
        rendered.controls[0]
            .console_env
            .contains("VIRTAX_CONSOLE_LISTEN=192.0.2.10:7480")
    );
    assert!(
        rendered.controls[0]
            .console_env
            .contains("VIRTAX_CONSOLE_CONTROL=192.0.2.10")
    );

    let worker_cfg: Configuration =
        toml::from_str(&rendered.workers[0].worker_toml).expect("valid worker.toml");
    assert_eq!(worker_cfg.own.name.as_str(), "worker-0");
    assert_eq!(worker_cfg.own.spare, Some(2));
    assert!(
        rendered.workers[0]
            .storage_toml
            .contains("00000000-0000-4000-8000-0000000000aa")
    );
    assert!(rendered.workers[0].worker_env.contains("--outside eth0"));
    assert!(
        !rendered.workers[0].worker_env.contains("--stretch"),
        "starter example relies on dynamic pool allocation without static --stretch flags"
    );

    let ingress_cfg: Configuration =
        toml::from_str(&rendered.ingress[0].ingress_toml).expect("valid ingress.toml");
    assert_eq!(ingress_cfg.own.name.as_str(), "ingress-0");
    assert_eq!(ingress_cfg.own.addresses.len(), 2);
    assert!(ingress_cfg.own.dns.is_some());
}

#[test]
fn state_reuses_existing_secrets_across_runs() {
    let temp = TempDir::new().expect("temp dir");
    let mut first = ClusterState::load_or_init(temp.path(), true).expect("first init");
    first.save_api_key("vx_test_secret_key").expect("save key");

    let second = ClusterState::load_or_init(temp.path(), true).expect("second load");
    assert_eq!(first.kek, second.kek);
    assert_eq!(first.node_key, second.node_key);
    assert_eq!(first.ca_cert_pem, second.ca_cert_pem);
    assert_eq!(first.ca_key_pem, second.ca_key_pem);
    assert_eq!(second.api_key.as_deref(), Some("vx_test_secret_key"));
}

#[test]
fn rejects_invalid_control_count() {
    let two_controls = r#"
[release]
url = "https://storage.googleapis.com/example"

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[control]]
name = "ctl-1"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
"#;
    let error = ClusterSpec::parse(two_controls).expect_err("2 controls should fail");
    assert_eq!(
        error.to_string(),
        "[[control]] is one control node, or three, or five: cluster.toml has 2, an even number"
    );
}

#[test]
fn rejects_stretch_referencing_unknown_pool() {
    let bad_stretch = r#"
[release]
url = "https://storage.googleapis.com/example"

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
outside = "eth0"
stretches = ["missing-pool:0..1MiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#;
    let error = ClusterSpec::parse(bad_stretch).expect_err("unknown pool should fail");
    assert!(error.to_string().contains("unknown pool"));
}

#[test]
fn release_section_defaults_to_virtax_releases_bucket() {
    let minimal = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let spec = ClusterSpec::parse(minimal).expect("minimal cluster spec should be valid");
    assert_eq!(
        spec.release.url,
        "https://storage.googleapis.com/virtax-releases"
    );
    assert_eq!(spec.release.version, "latest");
}

#[test]
fn supports_human_readable_stretches_and_disjoint_multi_worker_slices() {
    let two_workers = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
outside = "eth0"
stretches = ["storage-1:0..512GiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[worker]]
name = "worker-1"
ssh = "ubuntu@10.0.0.3"
at = "10.0.0.3"
outside = "eth0"
stretches = ["storage-1:512GiB..1TiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-1"
host_id = "00000000-0000-4000-8000-000000000002"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#;
    let spec = ClusterSpec::parse(two_workers).expect("disjoint slices should be valid");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render");
    assert!(
        rendered.workers[0]
            .worker_env
            .contains("--stretch storage-1:0:549755813888")
    );
    assert!(
        rendered.workers[1]
            .worker_env
            .contains("--stretch storage-1:549755813888:1099511627776")
    );
}

#[test]
fn rejects_overlapping_stretches_on_same_nvme_namespace() {
    let overlapping = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
outside = "eth0"
stretches = ["pool-a:0..512GiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.pool-a]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[worker]]
name = "worker-1"
ssh = "ubuntu@10.0.0.3"
at = "10.0.0.3"
outside = "eth0"
stretches = ["pool-b:256GiB..768GiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-1"
host_id = "00000000-0000-4000-8000-000000000002"

[worker.storage.pools.pool-b]
nguid = "000000000000400080000000000000AA"
"#;
    let error = ClusterSpec::parse(overlapping).expect_err("overlapping stretches should fail");
    assert!(error.to_string().contains("overlapping worker stretches"));
}

#[test]
fn init_writes_valid_template_and_guards_existing_file() {
    let temp = TempDir::new().expect("temp dir");
    let path = temp.path().join("cluster.toml");

    write_starter_config(&path, false).expect("first init should succeed");
    ClusterSpec::load(&path).expect("generated starter config should validate");

    let error = write_starter_config(&path, false).expect_err("second init without force fails");
    assert!(error.to_string().contains("already exists"));

    write_starter_config(&path, true).expect("init with --force should overwrite");
}

#[test]
fn renders_cluster_telemetry_into_node_and_storage_configs_and_redacts_debug() {
    let input = r#"
[cluster.telemetry]
endpoint = "https://otel.example.com:4317"
protocol = "http"
headers = { Authorization = "Bearer super-secret-token" }
traces = true
metrics = true
logs = false
sample = 0.25
metrics_every = 15
resource = { "deployment.environment.name" = "staging" }

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
outside = "eth0"
stretches = ["storage-1:0..512GiB"]

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[ingress]]
name = "ingress-0"
ssh = "ubuntu@10.0.0.3"
at = "10.0.0.3"
addresses = ["203.0.113.10"]
"#;
    let spec = ClusterSpec::parse(input).expect("valid telemetry spec");
    let debug = format!("{:?}", spec.cluster.telemetry);
    assert!(
        !debug.contains("super-secret-token"),
        "telemetry Debug output leaked secret header: {debug}"
    );
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render with telemetry");

    assert!(
        rendered.controls[0]
            .control_toml
            .contains("[common.telemetry]")
    );
    assert!(
        rendered.controls[0]
            .control_toml
            .contains("https://otel.example.com:4317")
    );
    assert!(
        rendered.workers[0]
            .worker_toml
            .contains("[common.telemetry]")
    );
    assert!(
        rendered.ingress[0]
            .ingress_toml
            .contains("[common.telemetry]")
    );
    assert!(rendered.workers[0].storage_toml.contains("[telemetry]"));
    assert!(
        rendered.workers[0]
            .storage_toml
            .contains("https://otel.example.com:4317")
    );
    assert!(
        rendered.workers[0]
            .storage_toml
            .contains("metrics_every = 15")
    );
}

#[test]
fn rejects_invalid_cluster_telemetry() {
    let bad = r#"
[cluster.telemetry]
endpoint = "ftp://otel.example.com"

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let err = ClusterSpec::parse(bad).expect_err("ftp endpoint must be rejected");
    assert!(err.to_string().contains("http or https"));

    let bad_sample = r#"
[cluster.telemetry]
endpoint = "https://otel.example.com:4317"
sample = 1.5

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let err = ClusterSpec::parse(bad_sample).expect_err("sample > 1 must be rejected");
    assert!(err.to_string().contains("between 0 and 1"));
}

#[test]
fn renders_cluster_timing_acme_eab_and_services_into_node_configs() {
    let input = r#"
[cluster]
sessions_last = 86400
dead_after = 15
left_behind = 900
raise_after = 0
default_issuer = "zerossl"

[[cluster.issuers]]
kind = "acme"
name = "zerossl"
directory = "https://acme.zerossl.com/v2/DV90"
email = "ops@example.com"
challenges = ["dns-01"]
account = { file = "/etc/virtax/zerossl-eab.toml" }

[[cluster.issuers]]
kind = "acme"
name = "zerossl-inline"
directory = "https://acme.zerossl.com/v2/DV90"
challenges = ["http-01", "dns-01"]
account = { key_id = "kid-123", key = "secret-hmac-key" }

[[cluster.host_services]]
name = "metadata"
at = "10.64.0.10"
image = "ghcr.io/example/metadata:latest"

[[cluster.guest_services]]
name = "agent"
image = "ghcr.io/example/agent:latest"
command = ["/usr/local/bin/agent"]
hooks = ["before-capture", "after-wake"]

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let spec = ClusterSpec::parse(input).expect("valid cluster config");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), spec.cluster.issuers.is_empty())
        .expect("init state");
    let rendered = render_all(&spec, &state).expect("render cluster");

    let cfg: Configuration =
        toml::from_str(&rendered.controls[0].control_toml).expect("valid control.toml");
    assert_eq!(cfg.common.sessions_last, Seconds(86400));
    assert_eq!(cfg.common.dead_after, Seconds(15));
    assert_eq!(cfg.common.left_behind, Seconds(900));
    assert_eq!(cfg.common.raise_after, Seconds(0));
    assert_eq!(cfg.common.issuers.len(), 2);
    match &cfg.common.issuers[0] {
        Issuer::Acme(acme) => match acme.account.as_ref().expect("file account") {
            Account::File(file) => {
                assert_eq!(file.file.to_str(), Some("/etc/virtax/zerossl-eab.toml"));
            }
            other => panic!("expected file account, got {other:?}"),
        },
        other => panic!("expected acme issuer, got {other:?}"),
    }
    match &cfg.common.issuers[1] {
        Issuer::Acme(acme) => match acme.account.as_ref().expect("inline account") {
            Account::Given(binding) => {
                assert_eq!(binding.key_id.expose(), "kid-123");
                assert_eq!(binding.key.expose(), "secret-hmac-key");
            }
            other => panic!("expected inline account, got {other:?}"),
        },
        other => panic!("expected acme issuer, got {other:?}"),
    }
    assert_eq!(cfg.common.host_services.len(), 1);
    assert_eq!(cfg.common.guest_services.len(), 1);
}

#[test]
fn renders_worker_memory_move_and_storage_options_without_stretches() {
    let input = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
overcommit = 3.5
put_away = { file = "/var/lib/virtax/put-away", size = "64GiB", keep = "96GiB" }
longest = 12
move_way = "pool"
move_reader = "module"
move_self_check = false
scratch = "/mnt/nvme/scratch"
vmm_assets = "/mnt/nvme/vmm-assets"

[worker.storage]
local = "/mnt/nvme/storage"
chunk = 8388608
queues = 8
push_before_stop_seconds = 60

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"
connections = 8
timeout_seconds = 45

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"

[[worker]]
name = "worker-1"
ssh = "ubuntu@10.0.0.3"
at = "10.0.0.3"
outside = "ens3"
overcommit = "disabled"
move_way = "straight"
move_connections = "shared"

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-1"
host_id = "00000000-0000-4000-8000-000000000002"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#;
    let spec = ClusterSpec::parse(input).expect("valid worker config");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render cluster");

    let w0_cfg: Configuration =
        toml::from_str(&rendered.workers[0].worker_toml).expect("valid worker-0.toml");
    assert_eq!(w0_cfg.own.overcommit, Overcommit::Times(3.5));
    assert_eq!(
        w0_cfg.own.put_away,
        Some(PutAway {
            file: "/var/lib/virtax/put-away".into(),
            size: Size(64 << 30),
            keep: Some(Size(96 << 30)),
        })
    );
    assert_eq!(w0_cfg.own.longest, Some(12));
    assert_eq!(w0_cfg.own.move_way, MoveWay::Pool);
    assert_eq!(w0_cfg.own.move_connections, MoveConnections::Each);
    assert_eq!(w0_cfg.own.move_reader, Some(MoveReader::Module));
    assert!(!w0_cfg.own.move_self_check);

    assert!(!rendered.workers[0].worker_env.contains("--outside"));
    assert!(!rendered.workers[0].worker_env.contains("--stretch"));
    assert!(
        rendered.workers[0]
            .worker_env
            .contains("--scratch /mnt/nvme/scratch")
    );
    assert!(
        rendered.workers[0]
            .worker_env
            .contains("--vmm-assets /mnt/nvme/vmm-assets")
    );

    assert!(
        rendered.workers[0]
            .storage_toml
            .contains("push_before_stop_seconds = 60")
    );
    assert!(rendered.workers[0].storage_toml.contains("connections = 8"));
    assert!(
        rendered.workers[0]
            .storage_toml
            .contains("timeout_seconds = 45")
    );
    assert!(rendered.workers[0].storage_toml.contains("queues = 8"));
    assert!(rendered.workers[0].storage_toml.contains("chunk = 8388608"));

    let w1_cfg: Configuration =
        toml::from_str(&rendered.workers[1].worker_toml).expect("valid worker-1.toml");
    assert_eq!(w1_cfg.own.overcommit, Overcommit::Disabled);
    assert_eq!(w1_cfg.own.move_way, MoveWay::Straight);
    assert_eq!(w1_cfg.own.move_connections, MoveConnections::Shared);
    assert!(rendered.workers[1].worker_env.contains("--outside ens3"));
}

const ONE_CONTROL: &str = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;

fn file_worker(name: &str, host: u8, pool: &str) -> String {
    format!(
        r#"
[[worker]]
name = "{name}"
ssh = "ubuntu@10.0.0.{host}"
at = "10.0.0.{host}"

[worker.storage.pools.{pool}]
file = "/var/lib/virtax/pool.img"
size = "32GiB"
"#
    )
}

fn namespace_worker(name: &str, host: u8) -> String {
    format!(
        r#"
[[worker]]
name = "{name}"
ssh = "ubuntu@10.0.0.{host}"
at = "10.0.0.{host}"

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:{name}"
host_id = "00000000-0000-4000-8000-0000000000{host:02}"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#
    )
}

/// The one worker of a cluster may keep its pool in a file, which is
/// rendered into its storage server's configuration with no target.
#[test]
fn a_file_pool_on_the_only_worker_is_rendered() {
    let rendered = rendered(&format!(
        "{ONE_CONTROL}{}",
        file_worker("worker-0", 2, "local-file")
    ));
    let storage = &rendered.workers[0].storage_toml;
    assert!(!storage.contains("[target]"), "{storage}");
    assert!(
        storage.contains("file = \"/var/lib/virtax/pool.img\""),
        "{storage}"
    );
    assert!(
        storage.contains(&format!("size = {}", 32u64 << 30)),
        "{storage}"
    );
}

/// A file pool is refused once the cluster has a second worker: whether both
/// keep a file under one name, each under its own, or the other worker uses
/// the shared namespace. The refusal names every file pool by its setting.
#[test]
fn a_file_pool_is_refused_in_a_cluster_of_more_than_one_worker() {
    for (workers, named) in [
        (
            format!(
                "{}{}",
                file_worker("worker-0", 2, "local"),
                file_worker("worker-1", 3, "local")
            ),
            vec![
                "worker 'worker-0' storage.pools.local.file",
                "worker 'worker-1' storage.pools.local.file",
            ],
        ),
        (
            format!(
                "{}{}",
                file_worker("worker-0", 2, "local-0"),
                file_worker("worker-1", 3, "local-1")
            ),
            vec![
                "worker 'worker-0' storage.pools.local-0.file",
                "worker 'worker-1' storage.pools.local-1.file",
            ],
        ),
        (
            format!(
                "{}{}",
                namespace_worker("worker-0", 2),
                file_worker("worker-1", 3, "local")
            ),
            vec!["worker 'worker-1' storage.pools.local.file"],
        ),
    ] {
        let refused = ClusterSpec::parse(&format!("{ONE_CONTROL}{workers}"))
            .expect_err("a file pool beside a second worker");
        let said = format!("{refused:#}");
        assert!(
            said.contains(
                "a file pool is for a cluster of one worker, and cluster.toml has 2 workers"
            ),
            "{said}"
        );
        for pool in named {
            assert!(said.contains(pool), "{pool} is not named: {said}");
        }
    }

    ClusterSpec::parse(&format!(
        "{ONE_CONTROL}{}{}",
        namespace_worker("worker-0", 2),
        namespace_worker("worker-1", 3)
    ))
    .expect("two workers on the shared namespace");
}

#[test]
fn rejects_invalid_worker_and_storage_settings() {
    let missing_target = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#;
    let err = ClusterSpec::parse(missing_target).expect_err("nguid pool without target must fail");
    assert!(err.to_string().contains("worker.storage.target"));

    let zero_connections = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"

[worker.storage.target]
paths = ["10.0.0.10:4420"]
subsystem = "nqn.2024-08.example:block"
host_nqn = "nqn.2014-08.example:worker-0"
host_id = "00000000-0000-4000-8000-000000000001"
connections = 0

[worker.storage.pools.storage-1]
nguid = "00000000-0000-4000-8000-0000000000aa"
"#;
    assert!(
        ClusterSpec::parse(zero_connections).is_err(),
        "connections = 0 must be rejected"
    );

    let bad_overcommit = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
overcommit = 0.5

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"
"#;
    assert!(
        ClusterSpec::parse(bad_overcommit).is_err(),
        "overcommit < 1 must be rejected"
    );

    let zero_put_away = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
put_away = { file = "/var/lib/virtax/put-away", size = 0 }

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"
"#;
    let err = ClusterSpec::parse(zero_put_away).expect_err("put_away.size = 0 must fail");
    assert!(err.to_string().contains("put_away.size"));

    let mapping_put_away = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
put_away = { file = "/var/lib/virtax/put-away", size = "64GiB" }
move_reader = "mapping"

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"
"#;
    let err = ClusterSpec::parse(mapping_put_away)
        .expect_err("put_away with move_reader = \"mapping\" must fail");
    assert!(err.to_string().contains("move_reader"), "{err}");

    let checked_put_away =
        mapping_put_away.replace("move_reader = \"mapping\"", "move_self_check = true");
    let err = ClusterSpec::parse(&checked_put_away)
        .expect_err("put_away with move_self_check = true must fail");
    assert!(err.to_string().contains("move_self_check"), "{err}");

    let bad_header_name = r#"
[cluster.telemetry]
endpoint = "https://otel.example.com:4317"
headers = { "bad header name" = "value" }

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let spec = ClusterSpec::parse(bad_header_name).expect("parses telemetry spec");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let err = render_all(&spec, &state)
        .err()
        .expect("invalid OTLP header name must fail Virtax telemetry validation");
    assert!(err.to_string().contains("telemetry"));
}

#[test]
fn storage_systemd_unit_timeout_covers_default_push_before_stop() {
    assert!(
        STORAGE_UNIT.contains("TimeoutStopSec=120s"),
        "virtax-storage.service TimeoutStopSec must exceed default push_before_stop_seconds (100s)"
    );
}

#[test]
fn a_failed_storage_start_leaves_the_worker_able_to_retry() {
    let storage_in = |directive: &str| {
        WORKER_UNIT.lines().any(|line| {
            line.strip_prefix(directive).is_some_and(|units| {
                units
                    .split_whitespace()
                    .any(|unit| unit == "virtax-storage.service")
            })
        })
    };
    assert!(storage_in("Wants=") && storage_in("After="));
    assert!(
        storage_in("PartOf="),
        "stopping storage must stop the worker"
    );
    assert!(
        !storage_in("Requires="),
        "a failed dependency cancels the start job before Restart= applies"
    );
    assert!(
        WORKER_UNIT
            .contains("ExecStartPre=/usr/bin/systemctl is-active --quiet virtax-storage.service")
    );
    assert!(WORKER_UNIT.contains("Restart=on-failure"));
}

#[test]
fn rejects_missing_default_and_endpoint_issuers() {
    let missing_default_with_auto_ca = r#"
[cluster]
default_issuer = "letsencrypt"

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let spec = ClusterSpec::parse(missing_default_with_auto_ca).expect("parses spec");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let err = render_all(&spec, &state)
        .err()
        .expect("missing default_issuer must fail render");
    assert!(
        err.to_string().contains("cluster.default_issuer"),
        "unexpected error: {err:#}"
    );

    let missing_default_with_custom_issuers = r#"
[cluster]
default_issuer = "missing"

[[cluster.issuers]]
kind = "acme"
name = "letsencrypt"
directory = "https://acme-v02.api.letsencrypt.org/directory"
challenges = ["http-01"]

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let spec = ClusterSpec::parse(missing_default_with_custom_issuers).expect("parses spec");
    let state = ClusterState::load_or_init(temp.path(), false).expect("init state");
    let err = render_all(&spec, &state)
        .err()
        .expect("missing default_issuer among custom issuers must fail render");
    assert!(
        err.to_string().contains("cluster.default_issuer"),
        "unexpected error: {err:#}"
    );

    let missing_api_issuer = r#"
[cluster.api]
hostname = "api.example.com"
issuer = "nonexistent"

[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"
"#;
    let spec = ClusterSpec::parse(missing_api_issuer).expect("parses spec");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let err = render_all(&spec, &state)
        .err()
        .expect("missing cluster.api.issuer must fail render");
    assert!(
        err.to_string().contains("cluster.api.issuer"),
        "unexpected error: {err:#}"
    );
}

/// A worker given nothing optional in the cluster spec has none of the
/// move, memory or swap settings rendered into its configuration, and so
/// runs the build's defaults: moves straight, a connection for each of a
/// move's calls, read through a mapping, no self-check, nothing put away.
#[test]
fn a_plain_worker_renders_no_optional_setting_and_runs_the_defaults() {
    let input = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"
"#;
    let spec = ClusterSpec::parse(input).expect("a plain spec");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&spec, &state).expect("render cluster");
    let text = &rendered.workers[0].worker_toml;
    for key in [
        "move_connections",
        "move_way",
        "move_reader",
        "move_self_check",
        "put_away",
        "overcommit",
        "spare",
        "longest",
    ] {
        assert!(!text.contains(key), "{key} is rendered: {text}");
    }
    let config: Configuration = toml::from_str(text).expect("valid worker-0.toml");
    assert_eq!(config.own.move_connections, MoveConnections::Each);
    assert_eq!(config.own.move_way, MoveWay::Straight);
    assert_eq!(config.own.move_reader(), Ok(MoveReader::Mapping));
    assert_eq!(config.own.move_self_check(), Ok(false));
    assert_eq!(config.own.put_away, None);
    assert_eq!(config.own.overcommit, Overcommit::default());
    assert_eq!(config.own.worker().spare, 2);
    assert_eq!(config.own.longest(), 8);
}

/// A worker given `move_connections` has it rendered into its own section
/// as given; a word it does not know is refused, naming the setting and the
/// word.
#[test]
fn move_connections_is_rendered_as_given_and_a_wrong_word_is_refused() {
    let spec = |connections: &str| {
        format!(
            r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.2"
at = "10.0.0.2"
move_connections = "{connections}"

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"
"#
        )
    };
    let parsed = ClusterSpec::parse(&spec("shared")).expect("a spec with shared");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), true).expect("init state");
    let rendered = render_all(&parsed, &state).expect("render cluster");
    let text = &rendered.workers[0].worker_toml;
    let own = text.split("[own]").nth(1).expect("an own section");
    assert!(own.contains("move_connections = \"shared\""), "{text}");
    let config: Configuration = toml::from_str(text).expect("valid worker-0.toml");
    assert_eq!(config.own.move_connections, MoveConnections::Shared);

    let refused =
        ClusterSpec::parse(&spec("many")).expect_err("a word move_connections does not know");
    let said = format!("{refused:#}");
    assert!(
        said.contains("move_connections") && said.contains("many"),
        "{said}"
    );
}

fn controls(count: usize) -> String {
    (0..count)
        .map(|n| {
            format!(
                "[[control]]\nname = \"ctl-{n}\"\nssh = \"ubuntu@10.0.0.{host}\"\nat = \"10.0.0.{host}\"\n\n",
                host = n + 1
            )
        })
        .collect()
}

fn rendered(input: &str) -> crate::render::RenderedCluster {
    let spec = ClusterSpec::parse(input).expect("a valid cluster.toml");
    let temp = TempDir::new().expect("temp dir");
    let state = ClusterState::load_or_init(temp.path(), spec.cluster.issuers.is_empty())
        .expect("init state");
    render_all(&spec, &state).expect("render cluster")
}

/// Five control nodes are taken: each one's configuration names all five as
/// the control nodes, in the file's order, and itself as its own node.
#[test]
fn five_control_nodes_each_have_the_other_four_as_peers() {
    let rendered = rendered(&controls(5));
    assert_eq!(rendered.controls.len(), 5);
    let all: Vec<(String, String)> = (0..5)
        .map(|n| (format!("ctl-{n}"), format!("10.0.0.{}", n + 1)))
        .collect();
    for (n, control) in rendered.controls.iter().enumerate() {
        let config: Configuration =
            toml::from_str(&control.control_toml).expect("valid control.toml");
        assert_eq!(config.own.name.as_str(), format!("ctl-{n}"));
        let peers: Vec<(String, String)> = config
            .common
            .controls
            .iter()
            .map(|peer| (peer.name.as_str().to_owned(), peer.at.to_string()))
            .collect();
        assert_eq!(peers, all, "the control nodes ctl-{n} is given");
    }
}

/// One, three or five control nodes are taken; an even number, none or
/// more than five are refused in the words of the setting.
#[test]
fn control_nodes_are_one_three_or_five() {
    for count in [1, 3, 5] {
        ClusterSpec::parse(&controls(count)).expect("an odd number up to five is taken");
    }
    for (count, words) in [
        (
            0,
            "[[control]] is one control node, or three, or five: cluster.toml has none",
        ),
        (
            4,
            "[[control]] is one control node, or three, or five: cluster.toml has 4, an even number",
        ),
        (
            6,
            "[[control]] is one control node, or three, or five: cluster.toml has 6, an even number",
        ),
        (
            7,
            "[[control]] is one control node, or three, or five: cluster.toml has 7, more than five",
        ),
    ] {
        let error = ClusterSpec::parse(&controls(count)).expect_err("refused");
        assert_eq!(error.to_string(), words, "{count} control nodes");
    }
}

/// The move times given in `[cluster]` reach every node's `[common]`; left
/// out, no node's configuration names them and the nodes run the defaults.
#[test]
fn move_times_are_rendered_into_every_node_when_given_and_absent_otherwise() {
    let nodes = format!(
        "{}\n{}",
        controls(1),
        r#"
[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.20"
at = "10.0.0.20"

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"

[[ingress]]
name = "ingress-0"
ssh = "ubuntu@10.0.0.30"
at = "10.0.0.30"
addresses = ["203.0.113.10"]
"#
    );
    let given = rendered(&format!(
        "[cluster]\nmove_still = 0.03\nmove_still_at_most = 2\n\n{nodes}"
    ));
    let plain = rendered(&nodes);
    let texts = |cluster: &crate::render::RenderedCluster| -> Vec<String> {
        vec![
            cluster.controls[0].control_toml.clone(),
            cluster.workers[0].worker_toml.clone(),
            cluster.ingress[0].ingress_toml.clone(),
        ]
    };
    for text in texts(&given) {
        let config: Configuration = toml::from_str(&text).expect("valid node toml");
        assert_eq!(config.common.move_still, Some(Span(0.03)), "{text}");
        assert_eq!(config.common.move_still_at_most, Some(Span(2.0)), "{text}");
    }
    for text in texts(&plain) {
        assert!(!text.contains("move_still"), "{text}");
        let config: Configuration = toml::from_str(&text).expect("valid node toml");
        assert_eq!(config.common.move_still, None);
        assert_eq!(config.common.move_still_at_most, None);
    }
}

/// What a worker would refuse at its start is refused here, in the words of
/// the settings.
#[test]
fn move_times_that_cannot_be_are_refused() {
    for (cluster, words) in [
        (
            "move_still = 0",
            "cluster.move_still = 0 is not a positive number of seconds",
        ),
        (
            "move_still_at_most = -1",
            "cluster.move_still_at_most = -1 is not a positive number of seconds",
        ),
        (
            "move_still = 0.5\nmove_still_at_most = 0.1",
            "cluster.move_still (0.5 s) is longer than cluster.move_still_at_most (0.1 s)",
        ),
    ] {
        let input = format!("[cluster]\n{cluster}\n\n{}", controls(1));
        let error = ClusterSpec::parse(&input).expect_err("refused");
        assert_eq!(error.to_string(), words);
    }
}

const TELEMETRY: &str = r#"
[cluster.telemetry]
endpoint = "https://otel.example.com:4317"
"#;

const EVERY_PROGRAM: &str = r#"
[[control]]
name = "ctl-0"
ssh = "ubuntu@10.0.0.1"
at = "10.0.0.1"

[[worker]]
name = "worker-0"
ssh = "ubuntu@10.0.0.20"
at = "10.0.0.20"

[worker.storage.pools.local-file]
file = "/var/lib/virtax/pool.img"
size = "32GiB"

[[ingress]]
name = "ingress-0"
ssh = "ubuntu@10.0.0.30"
at = "10.0.0.30"
addresses = ["203.0.113.10"]
"#;

/// The endpoint each of the five programs the installer starts would export
/// to, read from the file that program is given: control, the console beside
/// it (which its unit gives the control node's configuration), the worker,
/// its storage server and the ingress node.
fn endpoints(cluster: &crate::render::RenderedCluster) -> [(&'static str, Option<String>); 5] {
    let common = |text: &str| -> Option<String> {
        let config: Configuration = toml::from_str(text).expect("valid node toml");
        config.common.telemetry.map(|telemetry| telemetry.endpoint)
    };
    let storage: toml::Table =
        toml::from_str(&cluster.workers[0].storage_toml).expect("valid storage.toml");
    let storage = storage
        .get("telemetry")
        .and_then(|telemetry| telemetry.get("endpoint"))
        .and_then(toml::Value::as_str)
        .map(str::to_owned);
    [
        ("control", common(&cluster.controls[0].control_toml)),
        ("console", common(&cluster.controls[0].control_toml)),
        ("worker", common(&cluster.workers[0].worker_toml)),
        ("storage", storage),
        ("ingress", common(&cluster.ingress[0].ingress_toml)),
    ]
}

#[test]
fn the_console_reads_the_control_nodes_configuration() {
    let start = CONSOLE_UNIT
        .lines()
        .find(|line| line.starts_with("ExecStart="))
        .expect("the console unit starts the console");
    assert!(
        start.contains("--config /etc/virtax/control.toml"),
        "the console is not given the control node's configuration: {start}"
    );
}

/// The cluster file's telemetry settings reach every program the installer
/// starts on a node; without them none of the five is given any.
#[test]
fn telemetry_reaches_every_program_when_asked_and_none_otherwise() {
    let asked = rendered(&format!("{TELEMETRY}\n{EVERY_PROGRAM}"));
    for (program, endpoint) in endpoints(&asked) {
        let endpoint = endpoint.unwrap_or_else(|| panic!("{program} is given no telemetry"));
        assert!(
            endpoint.starts_with("https://otel.example.com:4317"),
            "{program}: {endpoint}"
        );
    }
    let plain = rendered(EVERY_PROGRAM);
    for (program, endpoint) in endpoints(&plain) {
        assert_eq!(
            endpoint, None,
            "{program} is given telemetry nobody asked for"
        );
    }
}
#[test]
fn the_cluster_file_turns_usage_reports_off_in_every_node_as_given() {
    let file = |cluster: &str| {
        format!(
            "{cluster}\n[[control]]\nname = \"ctl-0\"\nssh = \"ubuntu@10.0.0.1\"\nat = \"10.0.0.1\"\n"
        )
    };
    for (cluster, said) in [
        ("", UsageReports::Sent),
        ("[cluster]\nusage_reports = true", UsageReports::Sent),
        ("[cluster]\nusage_reports = false", UsageReports::TurnedOff),
    ] {
        let spec = ClusterSpec::parse(&file(cluster)).expect("valid cluster config");
        let temp = TempDir::new().expect("temp dir");
        let state = ClusterState::load_or_init(temp.path(), spec.cluster.issuers.is_empty())
            .expect("init state");
        let rendered = render_all(&spec, &state).expect("render cluster");
        let cfg: Configuration =
            toml::from_str(&rendered.controls[0].control_toml).expect("valid control.toml");
        assert_eq!(cfg.common.usage_reports, said, "{cluster}");
    }
}
