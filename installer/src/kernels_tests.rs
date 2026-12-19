use std::process::Command;

use tempfile::TempDir;

use crate::up::{ReleaseManifest, kernel_check};

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");

#[test]
fn the_manifest_reads_without_kernels_and_still_reads_an_older_one() {
    let new: ReleaseManifest = serde_json::from_str(
        r#"{"version":"r2","host_module_source":"5ce5","host_module_deb":"virtax-host-dkms_r2_all.deb","guest_library":"g"}"#,
    )
    .expect("a manifest of a release that carries the module only as its source");
    assert_eq!(new.version, "r2");
    assert_eq!(new.glibc, None, "a release before it said no C library");
    let said: ReleaseManifest = serde_json::from_str(
        r#"{"version":"r3","host_module_deb":"virtax-host-dkms_r3_all.deb","guest_library":"g","glibc":"2.34"}"#,
    )
    .expect("a manifest that says the C library its programs need");
    assert_eq!(said.glibc.as_deref(), Some("2.34"));
    let old: ReleaseManifest = serde_json::from_str(
        r#"{"version":"r1","kernel_release":"6.17.0-42-generic","kernel_releases":["6.17.0-42-generic"],"kernel_compilers":{"6.17.0-42-generic":"gcc-13"},"guest_library":"g"}"#,
    )
    .expect("an older manifest, with the kernels it built the module for");
    assert_eq!(old.version, "r1");
}

/// What the worker preflight says on a host that runs `running` for a release
/// that carries no package of the module's source.
pub(crate) fn checked_without_package(running: &str) -> (bool, String) {
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "uname() {{ echo {running}; }}\n{}",
            kernel_check("r2", false)
        ))
        .output()
        .expect("sh runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    )
}

#[test]
fn the_preflight_refuses_a_release_without_the_modules_package_whatever_the_kernel() {
    for running in ["7.0.0-44-generic", "6.17.0-boxd+"] {
        assert_eq!(
            checked_without_package(running),
            (
                false,
                "release r2 carries no package of the host module's source, and this installer installs the module only from that package: install release r2 with its own virtax-install".to_owned()
            )
        );
    }
}

/// Runs install-node.sh as a worker with stand-in commands: `uname` answers `running`, `curl` serves a release whose
/// manifest names the module's package `package` (none: a release from before packages), and every command that
/// changes a host only records that it was called.
pub(crate) fn install_node_as_worker(
    running: &str,
    package: Option<&str>,
) -> (i32, String, Vec<String>) {
    let dir = TempDir::new().expect("a directory");
    let bin = dir.path().join("bin");
    let served = dir.path().join("served");
    let called = dir.path().join("called");
    std::fs::create_dir_all(&bin).expect("a bin");
    std::fs::create_dir_all(&served).expect("a release");
    let manifest = format!(
        "{{\n  \"version\": \"r1\",\n{}  \"guest_library\": \"g\"\n}}\n",
        package.map_or(String::new(), |deb| format!(
            "  \"host_module_source\": \"5ce5\",\n  \"host_module_deb\": \"{deb}\",\n"
        ))
    );
    std::fs::write(served.join("manifest.json"), &manifest).expect("a manifest");
    let sum = Command::new("sha256sum")
        .arg(served.join("manifest.json"))
        .output()
        .expect("sha256sum runs");
    let sum = String::from_utf8_lossy(&sum.stdout);
    let sum = sum.split_whitespace().next().expect("a sum");
    std::fs::write(served.join("SHA256SUMS"), format!("{sum}  manifest.json\n")).expect("sums");
    let script = |name: &str, body: &str| {
        crate::stubs::executable(&bin.join(name), &format!("#!/bin/sh\n{body}\n"));
    };
    let record = |name: &str| format!("echo {name} \"$@\" >> {}; exit 0", called.display());
    script("id", "echo 0");
    script(
        "uname",
        &format!(r#"if [ "$1" = -m ]; then echo x86_64; else echo {running}; fi"#),
    );
    script("dpkg", "exit 0");
    script(
        "curl",
        &format!(
            "echo curl \"$@\" >> {called}\nwhile [ $# -gt 0 ]; do case \"$1\" in -o) dest=$2; shift 2 ;; http*) url=$1; shift ;; *) shift ;; esac; done\nsrc={served}/$(basename \"$url\")\n[ -f \"$src\" ] || exit 22\ncp \"$src\" \"$dest\"",
            called = called.display(),
            served = served.display()
        ),
    );
    for changing in [
        "mkdir",
        "chmod",
        "apt-get",
        "install",
        "systemctl",
        "tar",
        "depmod",
        "mv",
    ] {
        script(changing, &record(changing));
    }
    let output = Command::new("bash")
        .arg("-c")
        .arg(INSTALL_NODE)
        .arg("install-node.sh")
        .args([
            "--role",
            "worker",
            "--base-url",
            "http://release.example",
            "--version",
            "r1",
        ])
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("bash runs");
    let calls = std::fs::read_to_string(&called)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        calls,
    )
}

pub(crate) fn changed(calls: &[String]) -> Vec<&String> {
    calls
        .iter()
        .filter(|call| !call.starts_with("curl "))
        .collect()
}

#[test]
fn a_worker_below_6_17_is_refused_before_anything_is_fetched_or_changed() {
    let (code, said, calls) =
        install_node_as_worker("6.8.0-149-generic", Some("virtax-host-dkms_r1_all.deb"));
    assert_eq!(code, 1);
    assert_eq!(
        said,
        "this host runs kernel 6.8.0-149-generic, and the host module needs 6.17 or later: start the host on a newer kernel of its distribution, such as Ubuntu 24.04's HWE kernel (apt install linux-generic-hwe-24.04) or Debian 13's from its backports (with trixie-backports in apt's sources: apt install -t trixie-backports linux-image-amd64)"
    );
    assert!(calls.is_empty(), "{calls:?}");
}

#[test]
fn a_worker_given_a_release_without_the_modules_package_is_refused_before_anything_is_changed() {
    let (code, said, calls) = install_node_as_worker("7.0.0-44-generic", None);
    assert_eq!(code, 1);
    assert!(
        said.ends_with(
            "release r1 carries no package of the host module's source, and this installer installs the module only from that package: install release r1 with its own virtax-install"
        ),
        "{said}"
    );
    assert!(changed(&calls).is_empty(), "{calls:?}");
    assert!(
        calls.iter().any(|call| call.contains("manifest.json")),
        "{calls:?}"
    );
}

#[test]
fn a_worker_the_module_cannot_be_built_on_is_refused_before_anything_is_changed() {
    // No configuration of the kernel here (neither its build directory nor
    // /boot has one): the package could not build the module.
    let (code, said, calls) =
        install_node_as_worker("7.0.0-999-nowhere", Some("virtax-host-dkms_r1_all.deb"));
    assert_eq!(code, 1);
    assert!(
        said.ends_with(
            "this host runs kernel 7.0.0-999-nowhere, and the host module cannot be built for it: its configuration is in neither /lib/modules/7.0.0-999-nowhere/build nor /boot/config-7.0.0-999-nowhere"
        ),
        "{said}"
    );
    assert!(changed(&calls).is_empty(), "{calls:?}");
}

#[test]
fn every_worker_the_preflight_finds_wrong_is_named_in_one_refusal() {
    let refused = crate::up::preflight_refusal(vec![
        "preflight failed on node 'w2' (w2): this host runs kernel 6.8.0-149-generic, and the host module needs 6.17 or later: start the host on a newer kernel of its distribution, such as Ubuntu 24.04's HWE kernel (apt install linux-generic-hwe-24.04) or Debian 13's from its backports (with trixie-backports in apt's sources: apt install -t trixie-backports linux-image-amd64)".to_owned(),
        "preflight failed on node 'w1' (w1): this host runs kernel 6.8.0-149-generic, and the host module needs 6.17 or later: start the host on a newer kernel of its distribution, such as Ubuntu 24.04's HWE kernel (apt install linux-generic-hwe-24.04) or Debian 13's from its backports (with trixie-backports in apt's sources: apt install -t trixie-backports linux-image-amd64)".to_owned(),
    ])
    .expect_err("a refusal");
    let said = format!("{refused:#}");
    assert!(
        said.starts_with("preflight refused the rollout before any node was changed:"),
        "{said}"
    );
    assert!(said.contains("'w1'") && said.contains("'w2'"), "{said}");
    assert!(crate::up::preflight_refusal(Vec::new()).is_ok());
}

#[test]
fn a_worker_needing_a_newer_kernel_is_told_its_own_debian_package() {
    let check = crate::up::install_node_function("kernel_new_enough").expect("worker check");
    for (machine, deb) in [("aarch64", "arm64"), ("x86_64", "amd64")] {
        let output = Command::new("sh")
            .arg("-ec")
            .arg(format!(
                "osrelease=/dev/null\nuname() {{ echo {machine}; }}\n{check}kernel_new_enough 6.12"
            ))
            .output()
            .expect("preflight runs");
        assert!(!output.status.success());
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(
            message.contains(&format!("linux-image-{deb})")),
            "{message}"
        );
    }
}

#[test]
fn all_nodes_must_match_the_release_and_workers_need_four_kib_pages() {
    let legacy = r#"{"version":"old","guest_library":"g"}"#;
    let arm = r#"{"version":"new","guest_library":"g","linux_arch":"arm64"}"#;
    let intel = r#"{"version":"new","guest_library":"g","linux_arch":"x86_64"}"#;
    for (json, cpu, role, page, passes) in [
        (legacy, "x86_64", "control", 4096, true),
        (legacy, "aarch64", "worker", 4096, false),
        (arm, "aarch64", "control", 65536, true),
        (arm, "aarch64", "worker", 4096, true),
        (arm, "aarch64", "worker", 65536, false),
        (arm, "x86_64", "ingress", 4096, false),
        (intel, "x86_64", "worker", 4096, true),
        (intel, "aarch64", "control", 4096, false),
        (intel, "riscv64", "ingress", 4096, false),
    ] {
        let manifest: ReleaseManifest = serde_json::from_str(json).expect("manifest");
        let result = Command::new("sh")
            .arg("-ec")
            .arg(format!(
                "uname() {{ echo {cpu}; }}\ngetconf() {{ echo {page}; }}\n{}",
                manifest.architecture_check(role)
            ))
            .output()
            .expect("preflight runs");
        assert_eq!(
            result.status.success(),
            passes,
            "{json} {cpu} {role} {page}: {result:?}"
        );
    }
    assert!(serde_json::from_str::<ReleaseManifest>(&arm.replace("arm64", "unknown")).is_err());
}
