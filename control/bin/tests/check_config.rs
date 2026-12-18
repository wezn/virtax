#![allow(clippy::unwrap_used)]

use std::process::{Command, Output};

fn checked(text: &str) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("ctl-0.toml");
    std::fs::write(
        &file,
        text.replace("KEEP", &directory.path().join("keep").display().to_string()),
    )
    .unwrap();
    Command::new(env!("CARGO_BIN_EXE_virtax-control"))
        .args(["--config", file.to_str().unwrap(), "check-config"])
        .env("VIRTAX_LOG", "off")
        .output()
        .expect("control runs")
}

const CONTROL: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\nkeep = \"KEEP\"\n";

#[test]
fn check_config_says_ok_for_a_configuration_control_starts_with_and_names_the_key_it_cannot_use() {
    let output = checked(CONTROL);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");

    let output = checked(&CONTROL.replace("[common]\n", "[common]\nsecret_soon = \"hunter2\"\n"));
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.starts_with("error: "), "{said}");
    assert!(
        said.contains("secret_soon") && said.contains("line 2"),
        "{said}"
    );
    assert!(!said.contains("hunter2"), "{said}");
}

#[test]
fn a_control_node_s_file_that_gives_an_endpoint_in_a_fabric_is_refused() {
    let output = checked(&format!(
        "{CONTROL}\n[own.evpn]\nas = 4200001021\nendpoint = \"192.0.2.21\"\nlinks = [\"ens6f0np0\"]\n"
    ));
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.contains("only a worker's configuration has"), "{said}");
}

/// The configuration of control node `name` among ctl-0 and ctl-1, with
/// `reserved` under its common table, written into `directory`.
fn control_of(
    directory: &std::path::Path,
    name: &str,
    at: &str,
    reserved: &str,
) -> std::path::PathBuf {
    let file = directory.join(format!("{name}.toml"));
    std::fs::write(
        &file,
        format!(
            "[common]\ncontrols = [{{ name = \"ctl-0\", at = \"10.0.0.1\" }}, {{ name = \"ctl-1\", at = \"10.0.0.2\" }}]\n{reserved}\n\n[own]\nname = \"{name}\"\nat = \"{at}\"\nkeep = \"{}\"\n",
            directory.join(name).display()
        ),
    )
    .unwrap();
    file
}

fn checked_against(own: &std::path::Path, others: &[&std::path::Path]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_virtax-control"));
    command.args(["--config", own.to_str().unwrap(), "check-config"]);
    command.args(others.iter().map(|other| other.to_str().unwrap()));
    command
        .env("VIRTAX_LOG", "off")
        .output()
        .expect("control runs")
}

#[test]
fn check_config_names_two_control_nodes_given_different_reserved_lists() {
    let directory = tempfile::tempdir().unwrap();
    let one = control_of(
        directory.path(),
        "ctl-0",
        "10.0.0.1",
        "reserved = { vnis = [18, 19], targets = [\"65000:18\"] }",
    );
    let same = control_of(
        directory.path(),
        "ctl-1",
        "10.0.0.2",
        "reserved = { vnis = [19, 18], targets = [\"65000:18\"] }",
    );
    let output = checked_against(&one, &[&same]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");

    let other = control_of(
        directory.path(),
        "ctl-1",
        "10.0.0.2",
        "reserved = { vnis = [18], targets = [\"65000:18\"] }",
    );
    let output = checked_against(&one, &[&other]);
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains(
            "control node ctl-0 and control node ctl-1 are given different reserved lists"
        ),
        "{said}"
    );
    assert!(!said.contains("65000:18"), "no value is said: {said}");
}
