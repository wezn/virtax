use super::*;
use crate::configuration::{Configuration, Unreadable};

const BASE: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n\n[own]\nname = \"worker-0\"\nat = \"10.0.0.2\"\n";
const GOOD: &str =
    "as = 4200001021\nendpoint = \"192.0.2.21\"\nlinks = [\"ens6f0np0\", \"ens6f1np1\"]\n";

fn file(text: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().expect("a directory");
    let path = directory.path().join("node.toml");
    std::fs::write(&path, text).expect("written");
    (directory, path)
}

#[test]
fn a_file_without_an_endpoint_loads_for_every_kind_of_node() {
    let (_directory, path) = file(BASE);
    assert!(Configuration::load_worker(&path).is_ok(), "a worker's");
    assert!(Configuration::load(&path).is_ok(), "a control node's");
    let configuration: Configuration = toml::from_str(BASE).expect("it parses");
    assert!(!configuration.gives_an_endpoint(), "and an ingress node's");
    assert_eq!(configuration.evpn(), Ok(None));
}

#[test]
fn a_worker_reads_its_endpoint_through_the_one_rule() {
    let (_directory, path) = file(&format!("{BASE}\n[own.evpn]\n{GOOD}"));
    let read = Configuration::load_worker(&path)
        .expect("it loads")
        .evpn()
        .expect("an endpoint")
        .expect("given");
    assert_eq!(read.number.get(), 4_200_001_021);
    assert_eq!(read.address, std::net::Ipv4Addr::new(192, 0, 2, 21));
    let links: Vec<&str> = read.links.iter().map(Link::as_str).collect();
    assert_eq!(links, ["ens6f0np0", "ens6f1np1"]);
}

#[test]
fn only_a_worker_s_file_may_give_an_endpoint() {
    let (_directory, path) = file(&format!("{BASE}\n[own.evpn]\n{GOOD}"));
    assert!(matches!(
        Configuration::load(&path),
        Err(Unreadable::OnlyAWorker { .. })
    ));
}

#[test]
fn a_fault_the_rule_finds_does_not_load_and_names_itself() {
    let (_directory, path) = file(&format!(
        "{BASE}\n[own.evpn]\nas = 65535\nendpoint = \"127.0.0.1\"\nlinks = []\n"
    ));
    let Err(Unreadable::NotAnEndpoint {
        source: EvpnUnusable::NotAnEndpoint(fault),
        ..
    }) = Configuration::load_worker(&path)
    else {
        panic!("refused as no endpoint");
    };
    assert_eq!(
        fault.why(),
        "as-not-a-number",
        "the first fault in the spec's order"
    );
}

#[test]
fn a_setting_in_a_form_that_cannot_be_read_leaves_the_configuration_unreadable() {
    for evpn in [
        "as = 65000\nendpoint = \"192.0.2.21\"\nlinks = \"ens6f0np0\"\n",
        "as = \"65000\"\nendpoint = \"192.0.2.21\"\nlinks = [\"a\"]\n",
        "as = 65000\nendpoint = 3221225985\nlinks = [\"a\"]\n",
        "as = 65000\nendpoint = \"192.0.2.21\"\nlinks = [\"a\"]\npeer = \"x\"\n",
    ] {
        let (_directory, path) = file(&format!("{BASE}\n[own.evpn]\n{evpn}"));
        assert!(
            matches!(
                Configuration::load_worker(&path),
                Err(Unreadable::Parse { .. })
            ),
            "{evpn}"
        );
    }
}

#[test]
fn an_endpoint_is_never_judged_against_a_node_address_or_a_block_that_cannot_be_read() {
    let named = BASE.replace("at = \"10.0.0.2\"", "at = \"worker-0.example\"");
    let (_directory, path) = file(&format!("{named}\n[own.evpn]\n{GOOD}"));
    assert!(matches!(
        Configuration::load_worker(&path),
        Err(Unreadable::NotAnEndpoint {
            source: EvpnUnusable::NodeNotAnAddress(_),
            ..
        })
    ));
    let (_directory, plain) = file(&named);
    assert!(
        Configuration::load_worker(&plain).is_ok(),
        "without an endpoint a name is the node's to have"
    );
    let configuration: Configuration = toml::from_str(&format!(
        "{}\n[own.evpn]\n{GOOD}",
        BASE.replace("[own]", "addresses = \"nonsense\"\n\n[own]")
    ))
    .expect("it parses");
    assert!(matches!(
        configuration.evpn(),
        Err(EvpnUnusable::AddressesNotABlock(_))
    ));
}

#[test]
fn a_number_that_is_not_whole_is_no_as_number_and_an_empty_endpoint_no_address() {
    for (evpn, why) in [
        (
            "as = 65000.5\nendpoint = \"192.0.2.21\"\nlinks = [\"a\"]\n",
            "as-not-a-number",
        ),
        (
            "as = 65000.0\nendpoint = \"192.0.2.21\"\nlinks = [\"a\"]\n",
            "as-not-a-number",
        ),
        (
            "as = 65000\nendpoint = \"\"\nlinks = [\"a\"]\n",
            "endpoint-not-an-address",
        ),
    ] {
        let (_directory, path) = file(&format!("{BASE}\n[own.evpn]\n{evpn}"));
        let Err(Unreadable::NotAnEndpoint {
            source: EvpnUnusable::NotAnEndpoint(fault),
            ..
        }) = Configuration::load_worker(&path)
        else {
            panic!("{evpn}: refused as no endpoint");
        };
        assert_eq!(fault.why(), why, "{evpn}");
    }
}
