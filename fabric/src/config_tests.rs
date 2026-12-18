use std::collections::BTreeMap;

use super::*;

struct Host(BTreeMap<String, Card>);

impl Cards for Host {
    fn card(&self, link: &Link) -> Option<Card> {
        self.0.get(link.as_str()).cloned()
    }
}

fn node() -> Node {
    Node {
        address: Some(Ipv4Addr::new(192, 0, 2, 10)),
        machines: virtax_fabric_endpoint::Block::parse("10.64.0.0/10").expect("a block"),
    }
}

fn host() -> Host {
    let free = Card {
        master: None,
        addresses: vec![],
    };
    Host(BTreeMap::from([
        ("ens6f0".to_owned(), free.clone()),
        ("ens6f1".to_owned(), free),
        (
            "bond0-port".to_owned(),
            Card {
                master: Some(Master::Bond),
                addresses: vec![],
            },
        ),
        (
            "br-port".to_owned(),
            Card {
                master: Some(Master::Bridge),
                addresses: vec![],
            },
        ),
        (
            "eno1".to_owned(),
            Card {
                master: None,
                addresses: vec![Ipv4Addr::new(192, 0, 2, 10)],
            },
        ),
    ]))
}

fn written(toml_text: &str) -> Written {
    toml::from_str(toml_text).expect("readable")
}

fn why(toml_text: &str) -> Why {
    fits(&written(toml_text), node(), &host())
        .expect_err("not an endpoint")
        .why
}

#[test]
fn an_endpoint_with_its_number_address_and_links_fits() {
    let config = fits(
        &written(
            r#"as = 4200001021
endpoint = "10.255.0.21"
links = ["ens6f0", "ens6f1"]"#,
        ),
        node(),
        &host(),
    )
    .expect("an endpoint");
    assert_eq!(config.as_number().get(), 4_200_001_021);
    assert_eq!(config.endpoint().get(), Ipv4Addr::new(10, 255, 0, 21));
    assert_eq!(config.links(), [Link::new("ens6f0"), Link::new("ens6f1")]);
}

#[test]
fn each_way_an_endpoint_can_be_wrong_has_its_name() {
    let cases = [
        (
            r#"endpoint = "10.255.0.21"
links = ["ens6f0"]"#,
            Why::AsMissing,
        ),
        (
            r#"as = 0
endpoint = "10.255.0.21"
links = ["ens6f0"]"#,
            Why::AsNotANumber,
        ),
        (
            r#"as = 4294967296
endpoint = "10.255.0.21"
links = ["ens6f0"]"#,
            Why::AsNotANumber,
        ),
        (
            r#"as = "65000"
endpoint = "10.255.0.21"
links = ["ens6f0"]"#,
            Why::AsNotANumber,
        ),
        (
            r#"as = 65000
links = ["ens6f0"]"#,
            Why::EndpointMissing,
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.0/24"
links = ["ens6f0"]"#,
            Why::EndpointNotAnAddress,
        ),
        (
            r#"as = 65000
endpoint = "fd00::1"
links = ["ens6f0"]"#,
            Why::EndpointNotAnAddress,
        ),
        (
            r#"as = 65000
endpoint = "192.0.2.10"
links = ["ens6f0"]"#,
            Why::EndpointIsTheNode,
        ),
        (
            r#"as = 65000
endpoint = "10.64.0.9"
links = ["ens6f0"]"#,
            Why::EndpointInAddresses,
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.21""#,
            Why::LinksMissing,
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.21"
links = ["ens6f0", "ens6f0"]"#,
            Why::LinkTwice(Link::new("ens6f0")),
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.21"
links = ["ens6f0", "ens9"]"#,
            Why::LinkNotThere(Link::new("ens9")),
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.21"
links = ["bond0-port"]"#,
            Why::LinkInUse(Link::new("bond0-port")),
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.21"
links = ["br-port"]"#,
            Why::LinkInUse(Link::new("br-port")),
        ),
        (
            r#"as = 65000
endpoint = "10.255.0.21"
links = ["eno1"]"#,
            Why::LinkInUse(Link::new("eno1")),
        ),
    ];
    let more = [
        ("as = 23456", Why::AsNotANumber),
        ("as = 65535", Why::AsNotANumber),
        ("as = 4294967295", Why::AsNotANumber),
    ];
    for (as_line, expected) in more {
        let text = format!("{as_line}\nendpoint = \"10.255.0.21\"\nlinks = [\"ens6f0\"]");
        assert_eq!(why(&text), expected, "{text}");
    }
    for endpoint in [
        "0.0.0.0",
        "255.255.255.255",
        "127.0.0.1",
        "224.0.0.5",
        "169.254.1.1",
        "240.0.0.1",
        "0.1.2.3",
    ] {
        let text = format!("as = 65000\nendpoint = \"{endpoint}\"\nlinks = [\"ens6f0\"]");
        assert_eq!(why(&text), Why::EndpointNotAnAddress, "{text}");
    }
    let text = "as = 65000\nendpoint = \"10.255.0.21\"\nlinks = [\"eno1\", \"ens9\"]";
    assert_eq!(
        why(text),
        Why::LinkNotThere(Link::new("ens9")),
        "a link not there is said before a link in use, whichever comes first"
    );
    for (text, expected) in cases {
        assert_eq!(why(text), expected, "{text}");
    }
}

#[test]
fn the_configuration_alone_never_asks_the_host() {
    let read = written(
        r#"as = 65000
endpoint = "10.255.0.21"
links = ["no-such-card"]"#,
    )
    .read(node())
    .expect("the configuration alone says nothing of the cards");
    assert_eq!(read.links(), [Link::new("no-such-card")]);
}

#[test]
fn a_refusal_says_its_name_and_its_link() {
    let refused = NotAnEndpoint::from(Why::LinkInUse(Link::new("eno1")));
    assert_eq!(
        refused.to_string(),
        "the configuration does not describe an endpoint in a fabric: link-in-use (eno1)"
    );
}

#[test]
fn of_several_faults_the_first_in_the_specs_order_is_said() {
    assert_eq!(
        why("endpoint = \"224.0.0.5\"\nlinks = [\"no-such-card\", \"eno1\"]"),
        Why::AsMissing
    );
    assert_eq!(
        why("as = 23456\nendpoint = \"224.0.0.5\"\nlinks = []"),
        Why::AsNotANumber
    );
    assert_eq!(
        why("as = 65000\nendpoint = \"10.64.0.9\"\nlinks = [\"eno1\", \"eno1\"]"),
        Why::EndpointInAddresses
    );
}

#[test]
fn links_written_as_one_word_are_no_configuration_at_all() {
    assert!(
        toml::from_str::<Written>("as = 65000\nendpoint = \"10.255.0.21\"\nlinks = \"ens6f0\"")
            .is_err()
    );
}
