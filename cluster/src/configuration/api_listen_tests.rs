use super::*;

fn control(api_listen: &str) -> Configuration {
    toml::from_str(&format!(
        r#"
        [common]
        controls = [{{ name = "ctl-0", at = "10.255.255.251" }}]
        kek = "kek"
        node_key = "node"

        [own]
        name = "ctl-0"
        at = "10.255.255.251"
        listen = "10.255.255.251"
        api_listen = "{api_listen}"
        "#
    ))
    .expect("a control node's configuration")
}

#[test]
fn an_api_listen_of_its_own_address_or_port_is_taken() {
    for at in [
        "192.0.2.10:7400",
        "0.0.0.0:8400",
        "10.255.255.251:8400",
        "10.255.255.251:7400",
    ] {
        assert_eq!(control(at).api_listen_clash(), Ok(()), "{at}");
    }
}

#[test]
fn an_api_listen_the_control_node_cannot_bind_beside_its_own_listeners_is_refused_in_words() {
    let refused = |at: &str| {
        control(at)
            .api_listen_clash()
            .expect_err("refused")
            .to_string()
    };
    assert_eq!(
        refused("0.0.0.0:7400"),
        "api_listen 0.0.0.0:7400 cannot be bound beside this control node's API at 10.255.255.251:7400: both take port 7400, and an address of every interface takes it on all of them; give api_listen another address or port, or leave it out"
    );
    assert_eq!(
        refused("10.255.255.251:7401"),
        "api_listen 10.255.255.251:7401 cannot be bound beside this control node's port for the nodes at 10.255.255.251:7401: both take port 7401; give api_listen another address or port, or leave it out"
    );
    assert!(refused("[::]:7402").contains("port for the replicas at 10.255.255.251:7402"));
}

#[test]
fn a_control_node_that_listens_everywhere_refuses_any_api_listen_on_its_ports() {
    let mut everywhere = control("192.0.2.10:7400");
    everywhere.own.listen = std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
    assert!(everywhere.api_listen_clash().is_err());
    everywhere.own.api_listen = Some("0.0.0.0:7400".parse().expect("an address"));
    assert_eq!(
        everywhere.api_listen_clash(),
        Ok(()),
        "the API's own: served once"
    );
}
