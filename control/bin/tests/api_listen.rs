#![allow(clippy::unwrap_used)]

use std::net::{Ipv4Addr, SocketAddr};
use std::process::Command;

use tonic::Code;
use virtax_control_api::PORT;
use virtax_control_api::access;
use virtax_control_api::access::access_client::AccessClient;
use virtax_control_api::proof::Proof;
use virtax_program::testing::{Running, loopback, tcp};

#[test]
fn the_configuration_s_api_port_is_the_control_api_s() {
    assert_eq!(virtax_cluster::configuration::CONTROL_API_PORT, PORT);
}

/// A control node whose API also listens at api_listen, another address of
/// the machine: a call there is refused without a key and answered with one,
/// as at port 7400 of listen; a stop closes both.
#[tokio::test]
async fn the_api_answers_at_api_listen_as_at_listen_and_stops_with_the_node() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let directory = tempfile::tempdir().unwrap();
        let address = loopback();
        let [_, b, c, d] = address.octets();
        let api = Ipv4Addr::new(127, b, c, if d == 254 { 253 } else { d + 1 });
        let api_listen = SocketAddr::new(api.into(), 8400);
        let config = directory.path().join("control.toml");
        std::fs::write(
            &config,
            format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "{address}" }}]
                kek = "kek"
                node_key = "node-key"

                [own]
                name = "ctl-0"
                at = "{address}"
                listen = "{address}"
                api_listen = "{api_listen}"
                keep = "{keep}"
                "#,
                keep = directory.path().join("keep").display()
            ),
        )
        .unwrap();
        let program = env!("CARGO_BIN_EXE_virtax-control");
        let mut running = Running::start(program, &["--config", config.to_str().unwrap()]);
        let at_listen = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
        let at_api_listen = tcp(&mut running, api_listen).await;

        let refused = AccessClient::new(at_api_listen.clone())
            .me(access::MeRequest {})
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied, "the same gate");

        let made = loop {
            let made = Command::new(program)
                .args(["key", "--config", config.to_str().unwrap(), "--name", "run"])
                .output()
                .unwrap();
            if made.status.success() {
                break made;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        };
        let secret = String::from_utf8(made.stdout).unwrap();
        let secret = secret.trim_end();
        for channel in [at_api_listen, at_listen] {
            let me = AccessClient::with_interceptor(channel, Proof::new(secret).unwrap())
                .me(access::MeRequest {})
                .await
                .unwrap()
                .into_inner();
            assert_eq!(me.person.unwrap().id, "operator");
        }

        assert!(running.stop().await.success(), "the node stops whole");
        for at in [api_listen, SocketAddr::new(address.into(), PORT)] {
            assert!(
                tokio::net::TcpStream::connect(at).await.is_err(),
                "{at} is closed with the node"
            );
        }
    })
    .await
    .expect("the test ends in time");
}

#[test]
fn check_config_refuses_an_api_listen_the_node_cannot_bind_beside_its_own() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("ctl-0.toml");
    std::fs::write(
        &file,
        format!(
            "[common]\ncontrols = [{{ name = \"ctl-0\", at = \"10.0.0.1\" }}]\n\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\nlisten = \"10.0.0.1\"\napi_listen = \"0.0.0.0:7400\"\nkeep = \"{}\"\n",
            directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_virtax-control"))
        .args(["--config", file.to_str().unwrap(), "check-config"])
        .env("VIRTAX_LOG", "off")
        .output()
        .expect("control runs");
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains("api_listen 0.0.0.0:7400 cannot be bound beside this control node's API at 10.0.0.1:7400"),
        "{said}"
    );
}
