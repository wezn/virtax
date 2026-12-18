//! What control refuses at its door, before anything is looked up or
//! proposed: a net's given address that no net may have, and a block of
//! addresses that is not one.

mod common;

use std::net::SocketAddr;

use tonic::Code;
use tonic::transport::Channel;
use virtax_cluster::proto as cl;
use virtax_control_api::proof::Proof;
use virtax_control_api::{PORT, gateway, host, machine, network, port};
use virtax_machine::proto as model;
use virtax_program::testing::{Running, loopback, tcp};

const ADDRESSES: &str = "10.64.0.0/10";
const RANGE: &str = "10.100.0.0/24";

struct Bench {
    api: Channel,
    proof: Proof,
    _running: Running,
    _directory: tempfile::TempDir,
}

async fn bench() -> Bench {
    let directory = tempfile::tempdir().expect("a directory");
    let address = loopback();
    let config = directory.path().join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"
            addresses = "{ADDRESSES}"
            ranges = [{{ name = "ports", use = "ports", blocks = ["10.99.0.0/30"] }}]

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .expect("the configuration is written");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().expect("the path is UTF-8")],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let proof = common::operator(&config).await;
    Bench {
        api,
        proof,
        _running: running,
        _directory: directory,
    }
}

fn s(text: &str) -> String {
    text.to_owned()
}

fn net(network: &str, address: &str) -> model::Device {
    model::Device {
        kind: Some(model::device::Kind::Net(model::NetDevice {
            scope: None,
            name: s("eth0"),
            network: s(network),
            address: Some(s(address)),
            egress: None,
            names: Vec::new(),
        })),
    }
}

fn create(device: model::Device) -> machine::CreateRequest {
    machine::CreateRequest {
        start: Some(model::Start {
            from: Some(model::start::From::Oci(Box::new(model::FromOci {
                disk: s("dsk_x"),
                size: Some(model::Size {
                    cpus: 1,
                    memory: 1 << 30,
                    most: None,
                }),
                inside: None,
            }))),
        }),
        described: None,
        devices: vec![device],
        on: None,
    }
}

#[track_caller]
fn not_of_the_network(refused: tonic::Status, address: &str, range: &str) {
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert_eq!(
        refused.message(),
        "the address is not one of the network's range",
        "{refused:?}"
    );
    let detail: model::NotOfTheNetwork =
        virtax_program::failure_detail(&refused, "virtax.machine.NotOfTheNetwork")
            .expect("the refusal names the address and the range");
    assert_eq!(
        (detail.address.as_str(), detail.range.as_str()),
        (address, range)
    );
}

#[tokio::test]
async fn a_given_address_no_net_may_have_is_refused_on_create_and_plug() {
    use machine::machine_client::MachineClient;
    use network::network_client::NetworkClient;
    let bench = bench().await;
    let mut n = NetworkClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut m = MachineClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let ranged = n
        .create(network::CreateRequest {
            extern_: None,
            described: None,
            range: Some(s(RANGE)),
        })
        .await
        .expect("a network with a range")
        .into_inner()
        .id;
    let plain = n
        .create(network::CreateRequest {
            extern_: None,
            described: None,
            range: None,
        })
        .await
        .expect("a network without one")
        .into_inner()
        .id;
    for (network, range, refused, fits) in [
        (
            &ranged,
            RANGE,
            ["10.100.0.0", "10.100.0.1", "10.100.0.255", "10.101.0.7"],
            "10.100.0.7",
        ),
        (
            &plain,
            ADDRESSES,
            ["10.64.0.0", "10.64.0.1", "10.127.255.255", "192.0.2.1"],
            "10.64.0.7",
        ),
    ] {
        for address in refused {
            not_of_the_network(
                m.create(create(net(network, address)))
                    .await
                    .expect_err(address),
                address,
                range,
            );
            not_of_the_network(
                m.plug(machine::PlugRequest {
                    machine: s("mch_x"),
                    device: Some(net(network, address)),
                })
                .await
                .expect_err(address),
                address,
                range,
            );
        }
        let past_the_door = m
            .plug(machine::PlugRequest {
                machine: s("mch_x"),
                device: Some(net(network, fits)),
            })
            .await
            .expect_err("no such machine");
        assert_eq!(past_the_door.code(), Code::NotFound, "{past_the_door:?}");
    }
}

fn from(blocks: &[&str]) -> Option<model::AddressBlocks> {
    Some(model::AddressBlocks {
        blocks: blocks.iter().map(|block| s(block)).collect(),
    })
}

#[track_caller]
fn not_a_block(operation: &str, refused: tonic::Status) {
    assert_eq!(
        refused.code(),
        Code::InvalidArgument,
        "{operation}: {refused:?}"
    );
    assert_eq!(
        refused.message(),
        "this is not a block of addresses",
        "{operation}: {refused:?}"
    );
    let detail: cl::NotABlock =
        virtax_program::failure_detail(&refused, "virtax.cluster.NotABlock")
            .expect("the refusal names the block");
    assert_eq!(detail.block, "203.0.113.0/33", "{operation}");
}

#[tokio::test]
async fn a_block_that_is_not_one_is_refused_by_every_operation_that_takes_blocks() {
    use gateway::gateway_client::GatewayClient;
    use host::host_client::HostClient;
    use port::port_client::PortClient;
    let bench = bench().await;
    let mut p = PortClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut g = GatewayClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let mut h = HostClient::with_interceptor(bench.api.clone(), bench.proof.clone());
    let wrong = from(&[
        "198.51.100.7",
        "203.0.113.0/28",
        "203.0.113.0/33",
        "nonsense",
    ]);
    not_a_block(
        "port.allocate",
        p.allocate(port::AllocateRequest {
            range: s("no-such-range"),
            from: wrong.clone(),
            ..Default::default()
        })
        .await
        .expect_err("port.allocate"),
    );
    not_a_block(
        "port.allow",
        p.allow(port::AllowRequest {
            port: s("prt_x"),
            from: wrong.clone(),
        })
        .await
        .expect_err("port.allow"),
    );
    not_a_block(
        "gateway.create",
        g.create(gateway::CreateRequest {
            range: s("no-such-range"),
            from: wrong.clone(),
            ..Default::default()
        })
        .await
        .expect_err("gateway.create"),
    );
    not_a_block(
        "gateway.allow",
        g.allow(gateway::AllowRequest {
            gateway: s("gtw_x"),
            from: wrong.clone(),
        })
        .await
        .expect_err("gateway.allow"),
    );
    not_a_block(
        "host.create",
        h.create(host::CreateRequest {
            hostname: s("www.example.com"),
            to: Some(cl::HostTarget {
                machine: s("mch_x"),
                port: 80,
            }),
            from: wrong.clone(),
            ..Default::default()
        })
        .await
        .expect_err("host.create"),
    );
    not_a_block(
        "host.allow",
        h.allow(host::AllowRequest {
            host: s("hst_x"),
            from: wrong.clone(),
        })
        .await
        .expect_err("host.allow"),
    );
    let fine = p
        .allow(port::AllowRequest {
            port: s("prt_x"),
            from: from(&["198.51.100.7", "203.0.113.5/28"]),
        })
        .await
        .expect_err("no such port");
    assert_eq!(fine.code(), Code::NotFound, "{fine:?}");
}
