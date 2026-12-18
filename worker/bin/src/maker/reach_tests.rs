use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use virtax_cluster::proto::{self, learner};
use virtax_cluster::state::{Credentials, Members, Networks, State};
use virtax_machine::proto as model;

use super::*;

fn common() -> virtax_cluster::configuration::Common {
    let configuration: virtax_cluster::Configuration = toml::from_str(
        r#"
        [common]
        controls = [{ name = "ctl-0", at = "203.0.113.10:7400" }]
        addresses = "10.240.0.0/16"
        kek = "a test kek"
        node_key = "a test node key"

        [own]
        name = "worker-0"
        at = "127.0.0.1"
        "#,
    )
    .expect("a configuration");
    configuration.common
}

fn a_cluster() -> State {
    let mut state = State::default();
    let Ok(_) = state.put::<Credentials>(proto::KeptCredential {
        credential: Some(model::RegistryCredential {
            id: String::from("crd_a"),
            registry: String::from("10.20.63.10:5000"),
            ..Default::default()
        }),
        sealed: Vec::new(),
    });
    let Ok(_) = state.put::<Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(learner::Kind::Worker(proto::Worker {
                name: String::from("worker-1"),
                at: String::from("198.51.100.7:7000"),
            })),
        }),
        ..Default::default()
    });
    let Ok(_) = state.put::<Networks>(virtax_cluster::proto::KeptNetwork {
        id: String::from("net_a"),
        range: Some(String::from("192.0.2.0/24")),
        ..Default::default()
    });
    state
}

#[test]
fn a_disk_someone_asked_for_reaches_the_registries_kept_and_never_the_cluster_s_addresses() {
    assert_eq!(
        public_reach(&a_cluster(), &common()),
        virtax_images::Public::new(
            [String::from("10.20.63.10:5000")],
            [
                String::from("198.51.100.7:7000"),
                String::from("192.0.2.0/24"),
                String::from("203.0.113.10:7400"),
                String::from("10.240.0.0/16"),
            ],
        )
    );
}

fn images(scratch: &std::path::Path) -> Images {
    let pools = virtax_images::open_pools(
        &[(
            String::from("pool-a"),
            virtax_storage::config::PoolSource::File {
                path: scratch.join("pool-a"),
                size: 1 << 30,
            },
        )]
        .into(),
    )
    .expect("the pool opens");
    Images {
        node: NodeName::from("worker-0"),
        pools,
        scratch: scratch.join("scratch"),
        reach: Arc::new(virtax_images::Public::default),
    }
}

struct Refusing;

impl Hooks for Refusing {
    fn grant(&self, _layer: &LayerName) -> Result<Placed, Refused> {
        Err(Refused::PoolFull)
    }

    fn whole(&self, _layer: &LayerName) {}
}

#[test]
fn a_disk_from_a_url_at_the_worker_s_own_address_fails_with_why_and_nothing_is_connected_to() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a port");
    let port = listener.local_addr().expect("an address").port();
    let connected = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&connected);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            counted.fetch_add(1, Ordering::SeqCst);
            let _ = stream.read(&mut [0u8; 1024]);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecret");
        }
    });
    let directory = tempfile::tempdir().expect("a directory");
    let failed = images(directory.path())
        .make(
            &Source::Url {
                url: format!("http://127.0.0.1:{port}/v2/_catalog"),
            },
            &LayerName::from("lyr_a"),
            Arc::new(Refusing),
        )
        .err()
        .expect("the disk fails");
    let why = format!("{failed:#}");
    assert!(why.contains("127.0.0.1 is not a public address"), "{why}");
    assert_eq!(connected.load(Ordering::SeqCst), 0);
}
