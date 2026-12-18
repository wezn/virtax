use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tonic::transport::{Channel, Endpoint};
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::{PORT, network};
use virtax_program::testing::loopback;

mod common;

const COPIES: [&str; 2] = [
    "a copy of the state is brought up to date",
    "a copy of the state is made from what readers have",
];
const ANSWERED: &str = "a change is agreed and answered";

/// Stops the control node however the test ends.
struct Stopped(Child);

impl Drop for Stopped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn reached(at: SocketAddr) -> Channel {
    for _ in 0..400 {
        if let Ok(channel) = Endpoint::from_shared(format!("http://{at}"))
            .expect("an address")
            .connect()
            .await
        {
            return channel;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the control node never listened at {at}");
}

/// The node's log as it wrote it, line by line, without its colours.
fn lines(log: &std::path::Path) -> Vec<String> {
    let text = std::fs::read_to_string(log).expect("the log reads");
    text.lines()
        .map(|line| {
            line.split('\u{1b}')
                .enumerate()
                .map(|(at, part)| match at {
                    0 => part,
                    _ => part.split_once('m').map_or("", |(_, rest)| rest),
                })
                .collect()
        })
        .collect()
}

/// The place in the log a line says it is about.
fn at(line: &str) -> Option<u64> {
    let (_, rest) = line.split_once(" at=")?;
    rest.split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// A change made alone gets its answer before the node brings a copy of
/// the state up to date after it: the second apply of a batch is not on the
/// path of that batch's own answer. The order is read from the node's own
/// log: the proposer says it has the answer before the machine says the copy
/// is brought up, or made whole when no spare is free, and the state is large
/// enough that either takes longer than the woken caller takes to run.
///
/// The node runs on one worker thread, where that order is what the machine
/// guarantees: it sends the answers, yields, and only then makes the copy,
/// so a caller the answer woke on the machine's own thread runs first. On
/// several workers a caller on another thread is answered as early, but its
/// line can be written after the copy's under load, which says nothing of
/// the copy being on its path.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_alone_is_answered_before_a_copy_is_brought_up_after_it() {
    tokio::time::timeout(Duration::from_secs(600), async {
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
        let log = directory.path().join("control.log");
        let written = std::fs::File::create(&log).expect("the log opens");
        let _running = Stopped(
            Command::new(env!("CARGO_BIN_EXE_virtax-control"))
                .args(["--config", config.to_str().expect("a path")])
                .env(
                    "VIRTAX_LOG",
                    "info,virtax_cluster::raft::machine=debug,virtax_cluster::proposer=debug",
                )
                .env("TOKIO_WORKER_THREADS", "1")
                .stdout(written.try_clone().expect("the log is shared"))
                .stderr(written)
                .stdin(Stdio::null())
                .spawn()
                .expect("the control node starts"),
        );
        let api = reached(SocketAddr::new(address.into(), PORT)).await;
        let proof = common::operator(&config).await;
        let networks = NetworkClient::with_interceptor(api, proof);
        let mut making = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let mut networks = networks.clone();
            making.spawn(async move {
                for _ in 0..150 {
                    networks
                        .create(network::CreateRequest {
                            extern_: None,
                            described: None,
                            range: None,
                        })
                        .await
                        .expect("a network");
                }
            });
        }
        making.join_all().await;
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let earlier = lines(&log)
                .iter()
                .filter(|text| text.contains(ANSWERED))
                .count();
            let mut networks = networks.clone();
            networks
                .create(network::CreateRequest {
                    extern_: None,
                    described: None,
                    range: None,
                })
                .await
                .expect("a network");
            tokio::time::sleep(Duration::from_secs(1)).await;
            let written = lines(&log);
            let (answered, position) = written
                .iter()
                .enumerate()
                .filter(|(_, text)| text.contains(ANSWERED))
                .nth(earlier)
                .and_then(|(line, text)| at(text).map(|position| (line, position)))
                .expect("the node logs the change's answer");
            let copied = written
                .iter()
                .position(|text| {
                    COPIES.iter().any(|copy| text.contains(copy)) && at(text) == Some(position)
                })
                .expect("a copy is brought up or made after the change");
            assert!(
                answered < copied,
                "the change at {position} is answered before the copy after it is brought up or made:\n{}\n{}",
                written[answered],
                written[copied]
            );
        }
    })
    .await
    .expect("the test ends in time");
}
