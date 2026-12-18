mod common;
#[path = "../../license/tests/sign/mod.rs"]
mod sign;

use std::collections::HashMap;
use std::io::Read;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tonic::Code;
use tonic::transport::{Channel, Endpoint};
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::license::license_client::LicenseClient;
use virtax_control_api::network::network_client::NetworkClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::usage_reports::usage_reports_client::UsageReportsClient;
use virtax_control_api::{PORT, cluster, license, network, usage_reports};
use virtax_program::testing::loopback;

const PATIENCE: Duration = Duration::from_secs(30);
const DEVELOPMENT_LICENSE: &str = include_str!("../../license/tests/vectors/opt-out.txt");
const UNSENT: &str = "a usage report could not be sent";

fn configure(directory: &Path, addresses: &[Ipv4Addr], at: usize, report_to: &str) -> PathBuf {
    let controls: Vec<String> = addresses
        .iter()
        .enumerate()
        .map(|(index, address)| format!("{{ name = \"ctl-{index}\", at = \"{address}\" }}"))
        .collect();
    let config = directory.join(format!("control-{at}.toml"));
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{controls}]
            kek = "kek"
            node_key = "node-key"

            [own]
            name = "ctl-{at}"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            report_to = "{report_to}"
            report_every = 1
            "#,
            controls = controls.join(", "),
            address = addresses[at],
            keep = directory.join(format!("keep-{at}")).display(),
        ),
    )
    .expect("the configuration is written");
    config
}

/// A control node running, its standard error kept in a file.
struct Node {
    child: Child,
    log: PathBuf,
}

impl Node {
    fn start(config: &Path) -> Self {
        let log = config.with_extension("log");
        let file = std::fs::File::create(&log).expect("a log file");
        let child = Command::new(env!("CARGO_BIN_EXE_virtax-control"))
            .args(["--config", config.to_str().expect("the path is UTF-8")])
            .env("VIRTAX_LOG", "warn")
            .stdout(Stdio::null())
            .stderr(file)
            .spawn()
            .expect("the control node starts");
        Self { child, log }
    }

    fn unsent(&self) -> usize {
        let mut said = String::new();
        let _ = std::fs::File::open(&self.log).map(|mut file| file.read_to_string(&mut said));
        said.lines().filter(|line| line.contains(UNSENT)).count()
    }

    fn said(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn runs(&mut self) -> bool {
        self.child.try_wait().ok().flatten().is_none()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn addresses(count: u8, test: u8) -> Vec<Ipv4Addr> {
    let [_, b, c, _] = loopback().octets();
    (0..count)
        .map(|index| Ipv4Addr::new(127, b, c.wrapping_add(test), 10 + index))
        .collect()
}

async fn connected(address: Ipv4Addr) -> Channel {
    let endpoint =
        Endpoint::from_shared(format!("http://{}", SocketAddr::new(address.into(), PORT)))
            .expect("an address");
    let started = Instant::now();
    loop {
        if let Ok(channel) = endpoint.connect().await {
            return channel;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "the control node never listened"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn until<T, F: Future<Output = Option<T>>>(what: &str, mut look: impl FnMut() -> F) -> T {
    tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some(found) = look().await {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} in time"))
}

async fn leader(api: &Channel, proof: &Proof, not: Option<&str>) -> String {
    let cluster = ClusterClient::with_interceptor(api.clone(), proof.clone());
    until("a leader is elected", || {
        let mut cluster = cluster.clone();
        async move {
            let leader = cluster
                .nodes(cluster::NodesRequest {})
                .await
                .ok()?
                .into_inner()
                .leader?;
            (Some(leader.as_str()) != not).then_some(leader)
        }
    })
    .await
}

async fn identified(api: &Channel, proof: &Proof) -> String {
    let licenses = LicenseClient::with_interceptor(api.clone(), proof.clone());
    until("the cluster is given its id", || {
        let mut licenses = licenses.clone();
        async move {
            licenses
                .get(license::GetRequest {})
                .await
                .ok()?
                .into_inner()
                .cluster
        }
    })
    .await
}

async fn a_network_is_made(api: &Channel, proof: &Proof) {
    let networks = NetworkClient::with_interceptor(api.clone(), proof.clone());
    until("the cluster makes a network", || {
        let mut networks = networks.clone();
        async move {
            networks
                .create(network::CreateRequest {
                    extern_: None,
                    described: None,
                    range: None,
                })
                .await
                .ok()
        }
    })
    .await;
}

fn detail(status: &tonic::Status) -> (String, Vec<u8>) {
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<Any>,
    }
    let said = RpcStatus::decode(status.details()).expect("the standard status");
    let any = said.details.into_iter().next().expect("one detail");
    (any.type_url, any.value)
}

/// A receiver that takes every report, answers 204 and keeps each body, as
/// it arrives: gzipped JSON.
async fn taking() -> (String, Arc<Mutex<Vec<Vec<u8>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let at = listener.local_addr().expect("an address");
    let taken: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    let keeping = Arc::clone(&taken);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let keeping = Arc::clone(&keeping);
            tokio::spawn(async move {
                let mut read = Vec::new();
                let mut buffer = [0; 8192];
                let body = loop {
                    let Ok(length) = stream.read(&mut buffer).await else {
                        return;
                    };
                    if length == 0 {
                        return;
                    }
                    read.extend_from_slice(&buffer[..length]);
                    let Some(split) = read.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&read[..split]).to_ascii_lowercase();
                    let length: usize = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length: "))
                        .and_then(|length| length.trim().parse().ok())
                        .unwrap_or(0);
                    if read.len() >= split + 4 + length {
                        break read[split + 4..split + 4 + length].to_vec();
                    }
                };
                if let Ok(mut kept) = keeping.lock() {
                    kept.push(body);
                }
                let _ = stream
                    .write_all(b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n")
                    .await;
            });
        }
    });
    (format!("http://{at}/"), taken)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_takes_a_license_and_sends_its_report_with_its_id() {
    let directory = tempfile::tempdir().expect("a directory");
    let address = addresses(1, 0);
    let (report_to, taken) = taking().await;
    let config = configure(directory.path(), &address, 0, &report_to);
    let _node = Node::start(&config);
    let api = connected(address[0]).await;
    let proof = common::operator(&config).await;
    leader(&api, &proof, None).await;
    let id = identified(&api, &proof).await;
    assert_eq!(id.len(), 32, "{id}");
    let mut licenses = LicenseClient::with_interceptor(api.clone(), proof.clone());

    let refused = licenses
        .install(license::InstallRequest {
            text: String::from("virtax-lic1_AAAA"),
        })
        .await
        .expect_err("not a license");
    assert_eq!(refused.code(), Code::InvalidArgument);
    let (name, value) = detail(&refused);
    assert_eq!(name, "type.googleapis.com/virtax.control.license.NotTaken");
    assert_eq!(
        license::NotTaken::decode(value.as_slice())
            .expect("NotTaken")
            .why(),
        license::Rejection::NotALicense
    );
    assert!(!format!("{refused:?}").contains("virtax-lic1_AAAA"));
    let evaluation = |cluster: Option<&str>| {
        let mut payload = sign::payload();
        payload.terms = 3;
        payload.cluster = cluster.map(str::to_owned);
        sign::text(&payload)
    };
    for (text, expected) in [
        (evaluation(None), license::Rejection::UnboundEvaluation),
        (
            evaluation(Some("0123456789abcdef0123456789abcdef")),
            license::Rejection::OtherCluster,
        ),
    ] {
        let refused = licenses
            .install(license::InstallRequest { text })
            .await
            .expect_err("an evaluation is taken only in its own cluster");
        assert_eq!(refused.code(), Code::InvalidArgument);
        let (_, value) = detail(&refused);
        assert_eq!(
            license::NotTaken::decode(value.as_slice())
                .expect("NotTaken")
                .why(),
            expected
        );
    }
    let bound = licenses
        .install(license::InstallRequest {
            text: evaluation(Some(&id)),
        })
        .await
        .expect("an evaluation bound to this cluster is taken")
        .into_inner();
    let Some(license::license_seen::State::Valid(held)) = bound.state else {
        panic!("valid: {bound:?}");
    };
    let named = held.license.expect("named");
    assert_eq!(named.terms(), license::Terms::Evaluation);
    assert_eq!(named.cluster.as_deref(), Some(id.as_str()));
    licenses
        .remove(license::RemoveRequest {})
        .await
        .expect("the evaluation is removed");
    let empty = licenses
        .install(license::InstallRequest {
            text: String::new(),
        })
        .await
        .expect_err("no text");
    assert_eq!(empty.message(), "the request leaves out text");
    let none = licenses
        .remove(license::RemoveRequest {})
        .await
        .expect_err("no license to remove");
    assert_eq!(none.code(), Code::NotFound);

    let seen = licenses
        .install(license::InstallRequest {
            text: String::from(DEVELOPMENT_LICENSE),
        })
        .await
        .expect("a debug build takes the development key's license")
        .into_inner();
    assert_eq!(seen.cluster.as_deref(), Some(id.as_str()));
    let Some(license::license_seen::State::Valid(held)) = seen.state else {
        panic!("valid: {seen:?}");
    };
    assert_eq!(held.license.expect("named").licensee, "Example-Ltd");
    let got = licenses
        .get(license::GetRequest {})
        .await
        .expect("the license is seen")
        .into_inner();
    assert!(matches!(
        got.state,
        Some(license::license_seen::State::Valid(_))
    ));

    let mut reports = UsageReportsClient::with_interceptor(api.clone(), proof.clone());
    let reporting = reports
        .get(usage_reports::GetRequest {})
        .await
        .expect("how the reports are sent")
        .into_inner();
    assert!(reporting.sent);
    assert_eq!(reporting.because(), usage_reports::Because::NotTurnedOff);
    let next = reporting.next.expect("the report as it would be sent");
    assert_eq!(next.cluster, id);
    assert_eq!(next.controls, 1);

    let body = until("a report arrives", || {
        let taken = Arc::clone(&taken);
        async move { taken.lock().ok()?.first().cloned() }
    })
    .await;
    let mut json = String::new();
    std::io::Read::read_to_string(
        &mut flate2::read::GzDecoder::new(body.as_slice()),
        &mut json,
    )
    .expect("gzipped");
    let report: serde_json::Value = serde_json::from_str(&json).expect("JSON");
    assert_eq!(report["cluster"], id.as_str());
    assert_eq!(report["format"], 1);
    assert!(
        !json.contains("ctl-0") && !json.contains(&address[0].to_string()),
        "{json}"
    );
    until("the leader says when it last sent", || {
        let mut reports = reports.clone();
        async move {
            reports
                .get(usage_reports::GetRequest {})
                .await
                .ok()?
                .into_inner()
                .last
        }
    })
    .await;

    let removed = licenses
        .remove(license::RemoveRequest {})
        .await
        .expect("the license is removed")
        .into_inner();
    assert!(matches!(
        removed.state,
        Some(license::license_seen::State::None(_))
    ));
}

enum Receiver {
    Missing,
    Refusing,
    Failing,
    Silent,
}

async fn receiving(receiver: &Receiver) -> (String, Option<tokio::task::JoinHandle<()>>) {
    let listener = || async { TcpListener::bind("127.0.0.1:0").await.expect("a port") };
    match receiver {
        Receiver::Missing => (String::from("http://receiver.invalid/"), None),
        Receiver::Refusing => {
            let listener = listener().await;
            let at = listener.local_addr().expect("an address");
            drop(listener);
            (format!("http://{at}/"), None)
        }
        Receiver::Failing => {
            let listener = listener().await;
            let at = listener.local_addr().expect("an address");
            let serving = tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await;
                }
            });
            (format!("http://{at}/"), Some(serving))
        }
        Receiver::Silent => {
            let listener = listener().await;
            let at = listener.local_addr().expect("an address");
            let serving = tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((stream, _)) = listener.accept().await {
                    held.push(stream);
                }
            });
            (format!("http://{at}/"), Some(serving))
        }
    }
}

async fn said_once(node: &Node, within: Duration) {
    let started = Instant::now();
    while node.unsent() == 0 {
        assert!(
            started.elapsed() < within,
            "the leader never said a report was lost: {}",
            node.said()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn as_always(receiver: Receiver, test: u8) {
    let within = match receiver {
        Receiver::Silent => Duration::from_secs(25),
        _ => Duration::from_secs(15),
    };
    let directory = tempfile::tempdir().expect("a directory");
    let addresses = addresses(3, test);
    let (report_to, serving) = receiving(&receiver).await;
    let configs: Vec<PathBuf> = (0..addresses.len())
        .map(|at| configure(directory.path(), &addresses, at, &report_to))
        .collect();
    let mut nodes: HashMap<String, Node> = configs
        .iter()
        .enumerate()
        .map(|(at, config)| (format!("ctl-{at}"), Node::start(config)))
        .collect();
    let mut apis = HashMap::new();
    for (at, address) in addresses.iter().enumerate() {
        apis.insert(format!("ctl-{at}"), connected(*address).await);
    }
    let proof = common::operator(&configs[0]).await;
    let first = leader(&apis["ctl-0"], &proof, None).await;
    identified(&apis[&first], &proof).await;
    a_network_is_made(&apis[&first], &proof).await;
    said_once(&nodes[&first], within).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(nodes[&first].unsent(), 1, "{}", nodes[&first].said());

    let mut gone = nodes.remove(&first).expect("the leader runs");
    gone.stop();
    let other = apis
        .keys()
        .find(|name| **name != first)
        .cloned()
        .expect("another control node");
    let second = leader(&apis[&other], &proof, Some(&first)).await;
    a_network_is_made(&apis[&second], &proof).await;
    said_once(&nodes[&second], within).await;
    let follower = apis
        .keys()
        .find(|name| **name != first && **name != second)
        .cloned()
        .expect("a follower");
    let reporting = UsageReportsClient::with_interceptor(apis[&follower].clone(), proof.clone())
        .get(usage_reports::GetRequest {})
        .await
        .expect("a follower asks the leader")
        .into_inner();
    assert_eq!(reporting.because(), usage_reports::Because::NotTurnedOff);
    assert!(reporting.sent);
    assert_eq!(reporting.last, None);
    assert_eq!(nodes[&second].unsent(), 1, "{}", nodes[&second].said());
    assert_eq!(nodes[&follower].unsent(), 0, "{}", nodes[&follower].said());
    assert_eq!(gone.unsent(), 1);
    for node in nodes.values_mut() {
        assert!(node.runs(), "{}", node.said());
    }
    if let Some(serving) = serving {
        serving.abort();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_with_no_receiver_to_find_works_as_always() {
    as_always(Receiver::Missing, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_whose_receiver_refuses_works_as_always() {
    as_always(Receiver::Refusing, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_whose_receiver_answers_errors_works_as_always() {
    as_always(Receiver::Failing, 3).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_whose_receiver_never_answers_works_as_always() {
    as_always(Receiver::Silent, 4).await;
}
