//! Fetches under the very same policy share the connections it judged; a fetch under another policy dials, and is
//! judged, anew; a redirect to another host dials that host and judges it; a credential stays with its own request.

use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::served_tests::{host_address, known};
use super::tests::Memory;
use super::*;

const PUBLIC_HERE: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 3);
const PUBLIC_THERE: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 4);
const REFUSED: &str = "is not a public address";

/// A request as a stand-in server read it.
#[derive(Clone, Debug)]
struct Asked {
    /// Which connection it came on, counted from 1 as they were accepted.
    connection: usize,
    path: String,
    authorization: Option<String>,
}

/// An answer: its status line's code and words, its headers, its body.
struct Answer {
    status: &'static str,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl Answer {
    fn ok(body: &[u8]) -> Self {
        Self {
            status: "200 OK",
            headers: Vec::new(),
            body: body.to_vec(),
        }
    }
}

/// A server on `at` that keeps each connection open across requests, answers each with `answer`, and counts the
/// connections it was given and keeps every request it read.
struct Kept {
    port: u16,
    connected: Arc<AtomicUsize>,
    asked: Arc<Mutex<Vec<Asked>>>,
}

fn keeping(at: IpAddr, answer: impl Fn(&Asked) -> Answer + Send + Sync + 'static) -> Kept {
    let listener = TcpListener::bind((at, 0)).expect("a port");
    let port = listener.local_addr().expect("an address").port();
    let connected = Arc::new(AtomicUsize::new(0));
    let asked = Arc::new(Mutex::new(Vec::new()));
    let answer = Arc::new(answer);
    let (counted, kept) = (Arc::clone(&connected), Arc::clone(&asked));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let connection = counted.fetch_add(1, Ordering::SeqCst) + 1;
            let (answer, kept) = (Arc::clone(&answer), Arc::clone(&kept));
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().expect("the stream"));
                let mut stream = stream;
                loop {
                    let mut first = String::new();
                    if reader.read_line(&mut first).unwrap_or(0) == 0 {
                        return;
                    }
                    let path = first.split_whitespace().nth(1).unwrap_or("").to_owned();
                    let mut authorization = None;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':')
                            && name.eq_ignore_ascii_case("authorization")
                        {
                            authorization = Some(value.trim().to_owned());
                        }
                    }
                    let request = Asked {
                        connection,
                        path,
                        authorization,
                    };
                    let said = answer(&request);
                    kept.lock().expect("the requests").push(request);
                    let mut head = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\n",
                        said.status,
                        said.body.len()
                    );
                    for (name, value) in &said.headers {
                        head.push_str(&format!("{name}: {value}\r\n"));
                    }
                    head.push_str("\r\n");
                    if stream.write_all(head.as_bytes()).is_err()
                        || stream.write_all(&said.body).is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    Kept {
        port,
        connected,
        asked,
    }
}

/// Set for a test run in a process of its own by [`alone`].
const ALONE: &str = "VIRTAX_IMAGES_REUSE_ALONE";

/// Runs the test `name` of this module in a process of its own, where no
/// other test fetches. The transports are kept for the last policies fetched
/// under, process-wide (reach.go's keptPolicies): tests running beside a
/// counting one, each under a policy of its own, would push its transport out
/// and close the connection it counts.
fn alone(name: &str) {
    let ran = std::process::Command::new(std::env::current_exe().expect("the test knows itself"))
        .args([
            "--exact",
            &format!("reuse_tests::{name}"),
            "--ignored",
            "--quiet",
            "--test-threads",
            "1",
        ])
        .env(ALONE, "1")
        .output()
        .expect("the test runs in a process of its own");
    assert!(
        ran.status.success() && String::from_utf8_lossy(&ran.stdout).contains("1 passed"),
        "{name} in a process of its own: {}\n{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
}

fn policy(cluster: &[&str]) -> Public {
    Public::new(
        Vec::new(),
        cluster.iter().map(|address| (*address).to_owned()),
    )
    .treating_as_public(IpAddr::V4(PUBLIC_HERE))
    .treating_as_public(IpAddr::V4(PUBLIC_THERE))
}

fn refused(failed: &Result<u64, UrlError>) -> bool {
    matches!(failed, Err(UrlError::Unreadable { reason, .. }) if reason.contains(REFUSED))
}

#[test]
fn fetches_under_one_policy_share_a_connection_and_another_policy_is_judged_anew() {
    alone("fetches_under_one_policy_share_a_connection_and_another_policy_is_judged_anew_alone");
}

#[test]
#[ignore = "run by its own test in a process of its own"]
fn fetches_under_one_policy_share_a_connection_and_another_policy_is_judged_anew_alone() {
    if std::env::var_os(ALONE).is_none() {
        return;
    }
    let here = keeping(IpAddr::V4(PUBLIC_HERE), |_| Answer::ok(b"kept"));
    let url = format!("http://{PUBLIC_HERE}:{}/disk", here.port);
    let one = policy(&["192.0.2.0/24"]);
    for _ in 0..3 {
        assert_eq!(
            from_url(&url, &one, &mut Memory(Vec::new())).expect("fetched"),
            4
        );
    }
    assert_eq!(
        here.connected.load(Ordering::SeqCst),
        1,
        "one connection for three fetches under one policy"
    );
    let other = policy(&["198.51.100.0/24"]);
    assert_eq!(
        from_url(&url, &other, &mut Memory(Vec::new())).expect("fetched"),
        4
    );
    assert_eq!(
        here.connected.load(Ordering::SeqCst),
        2,
        "another policy dials anew"
    );
    let denying = policy(&[&PUBLIC_HERE.to_string()]);
    let failed = from_url(&url, &denying, &mut Memory(Vec::new()));
    assert!(
        refused(&failed),
        "a policy that denies the address is refused though a connection to it is kept for another: {failed:?}"
    );
    assert_eq!(here.connected.load(Ordering::SeqCst), 2);
}

#[test]
fn a_redirect_on_a_shared_transport_dials_and_judges_the_host_it_names() {
    alone("a_redirect_on_a_shared_transport_dials_and_judges_the_host_it_names_alone");
}

#[test]
#[ignore = "run by its own test in a process of its own"]
fn a_redirect_on_a_shared_transport_dials_and_judges_the_host_it_names_alone() {
    if std::env::var_os(ALONE).is_none() {
        return;
    }
    let refused_there = keeping(IpAddr::V4(Ipv4Addr::LOCALHOST), |_| Answer::ok(b"secret"));
    let allowed_there = keeping(IpAddr::V4(PUBLIC_THERE), |_| Answer::ok(b"there"));
    let (to_refused, to_allowed) = (
        format!("http://127.0.0.1:{}/secret", refused_there.port),
        format!("http://{PUBLIC_THERE}:{}/there", allowed_there.port),
    );
    let here = keeping(IpAddr::V4(PUBLIC_HERE), move |asked| {
        match asked.path.as_str() {
            "/away" => Answer {
                status: "302 Found",
                headers: vec![("Location", to_refused.clone())],
                body: Vec::new(),
            },
            "/elsewhere" => Answer {
                status: "302 Found",
                headers: vec![("Location", to_allowed.clone())],
                body: Vec::new(),
            },
            _ => Answer::ok(b"here"),
        }
    });
    let at = |path: &str| format!("http://{PUBLIC_HERE}:{}{path}", here.port);
    let shared = policy(&["192.0.2.0/24", "203.0.113.0/24"]);
    assert_eq!(
        from_url(&at("/disk"), &shared, &mut Memory(Vec::new())).expect("fetched"),
        4
    );
    let failed = from_url(&at("/away"), &shared, &mut Memory(Vec::new()));
    assert!(
        refused(&failed),
        "a redirect to loopback is refused: {failed:?}"
    );
    assert_eq!(
        refused_there.connected.load(Ordering::SeqCst),
        0,
        "nothing is connected to where it is refused"
    );
    assert_eq!(
        from_url(&at("/elsewhere"), &shared, &mut Memory(Vec::new())).expect("fetched"),
        5
    );
    assert_eq!(
        allowed_there.connected.load(Ordering::SeqCst),
        1,
        "the host it names is dialed"
    );
    assert_eq!(
        here.connected.load(Ordering::SeqCst),
        1,
        "the first host's connection is kept and used again all along"
    );
}

const MANIFEST: &[u8] = br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","size":2},"layers":[]}"#;

/// A registry that asks for basic credentials at its root, as many do, and serves one manifest to anyone.
fn a_registry() -> Kept {
    keeping(host_address(), |asked| {
        if asked.path == "/v2/" && asked.authorization.is_none() {
            return Answer {
                status: "401 Unauthorized",
                headers: vec![("WWW-Authenticate", "Basic realm=\"test\"".to_owned())],
                body: Vec::new(),
            };
        }
        if asked.path.starts_with("/v2/test/image/manifests/") {
            return Answer {
                status: "200 OK",
                headers: vec![(
                    "Content-Type",
                    "application/vnd.oci.image.manifest.v1+json".to_owned(),
                )],
                body: MANIFEST.to_vec(),
            };
        }
        Answer::ok(b"{}")
    })
}

/// The Authorization header of basic credentials (RFC 7617), written out here rather than taken from a crate.
fn basic(username: &str, password: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = format!("{username}:{password}").into_bytes();
    let mut encoded = String::new();
    for chunk in bytes.chunks(3) {
        let word = chunk.iter().enumerate().fold(0u32, |word, (at, byte)| {
            word | u32::from(*byte) << (16 - 8 * at)
        });
        for at in 0..4 {
            if at <= chunk.len() {
                encoded.push(char::from(
                    ALPHABET[((word >> (18 - 6 * at)) & 63) as usize],
                ));
            } else {
                encoded.push('=');
            }
        }
    }
    format!("Basic {encoded}")
}

/// How many connections the requests in `asked` came on.
fn connections(asked: &[Asked]) -> usize {
    let mut seen: Vec<usize> = asked.iter().map(|asked| asked.connection).collect();
    seen.sort_unstable();
    seen.dedup();
    seen.len()
}

#[test]
fn image_fetches_under_one_policy_share_a_connection_and_each_carries_its_own_credential_or_none() {
    alone(
        "image_fetches_under_one_policy_share_a_connection_and_each_carries_its_own_credential_or_none_alone",
    );
}

#[test]
#[ignore = "run by its own test in a process of its own"]
fn image_fetches_under_one_policy_share_a_connection_and_each_carries_its_own_credential_or_none_alone()
 {
    if std::env::var_os(ALONE).is_none() {
        return;
    }
    let registry = a_registry();
    let image = ImageName::new(format!(
        "{}/test/image:latest",
        std::net::SocketAddr::new(host_address(), registry.port)
    ));
    let reach = known(&image);
    let asked_since = |from: usize| registry.asked.lock().expect("the requests")[from..].to_vec();
    let first = resolve(&image, None, &reach).expect("resolved");
    let after_first = registry.asked.lock().expect("the requests").len();
    assert_eq!(resolve(&image, None, &reach).expect("resolved"), first);
    // The registry stand-in is plain HTTP at a private address, which go-containerregistry also tries over TLS at
    // each ping: those tries are connections that carry no request. What counts is where the requests came.
    assert_eq!(
        connections(&asked_since(0)),
        1,
        "two image fetches under one policy send every request on one connection: {:?}",
        asked_since(0)
    );
    let before = registry.asked.lock().expect("the requests").len();
    let alice = Credentials {
        username: "alice".into(),
        password: "a-secret".into(),
    };
    resolve(&image, Some(&alice), &reach).expect("resolved");
    let with_alice = asked_since(before);
    assert!(
        with_alice
            .iter()
            .filter(|asked| asked.path.starts_with("/v2/test/"))
            .all(
                |asked| asked.authorization.as_deref() == Some(basic("alice", "a-secret").as_str())
            ),
        "{with_alice:?}"
    );
    assert!(
        with_alice.iter().any(|asked| asked.authorization.is_some()),
        "{with_alice:?}"
    );
    let before = registry.asked.lock().expect("the requests").len();
    resolve(&image, None, &reach).expect("resolved");
    let without = asked_since(before);
    assert!(
        !without.is_empty() && without.iter().all(|asked| asked.authorization.is_none()),
        "{without:?}"
    );
    let before = registry.asked.lock().expect("the requests").len();
    let bob = Credentials {
        username: "bob".into(),
        password: "b-secret".into(),
    };
    resolve(&image, Some(&bob), &reach).expect("resolved");
    let with_bob = asked_since(before);
    assert!(
        with_bob.iter().all(|asked| asked.authorization.is_none()
            || asked.authorization.as_deref() == Some(basic("bob", "b-secret").as_str())),
        "{with_bob:?}"
    );
    assert!(
        with_bob.iter().any(|asked| asked.authorization.is_some()),
        "{with_bob:?}"
    );
    assert!(
        asked_since(0)[..after_first]
            .iter()
            .all(|asked| asked.authorization.is_none())
    );
    assert_eq!(
        connections(&asked_since(0)),
        1,
        "credentials are per request, the connection shared: {:?}",
        asked_since(0)
    );
}
