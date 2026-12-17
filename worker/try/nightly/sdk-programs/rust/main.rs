//! The nightly's sdk stage, Rust: every operation of the Rust SDK at the commit under test, called against the
//! cluster `VIRTAX_API` names, each answer checked.
//!
//! ```text
//! virtax-nightly-sdk OUT.json
//! ```
//!
//! It reads `VIRTAX_API` and `VIRTAX_API_KEY` as the SDK does, and from the stage `NIGHTLY_LABEL` (key=value, on
//! everything it makes), `NIGHTLY_RUN`, `NIGHTLY_ZONE`, `NIGHTLY_ISSUER`, `NIGHTLY_RANGE`,
//! `NIGHTLY_IMAGE`, `NIGHTLY_URL`, `NIGHTLY_CERT` and `NIGHTLY_KEY` (as the TypeScript program reads them).
//!
//! It writes OUT.json: the operations it called (`called`) and its checks. Every call goes through [`call!`] or
//! [`assoc!`], which note the receiver's type as the compiler names it and the method actually called; the stage
//! compares them with what the SDK's source offers (`rust_surface.py`). Nothing secret is written or printed.

use std::collections::BTreeSet;
use std::future::{Future, IntoFuture};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use serde_json::json;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use virtax::{
    Api, ApiKey, Arrival, Block, Bytes, CertificateChoice, CertificateState, Client, Conflict,
    DiskState, Egress, Environment, Error, Exec, Forbidden, Invalid, Learner, Missing, Most,
    MoveStep, Net, Phase, PointState, PortProtocol, Proof, RecordKind, RemoveDisks, SecretFile,
    SecretRef, Size, Terminal, TunnelTo, Typed, Unavailable, UsesService, With, Written,
};

const SSH_KEY: &str =
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJ2dCbz9eKxW7G1Eo6UVt0wQ0nUu8Hk3cYQGv1Xz2r6P nightly-sdk";

static CALLED: LazyLock<Mutex<BTreeSet<String>>> = LazyLock::new(Mutex::default);
static CHECKS: LazyLock<Mutex<Vec<serde_json::Value>>> = LazyLock::new(Mutex::default);

/// The type a receiver is, as `Type`: its path, its references and its generic arguments taken away.
fn type_of<T: ?Sized>(_: &T) -> &'static str {
    let full = std::any::type_name::<T>().trim_start_matches('&');
    let bare = full.split('<').next().unwrap_or(full);
    bare.rsplit("::").next().unwrap_or(bare)
}

/// RECEIVER, its type and METHOD noted: what `call!` calls the method on.
fn noted<'a, T: ?Sized>(receiver: &'a T, method: &str) -> &'a T {
    note(type_of(receiver), method);
    receiver
}

fn noted_mut<'a, T: ?Sized>(receiver: &'a mut T, method: &str) -> &'a mut T {
    note(type_of(receiver), method);
    receiver
}

fn noted_owned<T>(receiver: T, method: &str) -> T {
    note(type_of(&receiver), method);
    receiver
}

fn note(kind: &str, method: &str) {
    CALLED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(format!("{kind}::{method}"));
}

/// `call!(receiver => method(arguments))`: the method called on the receiver, noted as `Type::method`; `move`
/// for a method that takes the receiver, `mut` for one that changes it.
macro_rules! call {
    (move $receiver:expr => $method:ident ( $($argument:expr),* $(,)? )) => {
        noted_owned($receiver, stringify!($method)).$method($($argument),*)
    };
    (mut $receiver:expr => $method:ident ( $($argument:expr),* $(,)? )) => {
        noted_mut(&mut $receiver, stringify!($method)).$method($($argument),*)
    };
    ($receiver:expr => $method:ident ( $($argument:expr),* $(,)? )) => {
        noted(&$receiver, stringify!($method)).$method($($argument),*)
    };
}

/// `assoc!(Type::function(arguments))`: an associated function, noted as `Type::function`.
macro_rules! assoc {
    ($kind:ident :: $method:ident ( $($argument:expr),* $(,)? )) => {{
        note(stringify!($kind), stringify!($method));
        $kind::$method($($argument),*)
    }};
}

/// A builder that describes what it makes, named for this run and labelled with its label.
macro_rules! named {
    ($builder:expr, $what:expr) => {
        $builder
            .name(format!("nightly-sdk-rs-{}", $what))
            .label(label().0, label().1)
            .label("virtax.test.sdk", "rust")
            .tag("nightly")
    };
}

fn variable(name: &str, otherwise: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| otherwise.to_owned())
}

fn label() -> (String, String) {
    let whole = variable("NIGHTLY_LABEL", "virtax.test=nightly-local");
    let (key, value) = whole
        .split_once('=')
        .unwrap_or(("virtax.test", "nightly-local"));
    (key.to_owned(), value.to_owned())
}

fn say(line: &str) {
    let at = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0.0, |since| since.as_secs_f64());
    eprintln!("{at:.3} rs {line}");
}

fn check(name: &str, ok: bool, detail: &str, started: Instant) {
    let detail: String = detail.chars().take(400).collect();
    say(&format!(
        "{} {name}{}",
        if ok { "ok" } else { "FAILED" },
        if detail.is_empty() {
            String::new()
        } else {
            format!(": {}", detail.chars().take(200).collect::<String>())
        }
    ));
    CHECKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(json!({ "name": name, "ok": ok, "detail": detail, "seconds": started.elapsed().as_secs_f64() }));
}

/// One call and its check: within SECONDS, and JUDGE says what is wrong with the answer, or nothing.
async fn step<T, W>(
    name: &str,
    seconds: u64,
    work: W,
    judge: impl FnOnce(&T) -> Option<String>,
) -> Option<T>
where
    W: IntoFuture<Output = Result<T, Error>>,
{
    let started = Instant::now();
    match tokio::time::timeout(Duration::from_secs(seconds), work.into_future()).await {
        Err(_) => {
            check(
                name,
                false,
                &format!("did not return within {seconds} s"),
                started,
            );
            None
        }
        Ok(Err(error)) => {
            check(name, false, &format!("{error:?}"), started);
            None
        }
        Ok(Ok(answer)) => {
            let wrong = judge(&answer);
            check(
                name,
                wrong.is_none(),
                wrong.as_deref().unwrap_or(""),
                started,
            );
            Some(answer)
        }
    }
}

/// A call that must be refused, and refused as RIGHT says.
async fn refused<T, W>(name: &str, work: W, right: impl FnOnce(&Error) -> bool)
where
    W: IntoFuture<Output = Result<T, Error>>,
{
    let started = Instant::now();
    match tokio::time::timeout(Duration::from_secs(60), work.into_future()).await {
        Err(_) => check(name, false, "did not return within 60 s", started),
        Ok(Ok(answer)) => check(
            name,
            false,
            &format!(
                "answered where a refusal was wanted: a {}",
                std::any::type_name_of_val(&answer)
            ),
            started,
        ),
        Ok(Err(error)) => {
            let ok = right(&error);
            check(name, ok, &format!("refused: {error:?}"), started);
        }
    }
}

/// Anything the API refuses, but not a failure to reach it.
fn any_refusal(error: &Error) -> bool {
    !matches!(error, Error::Transport(_))
}

/// The first item of STREAM that WANTED takes, within SECONDS.
async fn first<T, S>(stream: S, seconds: u64, wanted: impl Fn(&T) -> bool) -> Result<T, String>
where
    S: Stream<Item = Result<T, Error>> + Unpin,
{
    let mut stream = stream;
    let looking = async {
        while let Some(item) = stream.next().await {
            match item {
                Ok(item) if wanted(&item) => return Ok(item),
                Ok(_) => {}
                Err(error) => return Err(format!("{error:?}")),
            }
        }
        Err("the stream ended with nothing wanted".to_owned())
    };
    tokio::time::timeout(Duration::from_secs(seconds), looking)
        .await
        .unwrap_or_else(|_| Err(format!("nothing within {seconds} s")))
}

/// What a command wrote, until it ended or SECONDS passed: (output, errors, its end).
async fn written<S>(
    stream: S,
    seconds: u64,
    enough: impl Fn(&str) -> bool,
) -> (String, String, Option<String>)
where
    S: Stream<Item = Result<Written, Error>> + Unpin,
{
    let mut stream = stream;
    let (mut output, mut errors, mut end) = (String::new(), String::new(), None);
    let reading = async {
        while let Some(item) = stream.next().await {
            match item {
                Ok(Written::Output(bytes)) => output.push_str(&String::from_utf8_lossy(&bytes)),
                Ok(Written::Errors(bytes)) => errors.push_str(&String::from_utf8_lossy(&bytes)),
                Ok(Written::Exited(ended)) => {
                    end = Some(format!("{ended:?}"));
                    return;
                }
                Ok(Written::Taken) => {
                    end = Some("taken".to_owned());
                    return;
                }
                Ok(_) => {}
                Err(error) => {
                    end = Some(format!("{error:?}"));
                    return;
                }
            }
            if enough(&output) {
                return;
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(seconds), reading).await;
    (output, errors, end)
}

/// The bytes of STREAM until it ends, ENOUGH says so, or SECONDS pass.
async fn bytes<S>(stream: S, seconds: u64, enough: impl Fn(&str) -> bool) -> String
where
    S: Stream<Item = Result<Vec<u8>, Error>> + Unpin,
{
    let mut stream = stream;
    let mut text = String::new();
    let reading = async {
        while let Some(Ok(chunk)) = stream.next().await {
            text.push_str(&String::from_utf8_lossy(&chunk));
            if enough(&text) {
                return;
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(seconds), reading).await;
    text
}

/// Input that is given now and then ended: what half-closes a command's input.
fn given(text: &str) -> impl Stream<Item = Typed> + Send + 'static {
    tokio_stream::iter(vec![Typed::Chunk(text.as_bytes().to_vec()), Typed::End])
}

/// Input kept open: what is sent on the answer is written to the command.
fn kept() -> (mpsc::Sender<Typed>, ReceiverStream<Typed>) {
    let (send, receive) = mpsc::channel(16);
    (send, ReceiverStream::new(receive))
}

/// A move followed to its last step: the step, or none when the progress ended before one.
async fn to_the_end(m: &virtax::MachineHandle) -> Result<Option<MoveStep>, Error> {
    let mut progress = call!(m => moving()).await?;
    while let Some(item) = progress.next().await {
        let item = item?;
        if matches!(item.step, MoveStep::Done | MoveStep::Failed) {
            return Ok(Some(item.step));
        }
    }
    Ok(None)
}

fn arrived(arrival: &Arrival, phase: Phase) -> Option<String> {
    match arrival {
        Arrival::Arrived(machine) if machine.phase == phase => None,
        other => Some(format!("{other:?}")),
    }
}

fn labelled(labels: &std::collections::BTreeMap<String, String>) -> bool {
    let (key, value) = label();
    labels.get(&key) == Some(&value)
}

async fn section<F: Future<Output = Result<(), String>>>(name: &str, work: F) {
    say(&format!("section {name}"));
    if let Err(why) = work.await {
        check(
            &format!("{name}: the section ended early"),
            false,
            &why,
            Instant::now(),
        );
    }
}

struct Run {
    client: Client,
    run: String,
    slug: String,
    zone: String,
    issuer: String,
    range: String,
    image: String,
    url: String,
}

#[tokio::main]
async fn main() {
    let out = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "sdk-rs.json".to_owned());
    let began = Instant::now();
    let run = variable("NIGHTLY_RUN", "local");
    let slug: String = run
        .to_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect::<String>()
        .chars()
        .rev()
        .take(20)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let client = match step(
        "Client::from_env",
        60,
        async { assoc!(Client::from_env()).await },
        |_| None,
    )
    .await
    {
        Some(client) => client,
        None => {
            write(&out, &run, began);
            return;
        }
    };
    let it = Run {
        client,
        run,
        slug,
        zone: variable("NIGHTLY_ZONE", "staging.virtax.dev"),
        issuer: variable("NIGHTLY_ISSUER", "try"),
        range: variable("NIGHTLY_RANGE", "public"),
        image: variable("NIGHTLY_IMAGE", "docker.io/library/python:3.12-alpine"),
        url: variable("NIGHTLY_URL", ""),
    };
    section("connecting", connecting()).await;
    section("the cluster", cluster(&it)).await;
    section("the license and the usage reports", license(&it)).await;
    let me = access(&it).await;
    let store = secrets(&it).await;
    let (network, boot, data) = storage(&it).await;
    // The EFI machine boots beside the oci one: the firmware and a disk from a URL take their time.
    let main_line = async {
        let machine = match (&network, &boot, &data, &store) {
            (Some(network), Some(boot), Some(data), Some(store)) => {
                machine(&it, network, boot, data, store).await
            }
            _ => {
                check(
                    "the machine",
                    false,
                    "its network, disks or secrets were not made",
                    Instant::now(),
                );
                None
            }
        };
        if let Some(machine) = &machine {
            section("ingress", ingress(&it, machine, store.as_ref())).await;
        }
        machine
    };
    let (machine, ()) = tokio::join!(main_line, section("efi", efi(&it)));
    section("removal", removal(&it, machine, data, network, store)).await;
    // Last of all: to an API key it is refused (NeedsPerson); a session it would end.
    let access = it.client.access();
    if matches!(me, Some(With::Session)) {
        step("Access::sign_out", 60, call!(access => sign_out()), |_| {
            None
        })
        .await;
    } else {
        refused("Access::sign_out", call!(access => sign_out()), |error| {
            matches!(error, Error::Forbidden(Forbidden::NeedsPerson))
        })
        .await;
    }
    write(&out, &it.run, began);
}

fn write(out: &str, run: &str, began: Instant) {
    let called: Vec<String> = CALLED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .cloned()
        .collect();
    let checks = CHECKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let failed = checks.iter().filter(|one| one["ok"] != json!(true)).count();
    let whole = json!({ "sdk": "rust", "run": run, "seconds": began.elapsed().as_secs_f64(), "called": called, "checks": checks });
    if let Err(error) = std::fs::write(out, whole.to_string()) {
        say(&format!("{out} is not written: {error}"));
    }
    say(&format!("done: {failed} of {} checks failed", checks.len()));
}

async fn connecting() -> Result<(), String> {
    // A relative local socket must fail before consulting the cluster's credentials.
    #[cfg(unix)]
    {
        let started = Instant::now();
        let result = assoc!(Client::local("control.sock")).await;
        check(
            "Client::local rejects a relative socket",
            matches!(&result, Err(error) if error.kind() == std::io::ErrorKind::InvalidInput),
            &result
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default(),
            started,
        );
    }
    let api: Api = variable("VIRTAX_API", "")
        .parse()
        .map_err(|error| format!("VIRTAX_API: {error}"))?;
    let key: ApiKey = variable("VIRTAX_API_KEY", "")
        .parse()
        .map_err(|_| "VIRTAX_API_KEY is not a key".to_owned())?;
    let connected = step(
        "Client::connect",
        60,
        assoc!(Client::connect(&api, key.clone())),
        |_| None,
    )
    .await;
    if let Some(connected) = connected {
        step(
            "Client::version (a client of connect)",
            60,
            call!(connected => version()),
            |_| None,
        )
        .await;
    }
    let built = step(
        "Client::builder",
        60,
        assoc!(Client::builder())
            .api(api.clone())
            .proof(Proof::from(key)),
        |_| None,
    )
    .await;
    if let Some(built) = built {
        step(
            "Client::totals (a client of builder)",
            60,
            call!(built => totals()),
            |_| None,
        )
        .await;
    }
    // A client with no proof, for signing in: it can ask who signs people in, and nothing that needs a caller.
    let signing = step(
        "Client::signing_in",
        60,
        assoc!(Client::signing_in(&api)),
        |_| None,
    )
    .await;
    if let Some(signing) = signing {
        let access = signing.access();
        step(
            "Access::provider (a client for signing in)",
            60,
            access.provider(),
            |p| (!p.starts_with("https://")).then(|| p.clone()),
        )
        .await;
    }
    // Trusting an authority that is not a certificate: refused before anything is sent with it.
    let outside = match &api {
        Api::Outside(outside) => outside.clone(),
        Api::Own(_) => "https://api.nightly.invalid"
            .parse()
            .map_err(|error| format!("{error}"))?,
    };
    let started = Instant::now();
    let trusted = assoc!(Client::trusting(&outside, 443, b"not a certificate", None)).await;
    check(
        "Client::trusting (an authority that is not one)",
        trusted.is_err(),
        &trusted
            .err()
            .map(|error| format!("refused: {error:?}"))
            .unwrap_or_default(),
        started,
    );
    Ok(())
}

// The license and the usage reports. The section goes by what license.get answers.
//
// With no cluster id (rules 5): no license; a text that is not a license is not taken (not-a-license); a license
// boxd signed is refused rules-not-agreed, as control proposes no license yet; there is none to remove; and no
// report is sent, for want of an id, with no next report.
//
// With the cluster's id (rules 6): what is installed is remembered; a text that is not a license is not taken;
// the license of NIGHTLY_LICENSE_FILE is installed and named in the answer with the cluster's id; it is removed,
// and put back, only where that can be undone: when the cluster had no license before, or had that very license.
// The cluster is left as it was found whatever fails on the way. The report: sent or not as its reason says, never
// for want of an id, with the next report named for this cluster; whether the last one reached boxd is not asked,
// as a lost report is a state the cluster may rightly be in.
//
// The license's text reaches no output: only the answers' and the failures' words are said, and neither carries it.
async fn license(it: &Run) -> Result<(), String> {
    let licenses = call!(it.client => license());
    let started = Instant::now();
    let seen = match tokio::time::timeout(Duration::from_secs(60), call!(licenses => get())).await {
        Ok(Ok(seen)) => seen,
        Ok(Err(error)) => return Err(format!("Licenses::get: {error:?}")),
        Err(_) => return Err("Licenses::get did not return within 60 s".to_owned()),
    };
    let text = license_text();
    match seen.cluster.clone() {
        None => {
            check(
                "Licenses::get",
                matches!(seen.licensed, virtax::Licensed::None),
                &format!("{} and no id", seen.licensed.name()),
                started,
            );
            without_id(it, &licenses, text).await;
        }
        Some(cluster) => {
            check(
                "Licenses::get",
                true,
                &format!("the cluster {cluster}, {}", seen.licensed.name()),
                started,
            );
            with_id(it, &licenses, &cluster, &seen.licensed, text).await;
        }
    }
    Ok(())
}

/// The text of the license NIGHTLY_LICENSE_FILE names, trimmed; or why there is none, which never holds the text.
fn license_text() -> Result<String, String> {
    let file = variable("NIGHTLY_LICENSE_FILE", "");
    if file.is_empty() {
        return Err("no license to install: NIGHTLY_LICENSE_FILE is not set".to_owned());
    }
    std::fs::read_to_string(&file)
        .ok()
        .map(|text| text.trim().to_owned())
        .filter(|text| !text.is_empty())
        .ok_or_else(|| format!("the license's file cannot be read: {file}"))
}

async fn not_a_license(licenses: &virtax::Licenses) {
    refused(
        "Licenses::install (not a license)",
        call!(licenses => install("this is not a license")),
        |error| {
            matches!(
                error,
                Error::Invalid(Invalid::NotTaken {
                    why: virtax::Rejection::NotALicense
                })
            )
        },
    )
    .await;
}

async fn without_id(it: &Run, licenses: &virtax::Licenses, text: Result<String, String>) {
    not_a_license(licenses).await;
    match text {
        Ok(text) => {
            refused(
                "Licenses::install (a license)",
                call!(licenses => install(text)),
                |error| {
                    matches!(
                        error,
                        Error::Unavailable(Unavailable::RulesNotAgreed { .. })
                    )
                },
            )
            .await;
        }
        Err(why) => check("Licenses::install (a license)", false, &why, Instant::now()),
    }
    refused("Licenses::remove", call!(licenses => remove()), |error| {
        matches!(error, Error::Missing(Missing::NoLicense))
    })
    .await;
    step(
        "UsageReports::get",
        60,
        call!(call!(it.client => usage_reports()) => get()),
        |r| {
            (r.sent || r.because != virtax::Because::NoClusterId || r.next.is_some()).then(|| {
                format!(
                    "not unsent for want of an id: sent {}, because {}, last {:?}, next {}",
                    r.sent,
                    r.because.name(),
                    r.last,
                    r.next.is_some()
                )
            })
        },
    )
    .await;
}

/// The id of the license the cluster holds, when its text is taken.
fn held(licensed: &virtax::Licensed) -> Option<&virtax::LicenseId> {
    match licensed {
        virtax::Licensed::Held { license, .. } => Some(&license.id),
        _ => None,
    }
}

async fn with_id(
    it: &Run,
    licenses: &virtax::Licenses,
    cluster: &virtax::ClusterId,
    before: &virtax::Licensed,
    text: Result<String, String>,
) {
    not_a_license(licenses).await;
    let text = match text {
        Ok(text) => text,
        Err(why) => {
            check("Licenses::install (a license)", false, &why, Instant::now());
            check(
                "Licenses::remove",
                false,
                "no license's text to put back with: not removed",
                Instant::now(),
            );
            usage_with_id(it, cluster).await;
            return;
        }
    };
    let installed = step(
        "Licenses::install (a license)",
        60,
        call!(licenses => install(text.clone())),
        |seen| match (&seen.cluster, held(&seen.licensed)) {
            (Some(answered), Some(_)) if answered == cluster => None,
            _ => Some(format!(
                "not taken with the cluster's id: {} of {:?}",
                seen.licensed.name(),
                seen.cluster
            )),
        },
    )
    .await;
    let ours = installed
        .as_ref()
        .and_then(|seen| held(&seen.licensed).cloned());
    // Removed only where it can be put back: no license before, or this very license.
    let undoable = match (before, &ours) {
        (virtax::Licensed::None, Some(_)) => true,
        (virtax::Licensed::Held { license, .. }, Some(ours)) => &license.id == ours,
        _ => false,
    };
    if ours.is_some() && !undoable {
        check(
            "Licenses::remove",
            false,
            "the cluster held another license; not removed",
            Instant::now(),
        );
    } else if let Some(ours) = &ours {
        step(
            "Licenses::remove",
            60,
            call!(licenses => remove()),
            |seen| {
                (!matches!(seen.licensed, virtax::Licensed::None))
                    .then(|| format!("{} after the remove", seen.licensed.name()))
            },
        )
        .await;
        step(
            "Licenses::get (after the remove)",
            60,
            licenses.get(),
            |seen| {
                (!matches!(seen.licensed, virtax::Licensed::None))
                    .then(|| format!("{} after the remove", seen.licensed.name()))
            },
        )
        .await;
        if held(before).is_some() {
            step(
                "Licenses::install (put back)",
                60,
                licenses.install(text.clone()),
                |seen| {
                    (held(&seen.licensed) != Some(ours)).then(|| seen.licensed.name().to_owned())
                },
            )
            .await;
            step("Licenses::get (put back)", 60, licenses.get(), |seen| {
                (held(&seen.licensed) != Some(ours)).then(|| seen.licensed.name().to_owned())
            })
            .await;
        }
    } else {
        check(
            "Licenses::remove",
            false,
            "the license was not taken, so nothing is removed",
            Instant::now(),
        );
    }
    as_found(licenses, before, ours.as_ref(), &text).await;
    usage_with_id(it, cluster).await;
}

/// The cluster left as it was found: licensed with the file's license if it was, without one if it was not. What
/// the steps before left otherwise is put right here, once.
async fn as_found(
    licenses: &virtax::Licenses,
    before: &virtax::Licensed,
    ours: Option<&virtax::LicenseId>,
    text: &str,
) {
    let started = Instant::now();
    let now = match licenses.get().await {
        Ok(seen) => seen.licensed,
        Err(error) => {
            check(
                "the cluster's license is as it was found",
                false,
                &format!("{error:?}"),
                started,
            );
            return;
        }
    };
    let rejected = matches!(before, virtax::Licensed::Rejected { .. });
    let fixed = match (held(before), held(&now), ours) {
        _ if rejected => Err(format!(
            "it held a license whose text it does not take, and now {}: nothing is changed",
            now.name()
        )),
        (None, None, _) => Ok("none, as before".to_owned()),
        (Some(was), Some(is), _) if was == is => Ok("the same license as before".to_owned()),
        (None, Some(is), Some(ours)) if is == ours => match licenses.remove().await {
            Ok(_) => Ok("the file's license, left installed, removed again".to_owned()),
            Err(error) => Err(format!("the file's license is left installed: {error:?}")),
        },
        (Some(was), None, Some(ours)) if was == ours => {
            match licenses.install(text.to_owned()).await {
                Ok(_) => Ok("the file's license, left removed, installed again".to_owned()),
                Err(error) => Err(format!("the file's license is left removed: {error:?}")),
            }
        }
        _ => Err(format!("{} where {} was", now.name(), before.name())),
    };
    match fixed {
        Ok(said) => check(
            "the cluster's license is as it was found",
            true,
            &said,
            started,
        ),
        Err(said) => check(
            "the cluster's license is as it was found",
            false,
            &said,
            started,
        ),
    }
}

async fn usage_with_id(it: &Run, cluster: &virtax::ClusterId) {
    use virtax::Because;
    step(
        "UsageReports::get",
        60,
        call!(call!(it.client => usage_reports()) => get()),
        |r| {
            let sends = matches!(r.because, Because::NotTurnedOff | Because::NoOptOut);
            let named = r
                .next
                .as_ref()
                .is_some_and(|next| &next.cluster == cluster && next.format == 1);
            (r.because == Because::NoClusterId || r.sent != sends || !named).then(|| {
                format!(
                    "sent {}, because {}, next {}",
                    r.sent,
                    r.because.name(),
                    r.next.as_ref().map_or("none".to_owned(), |next| format!(
                        "of {} format {}",
                        next.cluster, next.format
                    ))
                )
            })
        },
    )
    .await;
}

async fn cluster(it: &Run) -> Result<(), String> {
    let c = &it.client;
    // The cluster's build id (cluster/build.rs: 16 hex digits of what the cluster's code is), not a commit.
    step("Client::version", 60, call!(c => version()), |v| {
        let id = v.build.len() == 16 && v.build.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'));
        (!id || v.rules == 0).then(|| format!("build {}, rules {}", v.build, v.rules))
    })
    .await;
    step("Client::pool", 60, call!(c => pool()), |p| {
        (p.volumes.is_empty()).then(|| "no volume".to_owned())
    })
    .await;
    step("Client::totals", 60, call!(c => totals()), |t| {
        (t.workers == 0).then(|| format!("{t:?}"))
    })
    .await;
    if let Some(leaders) = step("Client::leadership", 60, call!(c => leadership()), |_| None).await
    {
        let started = Instant::now();
        let leader = first(leaders, 30, |_| true).await;
        check(
            "the leadership names a leader",
            leader.as_ref().is_ok_and(|l| !l.name.as_str().is_empty()),
            &format!("{leader:?}"),
            started,
        );
    }
    let worker_of = |nodes: &virtax::Nodes| {
        nodes.members.iter().find_map(|member| match member {
            virtax::Member::Worker(worker) => Some(worker.name.clone()),
            _ => None,
        })
    };
    let nodes = step("Client::nodes", 60, call!(c => nodes()), |n| {
        worker_of(n).is_none().then(|| "no worker".to_owned())
    })
    .await;
    let worker = nodes.as_ref().and_then(worker_of);
    if let Some(worker) = worker {
        let node = call!(c => node(worker.clone()));
        step("NodeHandle::get", 60, call!(node => get()), |_| None).await;
        // Included already: a change that changes nothing, as the hosts' round trips do every night.
        step("NodeHandle::include", 60, call!(node => include()), |_| {
            None
        })
        .await;
    }
    // Nothing of the cluster's nodes is changed: each is asked of a node that does not exist, and is refused.
    let nobody = call!(c => node(format!("nightly-sdk-{}-nonode", it.slug)));
    let missing = |error: &Error| {
        matches!(
            error,
            Error::Missing(Missing::NoSuchNode { .. }) | Error::Invalid(Invalid::NotWorker { .. })
        )
    };
    refused("NodeHandle::drain", call!(nobody => drain()), missing).await;
    refused(
        "Drain::wait",
        call!(move call!(nobody => drain()) => wait()),
        missing,
    )
    .await;
    refused("NodeHandle::undrain", call!(nobody => undrain()), missing).await;
    refused("NodeHandle::exclude", call!(nobody => exclude()), missing).await;
    refused("NodeHandle::leave", call!(nobody => leave()), missing).await;
    // A join with no name is refused at control's door, before anything is proposed: no node is ever added.
    refused(
        "Client::join",
        call!(c => join(Learner::Worker { name: String::new().into(), at: String::new() }, None)),
        |error| matches!(error, Error::Invalid(_)),
    )
    .await;
    let ranges = call!(c => ranges());
    step("Ranges::list", 60, call!(ranges => list()), |r| {
        (!r.iter().any(|one| one.name.as_str() == it.range))
            .then(|| format!("no range {}", it.range))
    })
    .await;
    step(
        "Ranges::get",
        60,
        call!(ranges => get(it.range.clone())),
        |r| (r.name.as_str() != it.range).then(|| r.name.to_string()),
    )
    .await;
    let issuers = call!(c => issuers());
    step("Issuers::list", 60, call!(issuers => list()), |i| {
        (!i.issuers.iter().any(|one| one.name().as_str() == it.issuer))
            .then(|| format!("no issuer {}", it.issuer))
    })
    .await;
    step(
        "Issuers::get",
        60,
        call!(issuers => get(it.issuer.clone())),
        |i| (i.issuer.name().as_str() != it.issuer).then(|| i.issuer.name().to_string()),
    )
    .await;
    let guests = call!(c => guest_services());
    let listed = step("GuestServices::list", 60, call!(guests => list()), |_| None)
        .await
        .unwrap_or_default();
    match listed.first() {
        Some(one) => step(
            "GuestServices::get",
            60,
            call!(guests => get(one.name.clone())),
            |s| (s.name != one.name).then(|| s.name.clone()),
        )
        .await
        .map(|_| ()),
        None => {
            refused(
                "GuestServices::get",
                call!(guests => get("nightly-no-such-service")),
                any_refusal,
            )
            .await;
            None
        }
    };
    let hosted = call!(c => host_services());
    let listed = step("HostServices::list", 60, call!(hosted => list()), |_| None)
        .await
        .unwrap_or_default();
    match listed.first() {
        Some(one) => step(
            "HostServices::get",
            60,
            call!(hosted => get(one.name.clone())),
            |s| (s.name != one.name).then(|| s.name.clone()),
        )
        .await
        .map(|_| ()),
        None => {
            refused(
                "HostServices::get",
                call!(hosted => get("nightly-no-such-service")),
                any_refusal,
            )
            .await;
            None
        }
    };
    Ok(())
}

async fn access(it: &Run) -> Option<With> {
    say("section access");
    let access = call!(it.client => access());
    let me = step("Access::me", 60, call!(access => me()), |m| {
        m.person
            .id
            .as_str()
            .is_empty()
            .then(|| "no person".to_owned())
    })
    .await;
    step("Access::provider", 60, call!(access => provider()), |p| {
        (!p.starts_with("https://")).then(|| p.clone())
    })
    .await;
    let begun = step("Access::begin", 60, call!(access => begin()), |b| {
        (!b.at.starts_with("https://")).then(|| b.at.clone())
    })
    .await;
    let attempt = begun.map_or_else(
        || "nightly-no-attempt".to_owned(),
        |b| b.attempt.to_string(),
    );
    refused(
        "Access::finish",
        call!(access => finish(attempt, "https://example.invalid/?code=not-a-code")),
        any_refusal,
    )
    .await;
    refused(
        "Access::pairing",
        call!(access => pairing("NIGHTLY0")),
        any_refusal,
    )
    .await;
    refused(
        "Access::approve",
        call!(access => approve("NIGHTLY0")),
        any_refusal,
    )
    .await;
    // A pairing for a program: it waits for a person to approve it, which no one does, and is not paired.
    let pair = step(
        "Access::pair",
        60,
        call!(access => pair(Some("the nightly's sdk stage".to_owned()))),
        |p| p.code.is_empty().then(|| "no code".to_owned()),
    )
    .await;
    let pairing = pair.map_or_else(
        || "nightly-no-pairing".to_owned(),
        |p| p.pairing.to_string(),
    );
    // Nobody approves the pairing: it waits. Still waiting after 3 s is the answer; the wait is then let go, and
    // the pairing lapses by itself.
    let started = Instant::now();
    let waited =
        tokio::time::timeout(Duration::from_secs(3), call!(access => paired(pairing))).await;
    check(
        "Access::paired waits while nobody approves",
        waited.is_err(),
        &waited.map_or_else(
            |_| "still waiting after 3 s".to_owned(),
            |answer| format!("answered: {answer:?}"),
        ),
        started,
    );
    // The nightly calls as an API key: it reads keys, and every change of one is refused to it (NeedsPerson). The
    // operator's own key is only ever read; a change is asked of a key that does not exist.
    let own = me.as_ref().and_then(|m| match &m.with {
        With::Key(key) => Some(key.clone()),
        _ => None,
    });
    if let Some(own) = &own {
        step(
            "Access::get_key",
            60,
            call!(access => get_key(own.clone())),
            |k| (&k.id != own).then(|| k.id.to_string()),
        )
        .await;
    }
    step("Access::list_keys", 60, call!(access => list_keys()), |k| {
        own.as_ref()
            .filter(|own| !k.iter().any(|one| &one.id == *own))
            .map(|_| "the caller's key is not listed".to_owned())
    })
    .await;
    let started = Instant::now();
    let made = tokio::time::timeout(
        Duration::from_secs(60),
        named!(call!(access => create_key()), "key")
            .expires(SystemTime::now() + Duration::from_secs(3600))
            .into_future(),
    )
    .await;
    match made {
        Ok(Ok((key, _secret))) => {
            check("Access::create_key", true, "made", started);
            step(
                "Access::get_key",
                60,
                call!(access => get_key(key.id.clone())),
                |k| (k.id != key.id).then(|| k.id.to_string()),
            )
            .await;
            step(
                "Access::update_key",
                60,
                named!(call!(access => update_key(key.id.clone())), "key-2"),
                |k| (k.name != "nightly-sdk-rs-key-2").then(|| k.name.clone()),
            )
            .await;
            step(
                "Access::revoke_key",
                60,
                call!(access => revoke_key(key.id.clone())),
                |_| None,
            )
            .await;
        }
        other => {
            let right = matches!(&other, Ok(Err(Error::Forbidden(Forbidden::NeedsPerson))))
                && own.is_some();
            check("Access::create_key", right, &format!("{other:?}"), started);
            let needs = |error: &Error| {
                matches!(
                    error,
                    Error::Forbidden(Forbidden::NeedsPerson)
                        | Error::Missing(Missing::NoSuchKey { .. })
                )
            };
            refused(
                "Access::update_key",
                named!(call!(access => update_key("key_nightlynosuchkey")), "key"),
                needs,
            )
            .await;
            refused(
                "Access::revoke_key",
                call!(access => revoke_key("key_nightlynosuchkey")),
                needs,
            )
            .await;
            if own.is_none() {
                refused(
                    "Access::get_key",
                    call!(access => get_key("key_nightlynosuchkey")),
                    any_refusal,
                )
                .await;
            }
        }
    }
    me.map(|m| m.with)
}

async fn secrets(it: &Run) -> Option<virtax::SecretStore> {
    say("section secrets and registry credentials");
    let c = &it.client;
    let secrets = call!(c => secrets());
    let store = step(
        "Secrets::create_store",
        60,
        named!(call!(secrets => create_store()), "store").secret("FOURTH", "four"),
        |s| (!s.secrets.iter().any(|n| n == "FOURTH")).then(|| s.secrets.join(",")),
    )
    .await?;
    let handle = call!(c => store(store.id.clone()));
    step(
        "Secrets::get_store",
        60,
        call!(secrets => get_store(store.id.clone())),
        |s| (s.id != store.id).then(|| s.id.to_string()),
    )
    .await;
    step("StoreHandle::get", 60, call!(handle => get()), |s| {
        (s.id != store.id).then(|| s.id.to_string())
    })
    .await;
    step(
        "Secrets::list_stores",
        60,
        call!(secrets => list_stores()).label(label().0, label().1),
        |s| (!s.iter().any(|one| one.id == store.id)).then(|| "not listed".to_owned()),
    )
    .await;
    step(
        "StoreHandle::update",
        60,
        named!(call!(handle => update()), "store-2"),
        |s| (s.name != "nightly-sdk-rs-store-2").then(|| s.name.clone()),
    )
    .await;
    step(
        "StoreHandle::set_all",
        60,
        call!(handle => set_all([("FIRST", "one"), ("THIRD", "three"), ("FOURTH", "four")])),
        |s| (s.secrets.len() != 3).then(|| s.secrets.join(",")),
    )
    .await;
    step(
        "StoreHandle::set",
        60,
        call!(handle => set("SECOND", "two")),
        |s| {
            (!s.secrets.iter().any(|n| n == "SECOND") || !s.secrets.iter().any(|n| n == "FIRST"))
                .then(|| s.secrets.join(","))
        },
    )
    .await;
    let third = call!(handle => secret("THIRD"));
    step("Secrets::get", 60, call!(secrets => get(&third)), |s| {
        (s.name != "THIRD" || s.set.is_none()).then(|| format!("{s:?}"))
    })
    .await;
    step(
        "Secrets::list",
        60,
        call!(secrets => list(store.id.clone())),
        |s| (s.len() != 4).then(|| format!("{} secrets", s.len())),
    )
    .await;
    step(
        "StoreHandle::remove",
        60,
        call!(handle => remove("FOURTH")),
        |s| {
            s.secrets
                .iter()
                .any(|n| n == "FOURTH")
                .then(|| "still there".to_owned())
        },
    )
    .await;
    let credentials = call!(c => registry_credentials());
    let credential = step(
        "RegistryCredentials::create",
        60,
        named!(call!(credentials => create("registry.nightly.invalid", "nightly", SecretRef::new(store.id.clone(), "SECOND"))), "registry"),
        |r| (r.username != "nightly").then(|| r.username.clone()),
    )
    .await;
    if let Some(credential) = credential {
        let one = call!(c => registry_credential(credential.id.clone()));
        step(
            "RegistryCredentials::get",
            60,
            call!(credentials => get(credential.id.clone())),
            |r| (r.id != credential.id).then(|| r.id.to_string()),
        )
        .await;
        step("CredentialHandle::get", 60, call!(one => get()), |r| {
            (r.id != credential.id).then(|| r.id.to_string())
        })
        .await;
        step(
            "RegistryCredentials::list",
            60,
            call!(credentials => list()).label(label().0, label().1),
            |r| (!r.iter().any(|x| x.id == credential.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "CredentialHandle::update",
            60,
            call!(one => update()).username("nightly-2"),
            |r| (r.username != "nightly-2").then(|| r.username.clone()),
        )
        .await;
        step(
            "CredentialHandle::remove",
            60,
            call!(one => remove()),
            |_| None,
        )
        .await;
    }
    Some(store)
}

async fn storage(
    it: &Run,
) -> (
    Option<virtax::Network>,
    Option<virtax::Disk>,
    Option<virtax::Disk>,
) {
    say("section networks and disks");
    let c = &it.client;
    let networks = call!(c => networks());
    let network = step(
        "Networks::create",
        60,
        named!(call!(networks => create()), "net"),
        |_| None,
    )
    .await;
    if let Some(network) = &network {
        let handle = call!(c => network(network.id.clone()));
        step(
            "Networks::get",
            60,
            call!(networks => get(network.id.clone())),
            |n| (n.id != network.id).then(|| n.id.to_string()),
        )
        .await;
        step("NetworkHandle::get", 60, call!(handle => get()), |n| {
            (n.id != network.id).then(|| n.id.to_string())
        })
        .await;
        step(
            "Networks::list",
            60,
            call!(networks => list()).label(label().0, label().1),
            |n| (!n.iter().any(|x| x.id == network.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "NetworkHandle::update",
            60,
            named!(call!(handle => update()), "net").tag("updated"),
            |n| (!n.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", n.tags)),
        )
        .await;
    }
    let disks = call!(c => disks());
    let boot = step(
        "Disks::from_image",
        300,
        named!(call!(disks => from_image(it.image.clone())), "boot").wait(),
        |d| (!matches!(d.state, DiskState::Ready)).then(|| format!("{:?}", d.state)),
    )
    .await;
    let data = step(
        "Disks::create",
        120,
        named!(call!(disks => create(Bytes::gib(1))), "data").wait(),
        |d| {
            (!matches!(d.state, DiskState::Ready) || d.size != Bytes::gib(1))
                .then(|| format!("{d:?}"))
        },
    )
    .await;
    if let Some(data) = &data {
        let handle = call!(c => disk(data.id.clone()));
        step(
            "Disks::get",
            60,
            call!(disks => get(data.id.clone())),
            |d| (d.id != data.id).then(|| d.id.to_string()),
        )
        .await;
        step("DiskHandle::get", 60, call!(handle => get()), |d| {
            (d.id != data.id).then(|| d.id.to_string())
        })
        .await;
        step("DiskHandle::ready", 120, call!(handle => ready()), |d| {
            (!matches!(d.state, DiskState::Ready)).then(|| format!("{:?}", d.state))
        })
        .await;
        step(
            "Disks::list",
            60,
            call!(disks => list()).label(label().0, label().1),
            |d| (!d.iter().any(|x| x.id == data.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "DiskHandle::update",
            60,
            named!(call!(handle => update()), "data").tag("updated"),
            |d| (!d.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", d.tags)),
        )
        .await;
        step(
            "DiskHandle::grow",
            60,
            call!(handle => grow(Bytes::gib(2))),
            |d| (d.size != Bytes::gib(2)).then(|| format!("{}", d.size)),
        )
        .await;
        let copy = step(
            "DiskHandle::copy",
            180,
            named!(call!(handle => copy()), "copy").wait(),
            |d| {
                (!matches!(d.state, DiskState::Ready) || d.size != Bytes::gib(2))
                    .then(|| format!("{d:?}"))
            },
        )
        .await;
        if let Some(copy) = copy {
            step(
                "DiskHandle::remove (a copy)",
                60,
                call!(call!(c => disk(copy.id.clone())) => remove()),
                |_| None,
            )
            .await;
        }
    }
    (network, boot, data)
}

async fn efi(it: &Run) -> Result<(), String> {
    let c = &it.client;
    let disks = call!(c => disks());
    let disk = step(
        "Disks::from_url",
        300,
        named!(call!(disks => from_url(it.url.clone())), "from-url").wait(),
        |d| (!matches!(d.state, DiskState::Ready) || d.size.get() == 0).then(|| format!("{d:?}")),
    )
    .await
    .ok_or("no disk from the URL")?;
    let machines = call!(c => machines());
    let machine = step(
        "Machines::create_efi",
        120,
        named!(
            call!(machines => create_efi(disk.id.clone(), Size::new(1, Bytes::gib(1)))),
            "efi"
        )
        .most(Most::new().cpus(1).memory(Bytes::gib(1))),
        |m| (m.shape.kind != virtax::Kind::Efi).then(|| format!("{:?}", m.shape.kind)),
    )
    .await
    .ok_or("no efi machine")?;
    let handle = call!(c => machine(machine.id.clone()));
    step(
        "MachineHandle::until (efi)",
        180,
        call!(handle => until(Phase::Running)),
        |m| (m.phase != Phase::Running).then(|| format!("{:?}", m.phase)),
    )
    .await;
    if let Some(console) = step(
        "MachineHandle::console",
        60,
        call!(handle => console(tokio_stream::iter(vec![b"\r\n".to_vec()]))),
        |_| None,
    )
    .await
    {
        let started = Instant::now();
        let said = bytes(console, 45, |text| !text.is_empty()).await;
        check(
            "MachineHandle::console says something",
            !said.is_empty(),
            &format!("{} bytes", said.len()),
            started,
        );
    }
    step(
        "Stop::wait (efi)",
        120,
        call!(handle => stop()).force().wait(),
        |a| arrived(a, Phase::Stopped),
    )
    .await;
    step(
        "MachineHandle::remove (efi, with its disks)",
        120,
        call!(handle => remove()).disks(RemoveDisks::All),
        |r| (r.removed != machine.id).then(|| r.removed.to_string()),
    )
    .await;
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "one machine through every operation it has, in order"
)]
async fn machine(
    it: &Run,
    network: &virtax::Network,
    boot: &virtax::Disk,
    data: &virtax::Disk,
    store: &virtax::SecretStore,
) -> Option<virtax::Machine> {
    say("section a machine and everything inside it");
    let c = &it.client;
    let machines = call!(c => machines());
    let guest = call!(call!(c => guest_services()) => list())
        .await
        .ok()
        .and_then(|list| list.first().map(|one| one.name.clone()));
    let mut create = named!(call!(machines => create_oci(boot.id.clone(), Size::new(1, Bytes::gib(1)))), "oci")
        .most(Most::new().cpus(2).memory(Bytes::gib(2)))
        .command(["sh", "-c", "echo nightly-log-line; mkdir -p /www && echo nightly-tunnel > /www/index.html && exec python3 -m http.server 8080 -d /www"])
        .env("FROM_CREATE", "yes")
        .env("FROM_SECRET", SecretRef::new(store.id.clone(), "FIRST"))
        .env_from(store.id.clone())
        .file(SecretFile::new("/run/nightly-secret", SecretRef::new(store.id.clone(), "SECOND")).mode(0o400))
        .net(Net::new("eth0", network.id.clone()))
        .block(Block::new("data", data.id.clone()).mount_at("/data"));
    if let Some(guest) = &guest {
        create = create.service(UsesService::new(guest.clone()));
    }
    let made = step("Machines::create_oci", 120, create, |m| {
        (m.shape.kind != virtax::Kind::Oci).then(|| format!("{:?}", m.shape.kind))
    })
    .await?;
    let id = made.id.clone();
    let m = call!(c => machine(id.clone()));
    // A machine runs once it is made.
    step(
        "MachineHandle::until",
        180,
        call!(m => until(Phase::Running)),
        |x| (x.phase != Phase::Running).then(|| format!("{:?}", x.phase)),
    )
    .await?;
    step(
        "Machines::get",
        60,
        call!(machines => get(id.clone())),
        |x| (x.id != id).then(|| x.id.to_string()),
    )
    .await;
    step("MachineHandle::get", 60, call!(m => get()), |x| {
        (x.phase != Phase::Running).then(|| format!("{:?}", x.phase))
    })
    .await;
    step(
        "Machines::list",
        60,
        call!(machines => list()).label(label().0, label().1),
        |x| (!x.iter().any(|one| one.id == id)).then(|| "not listed".to_owned()),
    )
    .await;
    let started = Instant::now();
    let mut watch = call!(m => watch());
    let watched = tokio::time::timeout(Duration::from_secs(30), call!(mut watch => next())).await;
    check(
        "Watch::next",
        matches!(&watched, Ok(Some(Ok(x))) if x.id == id),
        &format!(
            "{:?}",
            watched
                .as_ref()
                .map(|w| w.as_ref().map(|r| r.as_ref().map(|x| x.id.clone())))
        ),
        started,
    );
    step(
        "MachineHandle::update",
        60,
        named!(call!(m => update()), "oci").tag("updated"),
        |x| (!x.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", x.tags)),
    )
    .await;
    step(
        "Networks::list (members by their machine)",
        60,
        call!(c => machines()).list().network(network.id.clone()),
        |x| {
            (!x.iter().any(|one| one.id == id))
                .then(|| "the machine is not on its network".to_owned())
        },
    )
    .await;
    check(
        "the machine carries the run's label",
        labelled(&made.labels),
        &format!("{:?}", made.labels),
        Instant::now(),
    );

    // Inside: exec with input, both outputs and an exit code; kept and joined; taken by another caller; a tunnel;
    // logs; files; a guest service's call.
    if let Some(answer) = step("MachineHandle::exec", 60, call!(m => exec(Exec::new(["sh", "-c", "cat; echo to-errors >&2; echo $FROM_CREATE $FROM_SECRET $SECOND; exit 3"]), given("from-input\n"))), |_| None).await {
        let started = Instant::now();
        let (output, errors, end) = written(answer, 30, |_| false).await;
        check(
            "MachineHandle::exec: input, both outputs and the exit code",
            output.contains("from-input") && output.contains("yes one two") && errors.contains("to-errors") && end.as_deref() == Some("Code(3)"),
            &format!("{output:?} {errors:?} {end:?}"),
            started,
        );
    }
    let (keep_in, keep_stream) = kept();
    if let Some(first_caller) = step("MachineHandle::exec (kept)", 60, call!(m => exec(Exec::new(["sh", "-c", "while read line; do echo kept:$line; done"]).name("nightly-kept").keep().cwd("/").user("root").env("KEPT", "1").timeout(Duration::from_secs(300)).terminal(Terminal::new(80, 24)), keep_stream)), |_| None).await {
        let (join_in, join_stream) = kept();
        let joined = step("MachineHandle::join", 60, call!(m => join("nightly-kept", join_stream)), |_| None).await;
        let started = Instant::now();
        let (_, _, end) = written(first_caller, 30, |_| false).await;
        check("MachineHandle::join takes the command from its first caller", end.as_deref() == Some("taken"), &format!("{end:?}"), started);
        if let Some(joined) = joined {
            let _ = join_in.send(Typed::Chunk(b"again\n".to_vec())).await;
            let started = Instant::now();
            let (output, _, _) = written(joined, 20, |text| text.contains("kept:again")).await;
            check("MachineHandle::join: the joined command answers its new caller", output.contains("kept:again"), &format!("{output:?}"), started);
            let _ = join_in.send(Typed::Signal(virtax::Signal::Term)).await;
        }
        drop(keep_in);
    }
    // The tunnel goes to what listens inside: the machine's web server, once it answers there.
    let started = Instant::now();
    let mut answered = String::new();
    for _ in 0..60 {
        if let Ok(answer) = m
            .exec(
                Exec::new(["sh", "-c", "wget -q -O - http://127.0.0.1:8080/"]),
                given(""),
            )
            .await
        {
            let (output, _, end) = written(answer, 15, |_| false).await;
            answered = format!("{end:?}");
            if output.contains("nightly-tunnel") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    check(
        "the machine's port 8080 answers inside it",
        answered == "Some(\"Code(0)\")",
        &answered,
        started,
    );
    if let Some(tunnel) = step("MachineHandle::tunnel", 60, call!(m => tunnel(TunnelTo::Port { port: 8080, address: None }, tokio_stream::iter(vec![b"GET / HTTP/1.0\r\nHost: nightly\r\n\r\n".to_vec()]))), |_| None).await {
        let started = Instant::now();
        let said = bytes(tunnel, 20, |text| text.contains("nightly-tunnel")).await;
        check("MachineHandle::tunnel reaches the machine's port", said.contains("nightly-tunnel"), &format!("{:?}", said.chars().take(120).collect::<String>()), started);
    }
    if let Some(lines) = step(
        "MachineHandle::logs",
        60,
        call!(m => logs(false, Some(50))),
        |_| None,
    )
    .await
    {
        let started = Instant::now();
        let line = first(lines, 30, |line| line.line.contains("nightly-log-line")).await;
        check(
            "MachineHandle::logs holds the command's line",
            line.is_ok(),
            &format!("{line:?}"),
            started,
        );
    }
    // A call of a guest service the machine does not have, by a method of the right form: NoSuchService, said
    // when the call is made or as the first thing of its answer.
    let started = Instant::now();
    let answered = tokio::time::timeout(
        Duration::from_secs(60),
        call!(m => call("nightly-no-such-service", "/nightly.NoSuch/Method", tokio_stream::iter(Vec::<Vec<u8>>::new()))),
    )
    .await;
    let said = match answered {
        Err(_) => Err("did not return within 60 s".to_owned()),
        Ok(Err(error)) => Ok(error),
        Ok(Ok(mut answers)) => {
            match tokio::time::timeout(Duration::from_secs(30), answers.next()).await {
                Ok(Some(Err(error))) => Ok(error),
                other => Err(format!(
                    "answered: {:?}",
                    other.map(|item| item.map(|chunk| chunk.map(|bytes| bytes.len())))
                )),
            }
        }
    };
    check(
        "MachineHandle::call of a service the machine does not have",
        matches!(&said, Ok(Error::Missing(Missing::NoSuchService { .. }))),
        &format!("{said:?}"),
        started,
    );
    let fs = call!(m => fs()).user("root");
    step(
        "Fs::mkdir",
        60,
        call!(fs => mkdir("/tmp/nightly", None)),
        |_| None,
    )
    .await;
    step("Fs::write", 60, call!(fs => write("/tmp/nightly/a.txt", tokio_stream::iter(vec![b"written by the sdk\n".to_vec()]), Some(0o644), None)), |e| (e.size != Bytes::new(19)).then(|| format!("{}", e.size))).await;
    if let Some(read) = step(
        "Fs::read",
        60,
        call!(fs => read("/tmp/nightly/a.txt", Some(Bytes::new(11)), None)),
        |_| None,
    )
    .await
    {
        let started = Instant::now();
        let mut read = read;
        let mut text = Vec::new();
        while let Ok(Some(Ok(item))) =
            tokio::time::timeout(Duration::from_secs(20), read.next()).await
        {
            match item {
                virtax::Read::Chunk(chunk) => text.extend(chunk),
                virtax::Read::End { .. } => break,
                _ => {}
            }
        }
        check(
            "Fs::read from an offset",
            text == b"the sdk\n",
            &format!("{:?}", String::from_utf8_lossy(&text)),
            started,
        );
    }
    step(
        "Fs::stat",
        60,
        call!(fs => stat("/tmp/nightly/a.txt")),
        |e| (e.size != Bytes::new(19)).then(|| format!("{e:?}")),
    )
    .await;
    step(
        "Fs::rename",
        60,
        call!(fs => rename("/tmp/nightly/a.txt", "/tmp/nightly/b.txt", false)),
        |e| (e.name != b"b.txt").then(|| String::from_utf8_lossy(&e.name).into_owned()),
    )
    .await;
    if let Some(list) = step("Fs::list", 60, call!(fs => list("/tmp/nightly")), |_| None).await {
        let names: Vec<_> = list
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .filter_map(Result::ok)
            .map(|e| String::from_utf8_lossy(&e.name).into_owned())
            .collect();
        check(
            "Fs::list holds the file",
            names == ["b.txt"],
            &format!("{names:?}"),
            Instant::now(),
        );
    }
    step(
        "Fs::realpath",
        60,
        call!(fs => realpath("/tmp/nightly/../nightly/b.txt")),
        |p| (p != b"/tmp/nightly/b.txt").then(|| String::from_utf8_lossy(p).into_owned()),
    )
    .await;
    step(
        "Fs::remove",
        60,
        call!(fs => remove("/tmp/nightly", true)),
        |_| None,
    )
    .await;

    // What it carries: environment, services, names, egress, devices, size.
    step(
        "MachineHandle::set_env",
        60,
        call!(m => set_env("SET_ONE", "1")),
        |_| None,
    )
    .await;
    step("MachineHandle::set_environment", 60, call!(m => set_environment(Environment::new().env("SET_ALL", "2").env("FROM_CREATE", "yes").env_from(store.id.clone()))), |_| None).await;
    match &guest {
        Some(guest) => {
            step(
                "MachineHandle::remove_service",
                60,
                call!(m => remove_service(guest)),
                |_| None,
            )
            .await;
            step(
                "MachineHandle::add_service",
                60,
                call!(m => add_service(UsesService::new(guest.clone()))),
                |_| None,
            )
            .await;
            step(
                "MachineHandle::set_services",
                60,
                call!(m => set_services([UsesService::new(guest.clone()).config("{}")])),
                |_| None,
            )
            .await;
        }
        None => {
            refused(
                "MachineHandle::add_service",
                call!(m => add_service(UsesService::new("nightly-no-such-service"))),
                any_refusal,
            )
            .await;
            refused(
                "MachineHandle::remove_service",
                call!(m => remove_service("nightly-no-such-service")),
                any_refusal,
            )
            .await;
            step(
                "MachineHandle::set_services",
                60,
                call!(m => set_services(Vec::<UsesService>::new())),
                |_| None,
            )
            .await;
        }
    }
    let name = format!("nightly-sdk-rs-{}", it.slug);
    step(
        "MachineHandle::names",
        60,
        call!(m => names("eth0", [name.clone()])),
        |x| (!format!("{x:?}").contains(&name)).then(|| "the name is not kept".to_owned()),
    )
    .await;
    step(
        "MachineHandle::egress",
        60,
        call!(m => egress("eth0", Egress::Everything)),
        |_| None,
    )
    .await;
    if let Some(spare) = step(
        "Disks::create (spare)",
        120,
        named!(call!(c => disks()).create(Bytes::gib(1)), "spare").wait(),
        |_| None,
    )
    .await
    {
        let plugged = step(
            "MachineHandle::add_block",
            120,
            call!(m => add_block(spare.id.clone())).mount_at("/spare"),
            |x| (!x.shape.blocks().any(|b| b.disk == spare.id)).then(|| "not plugged".to_owned()),
        )
        .await;
        if let Some(plugged) = plugged.as_ref().and_then(|x| {
            x.shape
                .blocks()
                .find(|b| b.disk == spare.id)
                .map(|b| b.name.clone())
        }) {
            step(
                "MachineHandle::unplug",
                120,
                call!(m => unplug(&plugged)),
                |x| {
                    x.shape
                        .blocks()
                        .any(|b| b.disk == spare.id)
                        .then(|| "still plugged".to_owned())
                },
            )
            .await;
        }
        step(
            "MachineHandle::plug",
            120,
            call!(m => plug(Block::new("spare", spare.id.clone()))),
            |x| (!x.shape.blocks().any(|b| b.name == "spare")).then(|| "not plugged".to_owned()),
        )
        .await;
        step(
            "MachineHandle::unplug (spare)",
            120,
            call!(m => unplug("spare")),
            |_| None,
        )
        .await;
        let _ = call!(c => disk(spare.id.clone())).remove().await;
    }
    if let Some(second) = step(
        "Networks::create (second)",
        60,
        named!(call!(c => networks()).create(), "net-2"),
        |_| None,
    )
    .await
    {
        let plugged = step(
            "MachineHandle::add_net",
            120,
            call!(m => add_net(second.id.clone())),
            |x| (!x.shape.nets().any(|n| n.network == second.id)).then(|| "not plugged".to_owned()),
        )
        .await;
        if let Some(net) = plugged.as_ref().and_then(|x| {
            x.shape
                .nets()
                .find(|n| n.network == second.id)
                .map(|n| n.name.clone())
        }) {
            let _ = m.unplug(&net).await;
        }
        step(
            "NetworkHandle::remove (second)",
            60,
            call!(call!(c => network(second.id.clone())) => remove()),
            |_| None,
        )
        .await;
    }
    step(
        "MachineHandle::resize",
        120,
        call!(m => resize()).cpus(2).memory(Bytes::gib(2)),
        |x| {
            (x.shape.cpus != 2 || x.shape.memory != Bytes::gib(2))
                .then(|| format!("{} {}", x.shape.cpus, x.shape.memory))
        },
    )
    .await;
    step(
        "MachineHandle::resize (down)",
        120,
        call!(m => resize()).cpus(1).memory(Bytes::gib(1)),
        |x| (x.shape.cpus != 1).then(|| format!("{}", x.shape.cpus)),
    )
    .await;
    step(
        "MachineHandle::add_cpus",
        120,
        call!(m => add_cpus(1)),
        |x| (x.shape.cpus != 2).then(|| format!("{}", x.shape.cpus)),
    )
    .await;
    step(
        "MachineHandle::add_memory",
        120,
        call!(m => add_memory(Bytes::gib(1))),
        |x| (x.shape.memory != Bytes::gib(2)).then(|| format!("{}", x.shape.memory)),
    )
    .await;

    // Its life: pause, resume, stop, start, hibernate, wake, a move and back.
    step(
        "MachineHandle::pause",
        120,
        call!(m => pause()).wait(),
        |a| arrived(a, Phase::Paused),
    )
    .await;
    step(
        "MachineHandle::resume",
        120,
        call!(m => resume()).wait(),
        |a| arrived(a, Phase::Running),
    )
    .await;
    step(
        "MachineHandle::stop",
        180,
        call!(m => stop()).grace(Duration::from_secs(10)).wait(),
        |a| arrived(a, Phase::Stopped),
    )
    .await;
    step(
        "MachineHandle::start",
        180,
        call!(m => start()).wait(),
        |a| arrived(a, Phase::Running),
    )
    .await;
    step(
        "MachineHandle::hibernate",
        240,
        call!(m => hibernate()).wait(),
        |a| arrived(a, Phase::Hibernated),
    )
    .await;
    step("MachineHandle::wake", 240, call!(m => wake()).wait(), |a| {
        arrived(a, Phase::Running)
    })
    .await;
    let before = m.get().await.ok().and_then(|x| x.on);
    let moving = {
        let m = m.clone();
        tokio::spawn(async move { call!(m => move_()).wait().await })
    };
    let started = Instant::now();
    // Followed once the move has begun: until then, and once it has ended, moving answers NotMoving.
    let mut followed = String::from("not followed");
    for _ in 0..50 {
        match tokio::time::timeout(Duration::from_secs(240), to_the_end(&m)).await {
            Ok(Ok(Some(step))) => {
                followed = format!("{step:?}");
                break;
            }
            Ok(Err(Error::Conflict(Conflict::NotMoving { .. }))) if moving.is_finished() => {
                followed = "ended before it could be followed (not-moving)".to_owned();
                break;
            }
            Ok(Err(Error::Conflict(Conflict::NotMoving { .. }))) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok(Ok(None)) => {
                followed = "the progress ended with no last step".to_owned();
                break;
            }
            Ok(Err(error)) => {
                followed = format!("{error:?}");
                break;
            }
            Err(_) => {
                followed = "did not end within 240 s".to_owned();
                break;
            }
        }
    }
    let moved = tokio::time::timeout(Duration::from_secs(240), moving).await;
    let after = m.get().await.ok().and_then(|x| x.on);
    check(
        "MachineHandle::move_",
        matches!(&moved, Ok(Ok(Ok(Arrival::Arrived(_))))) && after != before,
        &format!("from {before:?} to {after:?}: {moved:?}"),
        started,
    );
    check(
        "MachineHandle::moving follows the move to its end",
        followed == "Done" || followed.starts_with("ended before"),
        &followed,
        started,
    );
    let started = Instant::now();
    let back = tokio::time::timeout(
        Duration::from_secs(240),
        call!(m => back()).silent().into_future(),
    )
    .await;
    check(
        "MachineHandle::back",
        matches!(
            &back,
            Ok(Ok(_)) | Ok(Err(Error::Conflict(_) | Error::Invalid(_)))
        ),
        &format!("{back:?}"),
        started,
    );

    // A point of it, and a machine carried on from the point.
    if let Some(point) = step(
        "MachineHandle::capture",
        240,
        named!(call!(m => capture()), "point").wait(),
        |p| (!matches!(p.state, PointState::Ready)).then(|| format!("{:?}", p.state)),
    )
    .await
    {
        let points = call!(c => points());
        let handle = call!(c => point(point.id.clone()));
        step("PointHandle::ready", 120, call!(handle => ready()), |p| {
            (!matches!(p.state, PointState::Ready)).then(|| format!("{:?}", p.state))
        })
        .await;
        step("PointHandle::get", 60, call!(handle => get()), |p| {
            (p.of != id).then(|| p.of.to_string())
        })
        .await;
        step(
            "Points::get",
            60,
            call!(points => get(point.id.clone())),
            |p| (p.id != point.id).then(|| p.id.to_string()),
        )
        .await;
        step(
            "Points::list",
            60,
            call!(points => list()).of(id.clone()),
            |p| (!p.iter().any(|x| x.id == point.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "PointHandle::update",
            60,
            named!(call!(handle => update()), "point").tag("updated"),
            |p| (!p.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", p.tags)),
        )
        .await;
        let boot_copy = step(
            "PointHandle::boot_disk",
            240,
            call!(handle => boot_disk()),
            |d| (!matches!(d.state, DiskState::Ready)).then(|| format!("{:?}", d.state)),
        )
        .await;
        let data_copy = match call!(point => disk("data")) {
            Some(disk) => {
                step(
                    "DiskHandle::copy (the point's data disk)",
                    180,
                    named!(call!(c => disk(disk.clone())).copy(), "point-data").wait(),
                    |_| None,
                )
                .await
            }
            None => None,
        };
        if let (Some(boot_copy), Some(data_copy)) = (boot_copy, data_copy) {
            let from = step(
                "Machines::create_from_point",
                240,
                named!(
                    call!(machines => create_from_point(point.id.clone(), boot_copy.id.clone())),
                    "from-point"
                )
                .net(Net::new("eth0", network.id.clone()))
                .block(Block::new("data", data_copy.id.clone()).mount_at("/data"))
                .wait(),
                |a| arrived(a, Phase::Running),
            )
            .await;
            if let Some(from) = from {
                let carried = from.machine().id.clone();
                let one = c.machine(carried.clone());
                if let Ok(answer) = one
                    .exec(Exec::new(["cat", "/www/index.html"]), given(""))
                    .await
                {
                    let started = Instant::now();
                    let (output, _, _) = written(answer, 30, |_| false).await;
                    check(
                        "a machine from a point holds the point's files",
                        output.contains("nightly-tunnel"),
                        &output,
                        started,
                    );
                }
                let _ = one.stop().force().wait().await;
                step(
                    "MachineHandle::remove (from a point)",
                    120,
                    one.remove().disks(RemoveDisks::All),
                    |r| (r.removed != carried).then(|| r.removed.to_string()),
                )
                .await;
            }
        }
        step(
            "PointHandle::remove",
            120,
            call!(handle => remove()),
            |_| None,
        )
        .await;
    }
    Some(made)
}

async fn ingress(
    it: &Run,
    machine: &virtax::Machine,
    store: Option<&virtax::SecretStore>,
) -> Result<(), String> {
    let c = &it.client;
    let id = machine.id.clone();
    let ports = call!(c => ports());
    if let Some(port) = step(
        "PublicPorts::allocate",
        60,
        named!(
            call!(ports => allocate(it.range.clone(), PortProtocol::Tcp)),
            "port"
        )
        .to(virtax::Target::new(id.clone(), "eth0", 8080)),
        |p| (p.port == 0).then(|| format!("{p:?}")),
    )
    .await
    {
        let handle = call!(c => port(port.id.clone()));
        step(
            "PublicPorts::get",
            60,
            call!(ports => get(port.id.clone())),
            |p| (p.id != port.id).then(|| p.id.to_string()),
        )
        .await;
        step("PortHandle::get", 60, call!(handle => get()), |p| {
            (p.id != port.id).then(|| p.id.to_string())
        })
        .await;
        step(
            "PublicPorts::list",
            60,
            call!(ports => list()).label(label().0, label().1),
            |p| (!p.iter().any(|x| x.id == port.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "PortHandle::update",
            60,
            named!(call!(handle => update()), "port").tag("updated"),
            |p| (!p.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", p.tags)),
        )
        .await;
        step(
            "PortHandle::allow",
            60,
            call!(handle => allow(vec!["192.0.2.0/24".to_owned()])),
            |p| (!p.from.iter().any(|f| f == "192.0.2.0/24")).then(|| format!("{:?}", p.from)),
        )
        .await;
        step("PortHandle::point", 60, call!(handle => point(None)), |p| {
            p.to.is_some().then(|| format!("{:?}", p.to))
        })
        .await;
        step(
            "PortHandle::release",
            60,
            call!(handle => release()),
            |_| None,
        )
        .await;
    }
    let gateways = call!(c => gateways());
    if let Some(gateway) = step(
        "Gateways::create",
        60,
        named!(call!(gateways => create(it.range.clone())), "gateway").to(id.clone()),
        |g| g.host_key.key.is_empty().then(|| format!("{g:?}")),
    )
    .await
    {
        let handle = call!(c => gateway(gateway.id.clone()));
        step(
            "Gateways::get",
            60,
            call!(gateways => get(gateway.id.clone())),
            |g| (g.id != gateway.id).then(|| g.id.to_string()),
        )
        .await;
        step("GatewayHandle::get", 60, call!(handle => get()), |g| {
            (g.id != gateway.id).then(|| g.id.to_string())
        })
        .await;
        step(
            "Gateways::list",
            60,
            call!(gateways => list()).label(label().0, label().1),
            |g| (!g.iter().any(|x| x.id == gateway.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "GatewayHandle::update",
            60,
            named!(call!(handle => update()), "gateway").tag("updated"),
            |g| (!g.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", g.tags)),
        )
        .await;
        if let Some(key) = step(
            "GatewayHandle::authorize",
            60,
            named!(call!(handle => authorize(SSH_KEY)), "ssh-key").users(["root"]),
            |k| {
                k.fingerprint
                    .is_empty()
                    .then(|| "no fingerprint".to_owned())
            },
        )
        .await
        {
            step(
                "GatewayHandle::revoke",
                60,
                call!(handle => revoke(key.id.clone())),
                |_| None,
            )
            .await;
        }
        step(
            "GatewayHandle::allow",
            60,
            call!(handle => allow(vec!["192.0.2.0/24".to_owned()])),
            |g| (!g.from.iter().any(|f| f == "192.0.2.0/24")).then(|| format!("{:?}", g.from)),
        )
        .await;
        step(
            "GatewayHandle::point",
            60,
            call!(handle => point(None)),
            |g| g.to.is_some().then(|| format!("{:?}", g.to)),
        )
        .await;
        step(
            "GatewayHandle::remove",
            60,
            call!(handle => remove()),
            |_| None,
        )
        .await;
    }
    let zones = call!(c => zones());
    let domain = format!("nightly-{}-rs.sdk.invalid", it.slug);
    if let Some(zone) = step(
        "Zones::create",
        60,
        named!(call!(zones => create(domain.clone())), "zone"),
        |z| (z.domain.trim_end_matches('.') != domain).then(|| z.domain.clone()),
    )
    .await
    {
        let handle = call!(c => zone(zone.id.clone()));
        step(
            "Zones::get",
            60,
            call!(zones => get(zone.id.clone())),
            |z| (z.id != zone.id).then(|| z.id.to_string()),
        )
        .await;
        step("ZoneHandle::get", 60, call!(handle => get()), |z| {
            (z.id != zone.id).then(|| z.id.to_string())
        })
        .await;
        step(
            "Zones::list",
            60,
            call!(zones => list()).label(label().0, label().1),
            |z| (!z.iter().any(|x| x.id == zone.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "ZoneHandle::update",
            60,
            named!(call!(handle => update()), "zone").tag("updated"),
            |z| (!z.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", z.tags)),
        )
        .await;
        // A record's name is the whole name in DNS, in the zone: www.<the zone's domain>.
        let www = format!("www.{domain}");
        let same = |name: &str| name.trim_end_matches('.') == www;
        step(
            "ZoneHandle::set",
            60,
            call!(handle => set(www.clone(), RecordKind::A, ["192.0.2.7"]))
                .ttl(Duration::from_secs(60)),
            |z| {
                (!z.records
                    .iter()
                    .any(|r| same(&r.name) && r.values.iter().any(|v| v == "192.0.2.7")))
                .then(|| format!("{:?}", z.records))
            },
        )
        .await;
        step(
            "ZoneHandle::unset",
            60,
            call!(handle => unset(www.clone(), RecordKind::A)),
            |z| {
                z.records
                    .iter()
                    .any(|r| same(&r.name) && r.kind == RecordKind::A)
                    .then(|| "still set".to_owned())
            },
        )
        .await;
        step("ZoneHandle::remove", 60, call!(handle => remove()), |_| {
            None
        })
        .await;
    }
    let certificates = call!(c => certificates());
    let hostname = format!("nightly-{}-rs.{}", it.slug, it.zone);
    let issued = step(
        "Certificates::issue",
        60,
        named!(call!(certificates => issue([hostname.clone()])), "cert").issuer(it.issuer.clone()),
        |cert| (!cert.hostnames.contains(&hostname)).then(|| format!("{:?}", cert.hostnames)),
    )
    .await;
    if let Some(issued) = &issued {
        let handle = call!(c => certificate(issued.id.clone()));
        step(
            "CertificateHandle::ready",
            180,
            call!(handle => ready()),
            |cert| (cert.state != CertificateState::Issued).then(|| format!("{:?}", cert.state)),
        )
        .await;
        step(
            "Certificates::get",
            60,
            call!(certificates => get(issued.id.clone())),
            |cert| (cert.id != issued.id).then(|| cert.id.to_string()),
        )
        .await;
        step(
            "CertificateHandle::get",
            60,
            call!(handle => get()),
            |cert| (cert.id != issued.id).then(|| cert.id.to_string()),
        )
        .await;
        step(
            "Certificates::list",
            60,
            call!(certificates => list())
                .label(label().0, label().1)
                .issuer(it.issuer.clone())
                .covering(hostname.clone()),
            |l| (!l.iter().any(|x| x.id == issued.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "CertificateHandle::update",
            60,
            named!(call!(handle => update()), "cert").tag("updated"),
            |cert| (!cert.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", cert.tags)),
        )
        .await;
        step(
            "CertificateHandle::renew",
            180,
            call!(handle => renew()),
            |cert| (cert.id != issued.id).then(|| cert.id.to_string()),
        )
        .await;
    }
    let mut given = None;
    if let Some(store) = store {
        let secret = c.store(store.id.clone());
        let read = |name: &str| {
            std::fs::read(variable(name, "")).map_err(|error| format!("{name}: {error}"))
        };
        secret
            .set("CERT", read("NIGHTLY_CERT")?)
            .await
            .map_err(|error| format!("{error:?}"))?;
        secret
            .set("KEY", read("NIGHTLY_KEY")?)
            .await
            .map_err(|error| format!("{error:?}"))?;
        given = step("Certificates::given", 60, named!(call!(certificates => given(SecretRef::new(store.id.clone(), "CERT"), SecretRef::new(store.id.clone(), "KEY"))), "given"), |cert| cert.hostnames.is_empty().then(|| format!("{cert:?}"))).await;
    }
    let hosts = call!(c => hosts());
    let choice: CertificateChoice = issued.as_ref().map_or_else(
        || CertificateChoice::Issuer(it.issuer.clone().into()),
        |cert| cert.id.clone().into(),
    );
    if let Some(host) = step(
        "Hosts::create",
        60,
        named!(
            call!(hosts => create(hostname.clone(), virtax::HostTarget::new(id.clone(), 8080))),
            "host"
        )
        .certificate(choice),
        |h| (h.hostname != hostname).then(|| h.hostname.clone()),
    )
    .await
    {
        let handle = call!(c => host(host.id.clone()));
        step("HostHandle::ready", 180, call!(handle => ready()), |h| {
            (h.id != host.id).then(|| h.id.to_string())
        })
        .await;
        step(
            "Hosts::get",
            60,
            call!(hosts => get(host.id.clone())),
            |h| (h.id != host.id).then(|| h.id.to_string()),
        )
        .await;
        step("HostHandle::get", 60, call!(handle => get()), |h| {
            (h.id != host.id).then(|| h.id.to_string())
        })
        .await;
        step(
            "Hosts::list",
            60,
            call!(hosts => list())
                .label(label().0, label().1)
                .machine(id.clone()),
            |l| (!l.iter().any(|x| x.id == host.id)).then(|| "not listed".to_owned()),
        )
        .await;
        step(
            "HostHandle::update",
            60,
            named!(call!(handle => update()), "host").tag("updated"),
            |h| (!h.tags.iter().any(|t| t == "updated")).then(|| format!("{:?}", h.tags)),
        )
        .await;
        step(
            "HostHandle::allow",
            60,
            call!(handle => allow(vec!["192.0.2.0/24".to_owned()])),
            |h| (!h.from.iter().any(|f| f == "192.0.2.0/24")).then(|| format!("{:?}", h.from)),
        )
        .await;
        step(
            "HostHandle::proxy_protocol",
            60,
            call!(handle => proxy_protocol(true)),
            |h| (h.proxy_protocol != Some(true)).then(|| format!("{:?}", h.proxy_protocol)),
        )
        .await;
        step(
            "HostHandle::certify",
            60,
            call!(handle => certify(CertificateChoice::Issuer(it.issuer.clone().into()))),
            |h| (h.id != host.id).then(|| h.id.to_string()),
        )
        .await;
        step("HostHandle::point", 60, call!(handle => point(None)), |h| {
            h.to.is_some().then(|| format!("{:?}", h.to))
        })
        .await;
        step("HostHandle::remove", 60, call!(handle => remove()), |_| {
            None
        })
        .await;
    }
    if let Some(issued) = issued {
        step(
            "CertificateHandle::remove",
            60,
            call!(call!(c => certificate(issued.id.clone())) => remove()),
            |_| None,
        )
        .await;
    }
    if let Some(given) = given {
        step(
            "CertificateHandle::remove (given)",
            60,
            c.certificate(given.id.clone()).remove(),
            |_| None,
        )
        .await;
    }
    Ok(())
}

async fn removal(
    it: &Run,
    machine: Option<virtax::Machine>,
    data: Option<virtax::Disk>,
    network: Option<virtax::Network>,
    store: Option<virtax::SecretStore>,
) -> Result<(), String> {
    let c = &it.client;
    if let Some(machine) = machine {
        let m = c.machine(machine.id.clone());
        step("Stop::wait", 120, call!(m => stop()).force().wait(), |a| {
            arrived(a, Phase::Stopped)
        })
        .await;
        step(
            "MachineHandle::remove",
            120,
            call!(m => remove()).disks(RemoveDisks::Boot),
            |r| (r.removed != machine.id).then(|| r.removed.to_string()),
        )
        .await;
    }
    if let Some(data) = data {
        step(
            "DiskHandle::remove",
            120,
            call!(c => disk(data.id.clone())).remove(),
            |_| None,
        )
        .await;
    }
    if let Some(network) = network {
        step(
            "NetworkHandle::remove",
            120,
            call!(c => network(network.id.clone())).remove(),
            |_| None,
        )
        .await;
    }
    if let Some(store) = store {
        step(
            "StoreHandle::remove_store",
            60,
            call!(call!(c => store(store.id.clone())) => remove_store()),
            |_| None,
        )
        .await;
    }
    Ok(())
}
