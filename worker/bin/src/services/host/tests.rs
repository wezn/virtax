use std::sync::Mutex;

use super::*;

const SERVE: &str = r#"#!/bin/sh
env > "$OUT/env.$$"
pwd > "$OUT/pwd.$$"
id -u > "$OUT/uid.$$"
id -G > "$OUT/groups.$$"
printf '%s\n' "$@" > "$OUT/.args.$$"
mv "$OUT/.args.$$" "$OUT/args.$$"
if [ -n "$END" ]; then exit 3; fi
if [ -n "$STUBBORN" ]; then trap '' TERM; fi
exec sleep 600
"#;

/// A registry whose tag can move and whose pulls can fail, counting them.
#[derive(Clone)]
struct Fake {
    digest: Arc<Mutex<String>>,
    pull_fails: Arc<std::sync::atomic::AtomicBool>,
    pulls: Arc<std::sync::atomic::AtomicUsize>,
}

impl Default for Fake {
    fn default() -> Self {
        Self {
            digest: Arc::new(Mutex::new("sha256:abc1".to_owned())),
            pull_fails: Arc::default(),
            pulls: Arc::default(),
        }
    }
}

impl Fetch for Fake {
    fn resolve(&self, _: &str) -> anyhow::Result<String> {
        Ok(self.digest.lock().unwrap().clone())
    }

    fn unpack(&self, _: &str, _: &str, into: &Path) -> anyhow::Result<Says> {
        if self.pull_fails.load(std::sync::atomic::Ordering::SeqCst) {
            bail!("the registry is down");
        }
        self.pulls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        fs::create_dir_all(into.join("bin"))?;
        fs::write(into.join("bin/serve"), SERVE)?;
        fs::set_permissions(into.join("bin/serve"), fs::Permissions::from_mode(0o755))?;
        Ok(Says {
            command: vec!["/bin/serve".to_owned()],
            args: vec!["--from-the-image".to_owned()],
        })
    }
}

type Secrets = Arc<Mutex<BTreeMap<(String, String), Vec<u8>>>>;

struct Trial {
    place: tempfile::TempDir,
    out: PathBuf,
    secrets: Secrets,
    fake: Fake,
}

impl Trial {
    fn new() -> Self {
        let place = tempfile::tempdir().unwrap();
        let out = place.path().join("out");
        fs::create_dir_all(&out).unwrap();
        Self {
            place,
            out,
            secrets: Secrets::default(),
            fake: Fake::default(),
        }
    }

    fn hosts(&self) -> Arc<Hosts> {
        self.hosts_as(Arc::new(Unchanged))
    }

    fn hosts_as(&self, users: Arc<dyn Users>) -> Arc<Hosts> {
        let secrets = Arc::clone(&self.secrets);
        Arc::new(Hosts {
            root: self.place.path().join("host"),
            pids: self.place.path().join("pids"),
            fetch: Arc::new(self.fake.clone()),
            users,
            secret: Arc::new(move |store, name| {
                secrets
                    .lock()
                    .unwrap()
                    .get(&(store.to_owned(), name.to_owned()))
                    .cloned()
            }),
            answering: None,
        })
    }

    fn service(&self, more: &str) -> HostService {
        self.service_at("127.0.0.1", more)
    }

    fn service_at(&self, at: &str, more: &str) -> HostService {
        toml::from_str(&format!(
            r#"
            name = "echo"
            at = "{at}"
            image = "registry.test/echo:1"
            args = ["--own"]
            config = {{ greeting = "hi" }}
            variables = {{ OUT = "{}", TOKEN = {{ store = "st", name = "tok" }} {more} }}
            "#,
            self.out.display()
        ))
        .unwrap()
    }

    fn started(&self, what: &str) -> Vec<String> {
        let mut found: Vec<String> = fs::read_dir(&self.out)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(&format!("{what}.")))
            .collect();
        found.sort();
        found
            .iter()
            .map(|name| fs::read_to_string(self.out.join(name)).unwrap())
            .collect()
    }

    async fn until_started(&self, times: usize) -> Vec<String> {
        for _ in 0..1000 {
            let started = self.started("args");
            if started.len() >= times {
                return started;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the host service is never started {times} times");
    }

    fn pid(&self) -> Option<u32> {
        found(&self.place.path().join("pids/echo")).map(|(pid, _)| pid)
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        if let Some(pid) = self.pid() {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
}

#[tokio::test]
async fn a_host_service_starts_with_its_arguments_then_the_workers_and_its_variables() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s3cret".to_vec());
    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    let started = trial.until_started(1).await;
    let directory = trial.place.path().join("host/echo");
    assert_eq!(
        started[0].lines().collect::<Vec<_>>(),
        [
            "--own".to_owned(),
            "--listen=127.0.0.1".to_owned(),
            format!("--config={}", directory.join("config.json").display()),
            format!("--worker={}", directory.join("worker.sock").display()),
        ]
    );
    let env = &trial.started("env")[0];
    assert!(env.lines().any(|line| line == "TOKEN=s3cret"), "{env}");
    assert!(env.lines().any(|line| line.starts_with("PATH=")), "{env}");
    assert_eq!(
        trial.started("pwd")[0].trim(),
        directory.join("files").display().to_string()
    );
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.join("config.json")).unwrap()).unwrap();
    assert_eq!(config, serde_json::json!({ "greeting": "hi" }));
    stop.cancel();
}

#[tokio::test]
async fn a_host_service_whose_secret_does_not_exist_starts_once_it_does() {
    let trial = Trial::new();
    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(trial.started("args").is_empty());
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"late".to_vec());
    trial.until_started(1).await;
    stop.cancel();
}

#[tokio::test]
async fn a_host_service_that_ends_is_started_again() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let stop = CancellationToken::new();
    trial
        .hosts()
        .keep(&[trial.service(r#", END = "yes""#)], &stop);
    trial.until_started(2).await;
    stop.cancel();
}

#[tokio::test]
async fn a_restarted_worker_finds_its_host_service_running_and_starts_no_other() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let first = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &first);
    trial.until_started(1).await;
    let pid = trial.pid().unwrap();
    first.cancel();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(trial.started("args").len(), 1);
    assert_eq!(trial.pid(), Some(pid));
    again.cancel();
}

impl Trial {
    fn secret(&self, value: &[u8]) {
        self.secrets
            .lock()
            .unwrap()
            .insert(("st".to_owned(), "tok".to_owned()), value.to_vec());
    }

    /// A copy started by one worker, which then stops as a worker restarting
    /// does: its copy runs on.
    async fn started_by_a_worker_before(&self, service: &HostService) -> u32 {
        let first = CancellationToken::new();
        self.hosts().keep(std::slice::from_ref(service), &first);
        self.until_started(1).await;
        let pid = self.pid().unwrap();
        first.cancel();
        pid
    }

    fn directory(&self) -> PathBuf {
        self.place.path().join("host/echo")
    }
}

/// Whether `pid` still runs, a zombie of the test's own not counted.
fn runs(pid: u32) -> bool {
    stat(pid).is_some_and(|stat| !matches!(stat.state, 'Z' | 'X'))
}

async fn until_ended(pid: u32) {
    for _ in 0..500 {
        if !runs(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the copy {pid} never ends");
}

#[tokio::test]
async fn a_restarted_worker_replaces_a_copy_whose_config_changed() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;

    let mut changed = trial.service("");
    changed.config = Some(serde_json::json!({ "greeting": "hello" }));
    let again = CancellationToken::new();
    trial.hosts().keep(&[changed], &again);
    trial.until_started(2).await;
    until_ended(old).await;
    let new = trial.pid().unwrap();
    assert_ne!(new, old);
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(trial.directory().join("config.json")).unwrap()).unwrap();
    assert_eq!(config, serde_json::json!({ "greeting": "hello" }));
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_replaces_a_copy_whose_secret_changed_and_keeps_no_value() {
    let trial = Trial::new();
    trial.secret(b"first-value");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    let record = fs::read_to_string(trial.place.path().join("pids/.started/echo")).unwrap();
    assert!(!record.contains("first-value"), "{record}");
    assert!(record.contains(r#""store":"st","name":"tok""#), "{record}");

    trial.secret(b"second-value");
    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    trial.until_started(2).await;
    until_ended(old).await;
    assert!(
        trial.started("env")[1]
            .lines()
            .any(|line| line == "TOKEN=second-value")
    );
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_that_cannot_read_a_secret_yet_keeps_the_copy_until_it_can() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial.secrets.lock().unwrap().clear();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(trial.pid(), Some(old));
    trial.secret(b"s");
    tokio::time::sleep(RECHECK + Duration::from_secs(2)).await;
    assert_eq!(trial.pid(), Some(old));
    assert_eq!(trial.started("args").len(), 1);
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_ends_a_service_no_longer_listed_and_removes_its_directory() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    assert!(trial.directory().is_dir());

    let again = CancellationToken::new();
    trial.hosts().keep(&[], &again);
    until_ended(old).await;
    for _ in 0..100 {
        if !trial.directory().exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!trial.directory().exists());
    assert!(!trial.place.path().join("pids/echo").exists());
    assert!(!trial.place.path().join("pids/.started/echo").exists());
    assert_eq!(trial.started("args").len(), 1);
    again.cancel();
}

#[tokio::test]
async fn a_copy_that_does_not_end_when_asked_is_killed_after_the_patience() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial
        .started_by_a_worker_before(&trial.service(r#", STUBBORN = "yes""#))
        .await;

    let since = Instant::now();
    let again = CancellationToken::new();
    trial.hosts().keep(&[], &again);
    tokio::time::sleep(PATIENCE / 2).await;
    assert!(
        runs(old),
        "it ignores the signal, so it runs until the patience is over"
    );
    until_ended(old).await;
    assert!(since.elapsed() >= PATIENCE);
    again.cancel();
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[tokio::test]
async fn what_a_copy_was_started_with_is_open_to_the_worker_alone() {
    let trial = Trial::new();
    trial.secret(b"s");
    let pids = trial.place.path().join("pids");
    fs::create_dir_all(pids.join(".started")).unwrap();
    fs::set_permissions(&pids, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(pids.join(".started"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(pids.join(".started/echo"), "{}").unwrap();
    fs::set_permissions(
        pids.join(".started/echo"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    assert_eq!(mode(&pids), 0o700);
    assert_eq!(mode(&pids.join(".started")), 0o700);
    assert_eq!(mode(&pids.join(".started/echo")), 0o600);
    assert_eq!(mode(&pids.join("echo")), 0o600);
    assert_eq!(mode(&pids.join(".key")), 0o600);
    stop.cancel();
}

#[tokio::test]
async fn a_copy_compared_again_later_and_found_to_differ_is_replaced() {
    let trial = Trial::new();
    trial.secret(b"first");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial.secrets.lock().unwrap().clear();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(trial.pid(), Some(old), "kept while it cannot be compared");
    trial.secret(b"second");
    trial.until_started(2).await;
    until_ended(old).await;
    assert_ne!(trial.pid(), Some(old));
    assert!(
        trial.started("env")[1]
            .lines()
            .any(|line| line == "TOKEN=second")
    );
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_replaces_a_copy_whose_tag_moved() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    trial.until_started(2).await;
    until_ended(old).await;
    assert_eq!(
        trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        fs::read_to_string(trial.directory().join("digest")).unwrap(),
        "sha256:abc2"
    );
    again.cancel();
}

#[tokio::test]
async fn a_copy_whose_new_image_cannot_be_pulled_runs_on_until_it_can() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();
    trial
        .fake
        .pull_fails
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        runs(old),
        "the old copy is not ended for a new one that cannot start"
    );
    assert_eq!(trial.pid(), Some(old));
    assert_eq!(trial.started("args").len(), 1);

    trial
        .fake
        .pull_fails
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial.until_started(2).await;
    until_ended(old).await;
    again.cancel();
}

#[test]
fn the_keyed_digest_is_hmac_sha256() {
    assert_eq!(
        hex(&keyed(
            b"key",
            b"The quick brown fox jumps over the lazy dog"
        )),
        "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
    );
}

#[test]
fn a_program_is_always_taken_inside_the_services_files() {
    let files = Path::new("/keep/host/echo/files");
    assert_eq!(inside(files, "/bin/serve"), files.join("bin/serve"));
    assert_eq!(inside(files, "bin/serve"), files.join("bin/serve"));
    assert_eq!(inside(files, "../../etc/evil"), files.join("etc/evil"));
}

const NOBODY: u32 = 65534;

struct Nobody;

impl Users for Nobody {
    fn user(&self, _: &str) -> anyhow::Result<Option<(u32, u32)>> {
        Ok(Some((NOBODY, NOBODY)))
    }
}

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_host_service_runs_as_its_own_user_and_in_no_other_group() {
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&fs::metadata("/proc/self").unwrap()),
        0,
        "the test starts a process as another user, so it runs as root"
    );
    let trial = Trial::new();
    fs::set_permissions(trial.place.path(), fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&trial.out, fs::Permissions::from_mode(0o777)).unwrap();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let stop = CancellationToken::new();
    trial
        .hosts_as(Arc::new(Nobody))
        .keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    assert_eq!(trial.started("uid")[0].trim(), NOBODY.to_string());
    assert_eq!(trial.started("groups")[0].trim(), NOBODY.to_string());
    let directory = trial.place.path().join("host/echo");
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&fs::metadata(directory.join("files")).unwrap()),
        NOBODY
    );
    assert_eq!(capability(&directory.join("files/bin/serve")), low_ports());
    stop.cancel();
}

#[tokio::test]
async fn a_host_service_whose_address_is_not_on_the_worker_waits_and_is_not_started() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let stop = CancellationToken::new();
    trial
        .hosts()
        .keep(&[trial.service_at("192.0.2.250", "")], &stop);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(trial.started("args").is_empty());
    assert_eq!(trial.pid(), None);
    let error = on_this_worker(&trial.service_at("192.0.2.250", "")).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("192.0.2.250 is not on this worker"),
        "{error}"
    );
    on_this_worker(&trial.service("")).unwrap();
    stop.cancel();
}

fn capability(program: &Path) -> Vec<u8> {
    let path = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(program.as_os_str()))
        .unwrap();
    let mut value = vec![0u8; 64];
    // SAFETY: the path and the name are NUL-terminated and live across the call,
    // and the buffer is live and as long as the length given.
    let read = unsafe {
        libc::getxattr(
            path.as_ptr(),
            c"security.capability".as_ptr(),
            value.as_mut_ptr().cast(),
            value.len(),
        )
    };
    value.truncate(usize::try_from(read).unwrap_or(0));
    value
}

#[test]
fn a_program_that_leads_outside_the_services_files_gets_no_capability() {
    let place = tempfile::tempdir().unwrap();
    let files = place.path().join("files");
    fs::create_dir_all(files.join("bin")).unwrap();
    std::os::unix::fs::symlink("/usr/bin/true", files.join("bin/away")).unwrap();
    let refused = may_listen_on_low_ports(&files, &files.join("bin/away")).unwrap_err();
    assert!(refused.to_string().contains("leads outside"), "{refused}");
    assert!(capability(Path::new("/usr/bin/true")).is_empty());
}

#[test]
fn the_capability_is_cap_net_bind_service_alone_permitted_and_effective() {
    assert_eq!(
        low_ports(),
        [1, 0, 0, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    );
}
