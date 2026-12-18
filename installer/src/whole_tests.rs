//! The installer keeps what it writes whole: its state is made once and
//! refused when it is not whole, a host's files are written aside and synced
//! before they are put in place, and the record of what is installed carries
//! what each installed file must be. No test prints a key.

use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

use rcgen::KeyPair;
use tempfile::TempDir;

use crate::failure::{Failure, Lack};
use crate::spec::ClusterSpec;
use crate::state::{ClusterState, Disk, Steps, private_file, write_whole};
use crate::up::{
    CONFIGURATIONS, Identity, asking, certificate_body, identity_script, judge, parse_probe_output,
};

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");

fn install_node_function(name: &str) -> &'static str {
    let start = INSTALL_NODE
        .find(&format!("\n{name}() {{"))
        .unwrap_or_else(|| panic!("install-node.sh has {name}"))
        + 1;
    let end = start
        + INSTALL_NODE[start..]
            .find("\n}\n")
            .unwrap_or_else(|| panic!("{name} ends"))
        + 3;
    &INSTALL_NODE[start..end]
}

/// Every file under `dir`: its bytes, mode and time of change, compared
/// without ever being printed.
fn files(dir: &Path) -> BTreeMap<PathBuf, (Vec<u8>, u32, i64, i64)> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("the state reads") {
        let entry = entry.expect("an entry");
        let meta = entry.metadata().expect("its metadata");
        found.insert(
            entry.path(),
            (
                std::fs::read(entry.path()).unwrap_or_default(),
                meta.mode(),
                meta.mtime(),
                meta.mtime_nsec(),
            ),
        );
    }
    found
}

fn whole_state() -> (TempDir, PathBuf) {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    ClusterState::load_or_init(&dir, true).expect("a state is made");
    (parent, dir)
}

fn refusal(dir: &Path, need_default_ca: bool) -> Vec<Lack> {
    match ClusterState::load_or_init(dir, need_default_ca) {
        Ok(_) => panic!("a state that is not whole is taken"),
        Err(error) => match error.downcast::<Failure>() {
            Ok(Failure::StateNotWhole { state, lacks }) => {
                assert_eq!(state, dir);
                lacks
            }
            Ok(other) => panic!("refused otherwise: {}", other.reason()),
            Err(error) => panic!("failed otherwise: {error:#}"),
        },
    }
}

#[test]
fn an_empty_sealing_key_is_refused_and_no_file_of_the_state_is_touched() {
    let (_parent, dir) = whole_state();
    std::fs::write(dir.join("kek"), b"").expect("the sealing key is emptied");
    let before = files(&dir);
    assert_eq!(refusal(&dir, true), vec![Lack::SealingKey]);
    assert!(
        files(&dir) == before,
        "no file of the state is written, made or removed"
    );
    let failure = Failure::StateNotWhole {
        state: dir.clone(),
        lacks: vec![Lack::SealingKey],
    };
    assert_eq!(
        failure.problem(false),
        format!(
            "error: the installer's state lacks something it made for this cluster\n  state: {}\n  lacks: sealing-key\n",
            dir.display()
        )
    );
    assert_eq!(failure.exit(), 3);
}

#[test]
fn a_sealing_key_that_is_not_64_hex_characters_is_refused() {
    let (_parent, dir) = whole_state();
    std::fs::write(dir.join("kek"), b"not a key\n").expect("the sealing key is spoiled");
    assert_eq!(refusal(&dir, true), vec![Lack::SealingKey]);
}

#[test]
fn a_missing_node_key_is_refused() {
    let (_parent, dir) = whole_state();
    std::fs::remove_file(dir.join("node-key")).expect("the node key goes");
    let before = files(&dir);
    assert_eq!(refusal(&dir, true), vec![Lack::NodeKey]);
    assert!(files(&dir) == before, "nothing is made anew");
    assert!(!dir.join("node-key").exists());
}

#[test]
fn one_of_the_authority_s_pair_alone_is_refused_when_the_cluster_needs_it() {
    let (_parent, dir) = whole_state();
    std::fs::remove_file(dir.join("ca-key.pem")).expect("the authority's key goes");
    let before = files(&dir);
    assert_eq!(refusal(&dir, true), vec![Lack::Authority]);
    assert!(files(&dir) == before, "no new authority is made");
    assert!(
        ClusterState::load_or_init(&dir, false).is_ok(),
        "a cluster with issuers of its own does not need it"
    );
}

#[test]
fn a_certificate_and_a_key_that_do_not_belong_together_are_refused() {
    let (_parent, dir) = whole_state();
    let other = KeyPair::generate().expect("another key");
    std::fs::write(dir.join("ca-key.pem"), other.serialize_pem()).expect("another key is put");
    assert_eq!(refusal(&dir, true), vec![Lack::Authority]);
}

#[test]
fn everything_a_state_lacks_is_named_at_once() {
    let (_parent, dir) = whole_state();
    std::fs::write(dir.join("kek"), b"").expect("emptied");
    std::fs::remove_file(dir.join("node-key")).expect("gone");
    std::fs::remove_file(dir.join("ca.pem")).expect("gone");
    assert_eq!(
        refusal(&dir, true),
        vec![Lack::SealingKey, Lack::NodeKey, Lack::Authority]
    );
}

#[test]
fn the_authority_is_made_only_when_neither_of_its_files_is_there_and_the_cluster_first_needs_it() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    let first = ClusterState::load_or_init(&dir, false).expect("a state without an authority");
    assert!(!dir.join("ca.pem").exists() && !dir.join("ca-key.pem").exists());
    let second = ClusterState::load_or_init(&dir, true).expect("the authority is made");
    assert!(second.ca_cert_pem.is_some() && second.ca_key_pem.is_some());
    assert!(first.kek == second.kek && first.node_key == second.node_key);
    for name in ["ca.pem", "ca-key.pem"] {
        let mode = std::fs::metadata(dir.join(name))
            .expect("made")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{name}");
    }
    let third = ClusterState::load_or_init(&dir, true).expect("the same state");
    assert!(
        third.ca_cert_pem == second.ca_cert_pem,
        "the authority is made once"
    );
}

#[test]
fn a_state_made_by_the_build_before_reads_as_whole() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    std::fs::create_dir(&dir).expect("a state directory");
    let pair = KeyPair::generate().expect("a key");
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let certificate = params.self_signed(&pair).expect("a certificate");
    std::fs::write(dir.join("kek"), format!("{}\n", "a1".repeat(32))).expect("written");
    std::fs::write(dir.join("node-key"), format!("{}\n", "b2".repeat(32))).expect("written");
    std::fs::write(dir.join("ca.pem"), certificate.pem()).expect("written");
    std::fs::write(dir.join("ca-key.pem"), pair.serialize_pem()).expect("written");
    std::fs::write(dir.join("api-key"), "vx_key\n").expect("written");
    let state = ClusterState::load_or_init(&dir, true).expect("whole");
    assert!(state.kek == "a1".repeat(32) && state.node_key == "b2".repeat(32));
    assert!(state.ca_cert_pem.as_deref() == Some(certificate.pem().as_str()));
    assert!(state.api_key.as_deref() == Some("vx_key"));
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    CreateDir(PathBuf),
    CreateFile(PathBuf),
    SyncFile(PathBuf),
    SyncDir(PathBuf),
    Rename(PathBuf, PathBuf),
}

/// The disk's steps, recorded, and refused from the `cut`-th on, as a run
/// cut there would leave them.
struct Recorded {
    steps: Mutex<Vec<Step>>,
    cut: Option<usize>,
}

impl Recorded {
    fn new(cut: Option<usize>) -> Self {
        Self {
            steps: Mutex::new(Vec::new()),
            cut,
        }
    }

    fn take(&self, step: Step) -> io::Result<()> {
        let mut steps = self.steps.lock().unwrap();
        if self.cut.is_some_and(|cut| steps.len() >= cut) {
            return Err(io::Error::other("the run is cut here"));
        }
        steps.push(step);
        Ok(())
    }
}

impl Steps for Recorded {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.take(Step::CreateDir(path.to_owned()))?;
        Disk.create_dir(path)
    }

    fn create_file(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.take(Step::CreateFile(path.to_owned()))?;
        Disk.create_file(path, bytes)
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        self.take(Step::SyncFile(path.to_owned()))?;
        Disk.sync_file(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.take(Step::SyncDir(path.to_owned()))?;
        Disk.sync_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.take(Step::Rename(from.to_owned(), to.to_owned()))?;
        Disk.rename(from, to)
    }
}

#[test]
fn an_empty_state_directory_is_made_whole_aside_and_put_in_place_as_one() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    std::fs::create_dir(&dir).expect("an empty state directory");
    let recorded = Recorded::new(None);
    let state = ClusterState::load_or_make(&dir, true, &recorded).expect("made");
    let steps = recorded.steps.lock().unwrap().clone();
    let Step::CreateDir(making) = &steps[0] else {
        panic!("the state is made aside first: {steps:?}");
    };
    assert_eq!(making.parent(), Some(parent.path()));
    assert_eq!(
        steps[1..],
        [
            Step::CreateFile(making.join("kek")),
            Step::SyncFile(making.join("kek")),
            Step::CreateFile(making.join("node-key")),
            Step::SyncFile(making.join("node-key")),
            Step::CreateFile(making.join("ca-key.pem")),
            Step::SyncFile(making.join("ca-key.pem")),
            Step::CreateFile(making.join("ca.pem")),
            Step::SyncFile(making.join("ca.pem")),
            Step::SyncDir(making.clone()),
            Step::Rename(making.clone(), dir.clone()),
            Step::SyncDir(parent.path().to_owned()),
        ]
    );
    let mode = |path: &Path| std::fs::metadata(path).expect("there").permissions().mode() & 0o777;
    assert_eq!(mode(&dir), 0o700);
    for name in ["kek", "node-key", "ca.pem", "ca-key.pem"] {
        assert_eq!(mode(&dir.join(name)), 0o600, "{name}");
    }
    let again = ClusterState::load_or_init(&dir, true).expect("whole");
    assert!(again.kek == state.kek && again.node_key == state.node_key);
}

#[test]
fn a_run_cut_after_any_step_of_the_making_leaves_nothing_that_reads_as_a_state() {
    let total = {
        let parent = TempDir::new().expect("a directory");
        let recorded = Recorded::new(None);
        ClusterState::load_or_make(&parent.path().join("state"), true, &recorded).expect("made");
        recorded.steps.lock().unwrap().len()
    };
    for cut in 0..total {
        let parent = TempDir::new().expect("a directory");
        let dir = parent.path().join("state");
        let cut_short = ClusterState::load_or_make(&dir, true, &Recorded::new(Some(cut)));
        assert!(cut_short.is_err(), "the run is cut after {cut} steps");
        assert_eq!(
            makings(parent.path()),
            Vec::<String>::new(),
            "a run that fails after {cut} steps leaves no making with keys"
        );
        let empty = std::fs::read_dir(&dir).map(|mut entries| entries.next().is_none());
        match empty {
            Err(_) | Ok(true) => {}
            Ok(false) => assert!(
                ClusterState::load_or_init(&dir, true).is_ok(),
                "a state left by a run cut after {cut} steps is whole"
            ),
        }
        let state = ClusterState::load_or_init(&dir, true);
        assert!(
            state.is_ok(),
            "the next run after a cut at {cut} has a whole state"
        );
        let left = makings(parent.path());
        assert!(left.is_empty(), "nothing of a cut making is left: {left:?}");
    }
}

fn makings(parent: &Path) -> Vec<String> {
    std::fs::read_dir(parent)
        .expect("the parent reads")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".making-"))
        .collect()
}

/// Stand-in programs that write down how they were called and then do what
/// the real one does.
fn logging(bin: &Path, log: &Path, names: &[&str]) {
    for name in names {
        let real = Command::new("sh")
            .arg("-c")
            .arg(format!("command -v {name}"))
            .output()
            .expect("sh runs");
        let real = String::from_utf8_lossy(&real.stdout).trim().to_owned();
        assert!(!real.is_empty(), "{name} is on this machine");
        crate::stubs::executable(
            &bin.join(name),
            &format!(
                "#!/bin/sh\necho \"{name} $*\" >> {}\nexec {real} \"$@\"\n",
                log.display()
            ),
        );
    }
}

fn path_with(bin: &Path) -> String {
    format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    )
}

#[test]
fn the_node_writer_syncs_the_file_before_it_is_put_in_place_and_the_directory_after() {
    let dir = TempDir::new().expect("a directory");
    let (bin, log) = (dir.path().join("bin"), dir.path().join("log"));
    std::fs::create_dir(&bin).expect("a bin");
    logging(&bin, &log, &["sync", "mv"]);
    let dest = dir.path().join("etc").join("worker.toml");
    let command = crate::ssh::write_root_file_command(&dest.display().to_string(), "0600");
    let command = command.strip_prefix("sudo ").expect("run as root");
    let run = |text: &[u8]| {
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(command)
            .env("PATH", path_with(&bin))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("sh runs");
        use std::io::Write as _;
        child.stdin.take().unwrap().write_all(text).unwrap();
        let output = child.wait_with_output().expect("it ends");
        assert!(output.status.success());
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    };
    assert_eq!(run(b"a = 1\n"), "changed");
    let calls: Vec<String> = std::fs::read_to_string(&log)
        .expect("logged")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(calls.len(), 3, "{calls:?}");
    let aside = calls[0]
        .strip_prefix("sync ")
        .expect("the file aside is synced first");
    assert!(aside.starts_with(&format!("{}.", dest.display())));
    assert_eq!(calls[1], format!("mv -f {aside} {}", dest.display()));
    assert_eq!(
        calls[2],
        format!("sync {}", dest.parent().unwrap().display())
    );
    assert_eq!(std::fs::read(&dest).unwrap(), b"a = 1\n");
    assert_eq!(
        std::fs::metadata(&dest).unwrap().permissions().mode() & 0o777,
        0o600
    );
    std::fs::remove_file(&log).unwrap();
    assert_eq!(run(b"a = 1\n"), "unchanged");
    assert!(!log.exists(), "a file that is already so is left alone");
}

#[test]
fn the_script_syncs_each_file_before_it_is_put_in_place_and_its_directory_after() {
    let dir = TempDir::new().expect("a directory");
    let (bin, log) = (dir.path().join("bin"), dir.path().join("log"));
    std::fs::create_dir(&bin).expect("a bin");
    logging(&bin, &log, &["install", "sync", "mv"]);
    let src = dir.path().join("virtax-worker");
    std::fs::write(&src, b"program").unwrap();
    let dest = dir.path().join("usr").join("virtax-worker");
    std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\n{}\nput_whole \"$1\" \"$2\" 0755\n",
            install_node_function("put_whole")
        ))
        .arg("bash")
        .arg(&src)
        .arg(&dest)
        .env("PATH", path_with(&bin))
        .output()
        .expect("bash runs");
    assert!(output.status.success());
    let calls: Vec<String> = std::fs::read_to_string(&log)
        .expect("logged")
        .lines()
        .map(str::to_owned)
        .collect();
    let (src, dest) = (src.display(), dest.display());
    assert_eq!(
        calls,
        [
            format!("install -m 0755 {src} {dest}.new"),
            format!("sync {dest}.new"),
            format!("mv -f {dest}.new {dest}"),
            format!(
                "sync {}",
                Path::new(&dest.to_string()).parent().unwrap().display()
            ),
        ]
    );
}

#[test]
fn the_record_of_what_is_installed_is_written_last_after_every_file_it_names() {
    for bundle in ["install_server_bundle", "install_guest_bundle"] {
        let body = install_node_function(bundle);
        let record = body
            .find("write_record ")
            .expect("the bundle writes its record");
        for step in [
            "install_binary ",
            "install_unit ",
            "install_host_module ",
            "note_installed ",
            "mv \"$staging\"",
        ] {
            if let Some(last) = body.rfind(step) {
                assert!(
                    last < record,
                    "{bundle}: the record is written after {step}"
                );
            }
        }
        assert!(
            !body.contains("printf '%s\\n' \"$version\" >\"$stamp\""),
            "{bundle}: the record is not written in place"
        );
    }
}

/// A record naming `named`, each with the sum the release's file had, and
/// one of them emptied since.
fn record_beside(dir: &Path, emptied: bool) -> (PathBuf, PathBuf) {
    let program = dir.join("virtax-ingress");
    std::fs::write(&program, b"the release's program").unwrap();
    let lines = dir.join("lines");
    std::fs::write(&lines, b"").unwrap();
    let noted = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\n{}\nnote_installed \"$1\" \"$2\" \"$2\"\n",
            install_node_function("note_installed")
        ))
        .arg("bash")
        .arg(&lines)
        .arg(&program)
        .output()
        .expect("bash runs");
    assert!(noted.status.success());
    let record = dir.join("installed-server-version-ingress");
    let written = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\n{}\nwrite_record \"$1\" r2 \"$2\"\n",
            install_node_function("write_record")
        ))
        .arg("bash")
        .arg(&record)
        .arg(&lines)
        .output()
        .expect("bash runs");
    assert!(written.status.success());
    if emptied {
        std::fs::write(&program, b"").unwrap();
    }
    (record, program)
}

fn record_holds(record: &Path) -> bool {
    Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\n{}\nrecord_holds \"$1\" r2\n",
            install_node_function("record_holds")
        ))
        .arg("bash")
        .arg(record)
        .status()
        .expect("bash runs")
        .success()
}

fn probed(record: &Path) -> String {
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "{}\ncheck_record \"$1\" r2 'server release'\n",
            crate::up::probe_helpers()
        ))
        .arg("sh")
        .arg(record)
        .output()
        .expect("sh runs");
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

#[test]
fn a_host_whose_program_is_empty_beside_a_good_record_is_installed_again() {
    let dir = TempDir::new().expect("a directory");
    let (record, program) = record_beside(dir.path(), false);
    assert!(
        record_holds(&record),
        "a record whose files are the release's holds"
    );
    assert_eq!(probed(&record), "");
    std::fs::write(&program, b"").unwrap();
    assert!(
        !record_holds(&record),
        "an emptied program is installed again"
    );
    assert_eq!(
        probed(&record),
        format!(
            "drain:an installed file that is not the release's own: {}",
            program.display()
        )
    );
}

#[test]
fn a_record_of_the_build_before_names_no_file_and_is_installed_once_more() {
    let dir = TempDir::new().expect("a directory");
    let record = dir.path().join("installed-server-version-worker");
    std::fs::write(&record, b"r2\n").unwrap();
    assert!(!record_holds(&record));
    assert_eq!(
        probed(&record),
        "drain:an installed file that is not the release's own: none is recorded"
    );
    let (whole, _) = record_beside(dir.path(), false);
    assert_eq!(probed(&whole), "", "once installed again it has its sums");
}

#[test]
fn a_record_is_written_only_once_every_file_it_names_is_the_release_s_own() {
    let dir = TempDir::new().expect("a directory");
    let (record, program) = record_beside(dir.path(), false);
    std::fs::remove_file(&record).unwrap();
    std::fs::write(&program, b"something else").unwrap();
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\n{}\nwrite_record \"$1\" r2 \"$2\"\n",
            install_node_function("write_record")
        ))
        .arg("bash")
        .arg(&record)
        .arg(dir.path().join("lines"))
        .output()
        .expect("bash runs");
    assert!(!output.status.success());
    assert!(
        !record.exists(),
        "no record is written for files that are not the release's"
    );
}

fn state_with(kek: &str, node_key: &str) -> ClusterState {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    std::fs::create_dir(&dir).unwrap();
    let pair = KeyPair::generate().expect("a key");
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let certificate = params.self_signed(&pair).expect("a certificate");
    std::fs::write(dir.join("kek"), kek).unwrap();
    std::fs::write(dir.join("node-key"), node_key).unwrap();
    std::fs::write(dir.join("ca.pem"), certificate.pem()).unwrap();
    std::fs::write(dir.join("ca-key.pem"), pair.serialize_pem()).unwrap();
    ClusterState::load_or_init(&dir, true).expect("whole")
}

fn configuration(state: &ClusterState) -> String {
    let certificate = state.ca_cert_pem.clone().unwrap();
    format!(
        "[common]\nkek = \"{}\"\nnode_key = \"{}\"\n\n[[common.controls]]\nname = \"ctl-0\"\n\n[[common.issuers]]\ncertificate = \"\"\"\n{certificate}\"\"\"\nkey = \"x\"\nkind = \"ca\"\n\n[own]\nname = \"w\"\n",
        state.kek, state.node_key
    )
}

fn said(directory: &Path, salt: &str) -> String {
    let output = Command::new("sh")
        .arg("-c")
        .arg(identity_script(
            &format!("{}/", directory.display()),
            salt,
            true,
        ))
        .output()
        .expect("sh runs");
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn bare(value: &str) -> String {
    crate::up::sha256_hex(value)
}

#[test]
fn a_host_tells_whether_it_runs_with_the_state_s_keys_without_telling_a_key() {
    let ours = state_with(&"c3".repeat(32), &"d4".repeat(32));
    let theirs = state_with(&"e5".repeat(32), &"f6".repeat(32));
    let dir = TempDir::new().expect("a directory");
    let config = dir.path().join("worker.toml");
    let salt = "5a".repeat(32);

    assert_eq!(
        judge(&said(dir.path(), &salt), &salt, &ours, true),
        Identity::Fresh
    );

    std::fs::write(&config, configuration(&ours)).unwrap();
    let told = said(dir.path(), &salt);
    assert_eq!(judge(&told, &salt, &ours, true), Identity::Same);
    assert_eq!(judge(&told, &salt, &theirs, true), Identity::Other);
    let script = identity_script(&format!("{}/", dir.path().display()), &salt, true);
    for state in [&ours, &theirs] {
        let body = certificate_body(state.ca_cert_pem.as_deref().unwrap());
        for secret in [state.kek.as_str(), state.node_key.as_str(), body.as_str()] {
            for text in [&told, &script] {
                assert!(!text.contains(secret), "no key is told or sent");
                assert!(!text.contains(&bare(secret)), "nor a bare digest of one");
            }
        }
    }

    let other_authority = state_with(&ours.kek, &ours.node_key);
    assert_eq!(
        judge(&told, &salt, &other_authority, true),
        Identity::Other,
        "another authority is another cluster"
    );
    assert_eq!(
        judge(&told, &salt, &other_authority, false),
        Identity::Same,
        "the authority is asked only where the cluster has its own"
    );
}

#[test]
fn not_this_cluster_names_every_such_node_as_a_conflict() {
    let refused = crate::up::not_this_cluster(vec!["worker-2".into(), "ctl-0".into()], Vec::new())
        .expect_err("refused");
    let failure = refused
        .downcast::<Failure>()
        .expect("named as the spec does");
    assert_eq!(
        failure.problem(false),
        "error: the state is not the one this cluster was made with\n  nodes: ctl-0, worker-2\n"
    );
    assert_eq!(failure.exit(), 4);
    assert!(crate::up::not_this_cluster(Vec::new(), Vec::new()).is_ok());
    let refused = crate::up::not_this_cluster(
        vec!["ctl-0".into()],
        vec![crate::failure::Leftovers {
            node: "ctl-0".into(),
            take_off: vec![
                "the service virtax-control: sudo systemctl disable --now virtax-control.service"
                    .into(),
                "its configuration, with the other state's keys: sudo rm -rf /etc/virtax".into(),
            ],
        }],
    )
    .expect_err("refused");
    assert_eq!(
        refused.downcast::<Failure>().expect("named").problem(false),
        "error: the state is not the one this cluster was made with\n  nodes: ctl-0\n  leftovers:\n    ctl-0: the service virtax-control: sudo systemctl disable --now virtax-control.service\n    ctl-0: its configuration, with the other state's keys: sudo rm -rf /etc/virtax\n  stays: the packages a first run installed from the distribution (ca-certificates, curl, nftables): a new run takes them as they are\n"
    );
}

/// What the look at a control node's host says it would take off, on a host under `root` with control's data when
/// `ran`, and a virtax-control whose `keys` says `keys` (fails when None).
fn left(ran: bool, keys: Option<&str>) -> Vec<String> {
    let root = TempDir::new().expect("a directory");
    for dir in [
        "etc/virtax",
        "etc/systemd/system/virtax-control.service.d",
        "usr/local/bin",
        "var/lib/virtax/control",
    ] {
        std::fs::create_dir_all(root.path().join(dir)).expect("a directory");
    }
    for file in [
        "etc/virtax/control.toml",
        "etc/systemd/system/virtax-control.service",
        "etc/systemd/system/virtax-console.service",
        "etc/systemd/system/virtax-single-node.service",
        "usr/local/bin/virtax-control",
    ] {
        std::fs::write(root.path().join(file), "").expect("a file");
    }
    if ran {
        std::fs::write(root.path().join("var/lib/virtax/control/log"), "").expect("its log");
    }
    let control = root.path().join("virtax-control-stand-in");
    crate::stubs::executable(
        &control,
        &match keys {
            Some(said) => format!("#!/bin/sh\nprintf '%s' '{said}'\n"),
            None => "#!/bin/sh\nexit 1\n".to_owned(),
        },
    );
    let output = std::process::Command::new("sh")
        .arg("-c")
        .arg(crate::up::LEFTOVERS_LOOK)
        .env("leftovers_root", root.path())
        .env("virtax_control", &control)
        .output()
        .expect("sh runs");
    assert!(output.status.success());
    crate::up::taken_off(&String::from_utf8_lossy(&output.stdout))
}

#[test]
fn a_host_that_holds_only_a_first_run_s_control_node_is_told_what_to_take_off() {
    let all = [
        "the service virtax-console: sudo systemctl disable --now virtax-console.service",
        "the service virtax-control: sudo systemctl disable --now virtax-control.service",
        "the service virtax-single-node: sudo systemctl disable --now virtax-single-node.service",
        "its units: sudo rm -rf /etc/systemd/system/virtax-*.service /etc/systemd/system/virtax-*.service.d && sudo systemctl daemon-reload",
        "its programs: sudo rm -f /usr/local/bin/virtax-control",
        "its configuration, with the other state's keys: sudo rm -rf /etc/virtax",
        "what it recorded: sudo rm -rf /var/lib/virtax",
    ];
    assert_eq!(
        left(false, None),
        all,
        "control never started: no cluster at all"
    );
    for keys in [
        Some("ID\tNAME\tMADE\tUSED\n"),
        Some("ID\tNAME\tMADE\tUSED\nkey_1\tvirtax-install\t2026-12-18T16:58:59Z\t-\n"),
        None,
    ] {
        assert!(
            left(true, keys).is_empty(),
            "a control node that ran is never named, its keys listed, revoked or not answering: {keys:?}"
        );
    }
}

/// Steps that stop at the first file of a making until `go` says so, or until
/// long enough has passed for a second run to do all it does without waiting.
struct Stopping {
    go: Mutex<std::sync::mpsc::Receiver<()>>,
    stopped: std::sync::atomic::AtomicBool,
}

impl Steps for Stopping {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        Disk.create_dir(path)
    }

    fn create_file(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        if !self.stopped.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let _ = self
                .go
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_millis(500));
        }
        Disk.create_file(path, bytes)
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        Disk.sync_file(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        Disk.sync_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        Disk.rename(from, to)
    }
}

#[test]
fn a_second_run_while_the_first_makes_the_state_takes_the_first_s_state() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    let (tell, go) = std::sync::mpsc::channel();
    let stopping = Stopping {
        go: Mutex::new(go),
        stopped: std::sync::atomic::AtomicBool::new(false),
    };
    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(|| ClusterState::load_or_make(&dir, true, &stopping));
        while !stopping.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let second = scope.spawn(|| {
            let second = ClusterState::load_or_init(&dir, true);
            let _ = tell.send(());
            second
        });
        (first.join().unwrap(), second.join().unwrap())
    });
    let first = first.expect("the first run makes the state");
    let second = second.expect("the second run takes it");
    let kept = ClusterState::load_or_init(&dir, true).expect("whole");
    for state in [&second, &kept] {
        assert!(
            state.kek == first.kek
                && state.node_key == first.node_key
                && state.ca_key_pem == first.ca_key_pem,
            "one state, the first run's"
        );
    }
    assert!(makings(parent.path()).is_empty());
}

#[test]
fn many_runs_at_once_on_an_empty_directory_end_with_one_state_they_all_hold() {
    for _ in 0..10 {
        let parent = TempDir::new().expect("a directory");
        let dir = parent.path().join("state");
        let states: Vec<_> = std::thread::scope(|scope| {
            let runs: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| ClusterState::load_or_init(&dir, true)))
                .collect();
            runs.into_iter().map(|run| run.join().unwrap()).collect()
        });
        let kept = ClusterState::load_or_init(&dir, true).expect("whole");
        for state in states {
            let state = state.expect("every run takes a whole state");
            assert!(state.kek == kept.kek && state.ca_key_pem == kept.ca_key_pem);
        }
        assert!(makings(parent.path()).is_empty());
    }
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("it reads")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn the_authority_made_later_is_written_aside_and_synced_before_either_is_put_in_place() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    ClusterState::load_or_init(&dir, false).expect("a state without an authority");
    let recorded = Recorded::new(None);
    ClusterState::load_or_make(&dir, true, &recorded).expect("the authority is made");
    let steps = recorded.steps.lock().unwrap().clone();
    let (Step::CreateFile(key), Step::CreateFile(certificate)) = (&steps[0], &steps[2]) else {
        panic!("written aside first: {steps:?}");
    };
    for (aside, name) in [(key, "ca-key.pem"), (certificate, "ca.pem")] {
        assert_eq!(aside.parent(), Some(dir.as_path()));
        assert!(
            aside
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&format!(".{name}.new-"))
        );
    }
    assert_eq!(
        steps,
        [
            Step::CreateFile(key.clone()),
            Step::SyncFile(key.clone()),
            Step::CreateFile(certificate.clone()),
            Step::SyncFile(certificate.clone()),
            Step::Rename(key.clone(), dir.join("ca-key.pem")),
            Step::Rename(certificate.clone(), dir.join("ca.pem")),
            Step::SyncDir(dir.clone()),
        ]
    );
}

#[test]
fn a_run_cut_between_the_authority_s_two_puts_is_finished_by_the_next_run() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    ClusterState::load_or_init(&dir, false).expect("a state without an authority");
    assert!(
        ClusterState::load_or_make(&dir, true, &Recorded::new(Some(5))).is_err(),
        "the run is cut at the second put"
    );
    let left = names(&dir);
    assert!(left.contains(&"ca-key.pem".to_owned()) && !left.contains(&"ca.pem".to_owned()));
    assert!(left.iter().any(|name| name.starts_with(".ca.pem.new-")));
    let key = std::fs::read(dir.join("ca-key.pem")).unwrap();

    let state = ClusterState::load_or_init(&dir, true).expect("the next run goes on");
    assert!(state.ca_key_pem.as_deref().map(str::as_bytes) == Some(key.as_slice()));
    assert_eq!(
        names(&dir),
        ["api-key", "ca-key.pem", "ca.pem", "kek", "node-key"]
            .into_iter()
            .filter(|name| *name != "api-key")
            .map(str::to_owned)
            .collect::<Vec<_>>()
    );
    let again = ClusterState::load_or_init(&dir, true).expect("whole");
    assert!(again.ca_cert_pem == state.ca_cert_pem && again.ca_key_pem == state.ca_key_pem);
}

#[test]
fn a_lone_half_of_the_authority_beside_a_file_that_does_not_belong_to_it_is_refused() {
    let (_parent, dir) = whole_state();
    let other = state_with(&"c3".repeat(32), &"d4".repeat(32));
    std::fs::remove_file(dir.join("ca.pem")).unwrap();
    std::fs::write(
        dir.join(".ca.pem.new-0011223344556677"),
        other.ca_cert_pem.as_deref().unwrap(),
    )
    .unwrap();
    let before = files(&dir);
    assert_eq!(refusal(&dir, true), vec![Lack::Authority]);
    assert!(files(&dir) == before, "nothing is touched");

    std::fs::remove_file(dir.join(".ca.pem.new-0011223344556677")).unwrap();
    let before = files(&dir);
    assert_eq!(refusal(&dir, true), vec![Lack::Authority]);
    assert!(files(&dir) == before, "nothing is touched");
}

#[test]
fn a_state_given_as_a_link_is_made_where_the_link_leads() {
    for dangling in [false, true] {
        let parent = TempDir::new().expect("a directory");
        let target = parent.path().join("kept");
        if !dangling {
            std::fs::create_dir(&target).unwrap();
        }
        let link = parent.path().join("state");
        std::os::unix::fs::symlink("kept", &link).unwrap();
        let state = ClusterState::load_or_init(&link, true).expect("made where the link leads");
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(names(parent.path()), ["kept", "state"]);
        assert_eq!(names(&target), ["ca-key.pem", "ca.pem", "kek", "node-key"]);
        let again = ClusterState::load_or_init(&link, true).expect("whole");
        assert!(again.kek == state.kek);
        assert_eq!(state.dir(), link.as_path());
    }
}

#[test]
fn a_file_the_disk_creates_is_its_owner_s_alone_before_a_byte_is_written() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("kek");
    let file = private_file(&path).expect("created");
    let meta = file.metadata().expect("its metadata");
    assert_eq!(meta.len(), 0, "nothing is written yet");
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    assert!(
        private_file(&path).is_err(),
        "a file that is there is not opened"
    );
}

#[test]
fn the_disk_s_syncs_ask_the_kernel_to_sync() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("file");
    Disk.create_file(&path, b"bytes").expect("created");
    assert!(Disk.sync_file(&path).is_ok() && Disk.sync_dir(dir.path()).is_ok());
    let device = Path::new("/dev/null");
    assert!(
        Disk.sync_file(device).is_err() && Disk.sync_dir(device).is_err(),
        "a device that cannot be synced says so: the sync reaches the kernel"
    );
}

#[test]
fn write_whole_writes_aside_syncs_and_puts_in_place() {
    let dir = TempDir::new().expect("a directory");
    let recorded = Recorded::new(None);
    write_whole(&recorded, dir.path(), "api-key", b"vx_key\n").expect("written");
    let steps = recorded.steps.lock().unwrap().clone();
    let Step::CreateFile(aside) = &steps[0] else {
        panic!("written aside first: {steps:?}");
    };
    assert_eq!(aside.parent(), Some(dir.path()));
    assert!(
        aside
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with(".api-key.new-")
    );
    assert_eq!(
        steps,
        [
            Step::CreateFile(aside.clone()),
            Step::SyncFile(aside.clone()),
            Step::Rename(aside.clone(), dir.path().join("api-key")),
            Step::SyncDir(dir.path().to_owned()),
        ]
    );
    assert_eq!(
        std::fs::read(dir.path().join("api-key")).unwrap(),
        b"vx_key\n"
    );
    assert_eq!(names(dir.path()), ["api-key"]);
}

fn called(log: &Path) -> Vec<String> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[test]
fn the_record_is_written_aside_synced_and_put_in_place() {
    let dir = TempDir::new().expect("a directory");
    let (bin, log) = (dir.path().join("bin"), dir.path().join("log"));
    std::fs::create_dir(&bin).unwrap();
    logging(&bin, &log, &["sync", "mv"]);
    let program = dir.path().join("virtax-ingress");
    std::fs::write(&program, b"the release's program").unwrap();
    let lines = dir.path().join("lines");
    std::fs::write(
        &lines,
        format!("{}  {}\n", bare("the release's program"), program.display()),
    )
    .unwrap();
    let record = dir
        .path()
        .join("var")
        .join("installed-server-version-ingress");
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "set -euo pipefail\n{}\nwrite_record \"$1\" r2 \"$2\"\n",
            install_node_function("write_record")
        ))
        .arg("bash")
        .arg(&record)
        .arg(&lines)
        .env("PATH", path_with(&bin))
        .output()
        .expect("bash runs");
    assert!(output.status.success());
    let (record_text, parent) = (record.display(), dir.path().join("var"));
    assert_eq!(
        called(&log),
        [
            format!("sync {record_text}.new"),
            format!("mv -f {record_text}.new {record_text}"),
            format!("sync {}", parent.display()),
        ]
    );
    assert_eq!(
        std::fs::read_to_string(&record).unwrap(),
        format!("r2\n{}", std::fs::read_to_string(&lines).unwrap())
    );
}

#[test]
fn the_module_s_load_and_options_files_are_put_whole() {
    for written_in_place in [
        ">/etc/modules-load.d/",
        ">\"$conf\"",
        "> /etc/modules-load.d/",
        "> \"$conf\"",
    ] {
        assert!(
            !INSTALL_NODE.contains(written_in_place),
            "install-node.sh writes {written_in_place} in place"
        );
    }
    for put in [
        "put_text /etc/modules-load.d/virtax.conf 0644",
        "put_text \"$conf\" 0644 $'options kvm_amd avic=1\\n'",
        "put_text \"$conf\" 0644 $'options kvm_intel enable_apicv=1\\n'",
    ] {
        assert!(INSTALL_NODE.contains(put), "install-node.sh has {put}");
    }

    let dir = TempDir::new().expect("a directory");
    let (bin, log) = (dir.path().join("bin"), dir.path().join("log"));
    std::fs::create_dir(&bin).unwrap();
    logging(&bin, &log, &["sync", "mv"]);
    let dest = dir
        .path()
        .join("etc")
        .join("modules-load.d")
        .join("virtax.conf");
    let put = || {
        let output = Command::new("bash")
            .arg("-c")
            .arg(format!(
                "set -euo pipefail\n{}\n{}\nput_text \"$1\" 0644 $'virtax_host\\n'\n",
                install_node_function("put_whole"),
                install_node_function("put_text")
            ))
            .arg("bash")
            .arg(&dest)
            .env("PATH", path_with(&bin))
            .output()
            .expect("bash runs");
        assert!(output.status.success());
    };
    put();
    let shown = dest.display();
    assert_eq!(
        called(&log),
        [
            format!("sync {shown}.new"),
            format!("mv -f {shown}.new {shown}"),
            format!("sync {}", dest.parent().unwrap().display()),
        ]
    );
    assert_eq!(std::fs::read(&dest).unwrap(), b"virtax_host\n");
    assert_eq!(
        std::fs::metadata(&dest).unwrap().permissions().mode() & 0o777,
        0o644
    );
    std::fs::remove_file(&log).unwrap();
    put();
    assert!(
        called(&log).is_empty(),
        "a file that is already so is left alone"
    );
}

const OWN_ISSUER: &str = r#"
[[cluster.issuers]]
kind = "acme"
name = "letsencrypt"
directory = "https://acme-v02.api.letsencrypt.org/directory"
email = "ops@example.com"
challenges = ["http-01"]
"#;

#[test]
fn each_host_is_asked_with_a_salt_of_its_own_fresh_for_each_run() {
    let example = include_str!("../cluster.example.toml");
    let spec = ClusterSpec::parse(example).expect("the example is valid");
    let first = asking(&spec).expect("asked");
    let second = asking(&spec).expect("asked");
    assert!(first.len() >= 3, "a control, a worker and an ingress node");
    let mut salts = std::collections::BTreeSet::new();
    for asked in first.values().chain(second.values()) {
        assert!(asked.salt.len() == 64 && asked.salt.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(asked.script.contains(&asked.salt));
        assert!(salts.insert(asked.salt.clone()), "no salt is used twice");
        assert!(
            asked.authority && asked.script.contains("said \"$name\" authority"),
            "the authority is asked where the cluster has its own"
        );
    }

    let with_issuers =
        ClusterSpec::parse(&format!("{example}{OWN_ISSUER}")).expect("issuers of its own");
    for asked in asking(&with_issuers).expect("asked").values() {
        assert!(
            !asked.authority && !asked.script.contains("authority"),
            "a cluster with issuers of its own is not asked for an authority"
        );
    }
}

#[test]
fn every_node_configuration_on_a_host_is_looked_at_whatever_node_it_is_made() {
    let ours = state_with(&"c3".repeat(32), &"d4".repeat(32));
    let theirs = state_with(&"e5".repeat(32), &"f6".repeat(32));
    let salt = "5a".repeat(32);
    let dir = TempDir::new().expect("a directory");
    std::fs::write(dir.path().join("control.toml"), configuration(&theirs)).unwrap();
    assert_eq!(
        judge(&said(dir.path(), &salt), &salt, &ours, true),
        Identity::Other,
        "another cluster's control configuration on a host made a worker"
    );
    std::fs::write(dir.path().join("worker.toml"), configuration(&ours)).unwrap();
    assert_eq!(
        judge(&said(dir.path(), &salt), &salt, &ours, true),
        Identity::Other,
        "one configuration of another cluster is enough"
    );
    std::fs::write(dir.path().join("control.toml"), configuration(&ours)).unwrap();
    std::fs::write(dir.path().join("storage.toml"), "[storage]\n").unwrap();
    assert_eq!(
        judge(&said(dir.path(), &salt), &salt, &ours, true),
        Identity::Same
    );
    assert_eq!(CONFIGURATIONS, "/etc/virtax/");
}

#[test]
fn a_host_with_the_state_s_keys_and_no_certificate_is_this_cluster() {
    let ours = state_with(&"c3".repeat(32), &"d4".repeat(32));
    let other_authority = state_with(&ours.kek, &ours.node_key);
    let salt = "5a".repeat(32);
    let dir = TempDir::new().expect("a directory");
    std::fs::write(
        dir.path().join("worker.toml"),
        format!(
            "[common]\nkek = \"{}\"\nnode_key = \"{}\"\n\n[own]\nname = \"w\"\n",
            ours.kek, ours.node_key
        ),
    )
    .unwrap();
    assert_eq!(
        judge(&said(dir.path(), &salt), &salt, &ours, true),
        Identity::Same,
        "the authority is new to it"
    );
    std::fs::write(
        dir.path().join("worker.toml"),
        configuration(&other_authority),
    )
    .unwrap();
    assert_eq!(
        judge(&said(dir.path(), &salt), &salt, &ours, true),
        Identity::Other,
        "another certificate is another cluster"
    );
}

#[test]
fn a_reason_two_records_give_is_said_once() {
    let probed = parse_probe_output(
        "drain:an installed file that is not the release's own: none is recorded\n\
         drain:an installed file that is not the release's own: none is recorded\n\
         start:virtax-worker.service inactive\n",
    );
    assert_eq!(
        probed.summary(),
        "an installed file that is not the release's own: none is recorded, virtax-worker.service inactive"
    );
}

#[test]
fn a_run_waits_while_another_holds_the_state_s_lock_and_makes_nothing_meanwhile() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    let held = std::fs::File::open(parent.path()).expect("the parent opens");
    held.lock().expect("a run that stopped holds the lock");
    let (done, finished) = std::sync::mpsc::channel();
    let waiting = {
        let dir = dir.clone();
        std::thread::spawn(move || {
            let state = ClusterState::load_or_init(&dir, true);
            let _ = done.send(());
            state
        })
    };
    assert!(
        finished
            .recv_timeout(std::time::Duration::from_millis(300))
            .is_err(),
        "the run waits while the lock is held"
    );
    assert_eq!(
        names(parent.path()),
        Vec::<String>::new(),
        "nothing is made meanwhile"
    );
    drop(held);
    let state = waiting
        .join()
        .expect("the run ends")
        .expect("it makes the state once the lock is let go");
    let again = ClusterState::load_or_init(&dir, true).expect("whole");
    assert!(again.kek == state.kek);
}

#[test]
fn stale_asides_of_the_authority_are_removed_when_it_is_made() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    ClusterState::load_or_init(&dir, false).expect("a state without an authority");
    let other = state_with(&"c3".repeat(32), &"d4".repeat(32));
    std::fs::write(
        dir.join(".ca.pem.new-0011223344556677"),
        other.ca_cert_pem.as_deref().unwrap(),
    )
    .unwrap();
    std::fs::write(
        dir.join(".ca-key.pem.new-8899aabbccddeeff"),
        other.ca_key_pem.as_deref().unwrap(),
    )
    .unwrap();
    let state = ClusterState::load_or_init(&dir, true).expect("the authority is made");
    assert!(
        state.ca_cert_pem != other.ca_cert_pem,
        "a new pair, not the stale one"
    );
    assert_eq!(names(&dir), ["ca-key.pem", "ca.pem", "kek", "node-key"]);
}

#[test]
fn a_cut_authority_is_finished_with_the_aside_that_belongs_and_the_others_are_removed() {
    let parent = TempDir::new().expect("a directory");
    let dir = parent.path().join("state");
    ClusterState::load_or_init(&dir, false).expect("a state without an authority");
    assert!(
        ClusterState::load_or_make(&dir, true, &Recorded::new(Some(5))).is_err(),
        "the run is cut at the second put"
    );
    let other = state_with(&"c3".repeat(32), &"d4".repeat(32));
    std::fs::write(
        dir.join(".ca.pem.new-0000000000000000"),
        other.ca_cert_pem.as_deref().unwrap(),
    )
    .unwrap();
    let key = std::fs::read(dir.join("ca-key.pem")).unwrap();
    let state = ClusterState::load_or_init(&dir, true).expect("the cut is finished");
    assert!(state.ca_key_pem.as_deref().map(str::as_bytes) == Some(key.as_slice()));
    assert!(
        state.ca_cert_pem != other.ca_cert_pem,
        "the aside that belongs is put in place"
    );
    assert_eq!(names(&dir), ["ca-key.pem", "ca.pem", "kek", "node-key"]);
}
