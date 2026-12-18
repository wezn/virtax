use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use tempfile::TempDir;

const STORAGE_UNIT: &str = include_str!("../node/systemd/virtax-storage.service");
const WORKER_UNIT: &str = include_str!("../node/systemd/virtax-worker.service");

fn sh(script: &str) -> String {
    let output = Command::new("sh")
        .arg("-c")
        .arg(script)
        .output()
        .expect("sh runs");
    assert!(
        output.status.success(),
        "{script}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn without(text: &str, keys: &[&str]) -> String {
    text.lines()
        .filter(|line| !keys.iter().any(|key| line.starts_with(key)))
        .map(|line| format!("{line}\n"))
        .collect()
}

#[test]
fn the_worker_waits_for_its_storage_server_and_tries_again_without_end_and_storage_pulls_nothing() {
    for unit in [STORAGE_UNIT, WORKER_UNIT] {
        for line in [
            "StartLimitIntervalSec=0",
            "Restart=on-failure",
            "RestartSteps=10",
            "RestartMaxDelaySec=60s",
        ] {
            assert!(unit.lines().any(|seen| seen == line), "{line}: {unit}");
        }
    }
    assert!(
        STORAGE_UNIT
            .lines()
            .any(|line| line == "Wants=network-online.target"),
        "{STORAGE_UNIT}"
    );
    assert!(
        !STORAGE_UNIT.contains("virtax-worker.service"),
        "{STORAGE_UNIT}"
    );
    assert!(
        WORKER_UNIT
            .lines()
            .any(|line| line == "Wants=network-online.target virtax-storage.service")
            && WORKER_UNIT
                .lines()
                .any(|line| line == "After=network-online.target virtax-storage.service")
            && !WORKER_UNIT.contains("Requires="),
        "{WORKER_UNIT}"
    );
    let waits = WORKER_UNIT
        .lines()
        .position(|line| line.starts_with("ExecStartPre=/bin/sh -c 'for _ in $(seq 1 300); do systemctl is-active --quiet virtax-storage.service && [ -S /run/virtax/storage/link.sock ] && [ -S /run/virtax/storage/blocks.sock ] && exit 0;"));
    let starts = WORKER_UNIT
        .lines()
        .position(|line| line.starts_with("ExecStart="));
    assert!(
        matches!((waits, starts), (Some(waits), Some(starts)) if waits < starts),
        "{WORKER_UNIT}"
    );
}

/// A disk meant to be mounted at the storage server's default local store
/// that did not mount holds the server back, rather than leaving it the
/// empty directory its unit's StateDirectory would make, which reads as a
/// store new to it.
#[test]
fn the_storage_server_waits_for_a_mount_of_its_local_store() {
    assert!(
        STORAGE_UNIT
            .lines()
            .any(|line| line == "RequiresMountsFor=/var/lib/virtax/storage"),
        "{STORAGE_UNIT}"
    );
    assert!(
        STORAGE_UNIT
            .lines()
            .any(|line| line == "StateDirectory=virtax/storage"),
        "the path it waits for is the one its StateDirectory makes: {STORAGE_UNIT}"
    );
}

/// The two units as the installer writes them, under this machine's own
/// systemd, each named for this test alone and with stand-in programs: a
/// storage server whose pool target is not reachable yet fails, is started
/// again by systemd until the target answers, and the worker, which waits for
/// its sockets, is up once the storage server is. A worker stopped on purpose
/// stays stopped through a restart of the storage server and through
/// systemd's own restart of it after it died, and a worker that runs goes on
/// running when the storage server stops under it. Skipped, and said, on a
/// machine that no systemd manages.
#[test]
#[ignore = "needs root and a machine systemd manages: ./check runs it with sudo"]
fn as_root_a_storage_server_whose_target_comes_late_brings_the_worker_up_when_it_starts() {
    let test =
        "as_root_a_storage_server_whose_target_comes_late_brings_the_worker_up_when_it_starts";
    if !Path::new("/run/systemd/system").is_dir() {
        let line = format!("SKIPPED {test}: no systemd manages this machine");
        eprintln!("{line}");
        if let Ok(file) = std::env::var("VIRTAX_CHECK_SKIPPED") {
            use std::io::Write as _;
            // Opened, never made: root may not make a file of another user's in /tmp (protected_regular), and
            // ./check makes it.
            if let Ok(mut file) = std::fs::OpenOptions::new().append(true).open(file) {
                drop(writeln!(file, "{line}"));
            }
        }
        return;
    }
    let units = Path::new("/run/systemd/system");
    let own = format!("vxstorage-{}", std::process::id());
    let dir = TempDir::new().expect("a directory");
    let at = dir.path().display().to_string();
    let reachable = dir.path().join("reachable");
    let storage_program = dir.path().join("storage");
    std::fs::write(
        &storage_program,
        format!(
            "#!/bin/sh\n[ -e {reachable} ] || {{ echo 'the target is not reachable yet' >&2; exit 1; }}\n\
             rm -f {at}/link.sock {at}/blocks.sock\n\
             exec python3 -c 'import socket, sys, time\nkept = []\nfor path in sys.argv[1:]:\n    s = socket.socket(socket.AF_UNIX)\n    s.bind(path)\n    s.listen()\n    kept.append(s)\ntime.sleep(1e9)' {at}/link.sock {at}/blocks.sock\n",
            reachable = reachable.display()
        ),
    )
    .expect("the storage stand-in");
    sh(&format!("chmod 0755 {}", storage_program.display()));
    let named = |text: &str| {
        text.replace("virtax-storage.service", &format!("{own}-storage.service"))
            .replace("virtax-worker.service", &format!("{own}-worker.service"))
            .replace("/run/virtax/storage/", &format!("{at}/"))
    };
    let storage = without(
        &named(STORAGE_UNIT),
        &["RuntimeDirectory", "StateDirectory", "ExecStart="],
    )
    .replace(
        "[Service]\n",
        &format!("[Service]\nExecStart={}\n", storage_program.display()),
    );
    let worker = without(
        &named(WORKER_UNIT),
        &[
            "RuntimeDirectory",
            "StateDirectory",
            "EnvironmentFile",
            "ExecStartPre=/sbin/modprobe",
            "ExecStart=",
        ],
    )
    .replace("[Service]\n", "[Service]\nExecStart=/bin/sleep infinity\n");
    assert!(
        storage.contains(&format!(
            "ExecStartPost=/bin/sh -c 'for _ in $(seq 1 300); do [ -S {at}/link.sock ]"
        )) && worker.contains(&format!(
            "ExecStartPre=/bin/sh -c 'for _ in $(seq 1 300); do systemctl is-active --quiet {own}-storage.service && [ -S {at}/link.sock ]"
        )),
        "{storage}{worker}"
    );
    let written = [
        (format!("{own}-storage.service"), storage),
        (format!("{own}-worker.service"), worker),
    ];
    for (name, text) in &written {
        std::fs::write(units.join(name), text).expect("a unit");
    }
    let manager = |what: &str| sh(&format!("systemctl {what}"));
    let state = |unit: &str| {
        Command::new("systemctl")
            .args(["is-active", &format!("{own}-{unit}.service")])
            .output()
            .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
            .unwrap_or_default()
    };
    let restarts = || {
        manager(&format!("show -p NRestarts --value {own}-storage.service"))
            .trim()
            .parse::<u32>()
            .unwrap_or(0)
    };
    let until = |what: &dyn Fn() -> bool, most: Duration| {
        let start = Instant::now();
        while !what() && start.elapsed() < most {
            std::thread::sleep(Duration::from_millis(200));
        }
        what()
    };
    let outcome = std::panic::catch_unwind(|| {
        manager("daemon-reload");
        manager(&format!("start --no-block {own}-worker.service"));
        assert!(
            until(&|| restarts() >= 1, Duration::from_secs(90)),
            "the storage server failed and was started again"
        );
        assert_ne!(
            state("worker"),
            "active",
            "the worker waits for the storage server"
        );
        std::fs::write(&reachable, "").expect("the target answers");
        assert!(
            until(&|| state("storage") == "active", Duration::from_secs(90)),
            "the storage server is up once the target answers"
        );
        assert!(
            until(&|| state("worker") == "active", Duration::from_secs(60)),
            "the worker is up once the storage server is"
        );

        manager(&format!("stop {own}-storage.service"));
        std::thread::sleep(Duration::from_secs(2));
        assert_eq!(
            state("worker"),
            "active",
            "a worker goes on running when its storage server stops under it"
        );
        manager(&format!("start {own}-storage.service"));

        manager(&format!("stop {own}-worker.service"));
        manager(&format!("restart {own}-storage.service"));
        std::thread::sleep(Duration::from_secs(5));
        assert_eq!(state("storage"), "active");
        assert_eq!(
            state("worker"),
            "inactive",
            "a worker stopped on purpose stays stopped through a restart of its storage server"
        );

        let before = restarts();
        manager(&format!("kill --signal=KILL {own}-storage.service"));
        assert!(
            until(
                &|| restarts() > before && state("storage") == "active",
                Duration::from_secs(30)
            ),
            "systemd starts the storage server again after it died"
        );
        std::thread::sleep(Duration::from_secs(5));
        assert_eq!(
            state("worker"),
            "inactive",
            "a worker stopped on purpose stays stopped through systemd's own restart of its storage server"
        );

        std::fs::remove_file(&reachable).expect("the target goes away");
        manager(&format!("kill --signal=KILL {own}-storage.service"));
        assert!(
            std::path::Path::new(&format!("{at}/link.sock")).exists(),
            "a storage server killed hard leaves its sockets"
        );
        manager(&format!("start --no-block {own}-worker.service"));
        std::thread::sleep(Duration::from_secs(5));
        assert_ne!(
            state("worker"),
            "active",
            "the worker waits for a live storage server, not for the sockets a dead one left"
        );
        std::fs::write(&reachable, "").expect("the target answers again");
        assert!(
            until(&|| state("worker") == "active", Duration::from_secs(90)),
            "the worker is up once the storage server is live again"
        );
    });
    drop(
        Command::new("systemctl")
            .arg("stop")
            .args(written.iter().map(|(name, _)| name.as_str()))
            .output(),
    );
    drop(
        Command::new("systemctl")
            .arg("reset-failed")
            .args(written.iter().map(|(name, _)| name.as_str()))
            .output(),
    );
    for (name, _) in &written {
        drop(std::fs::remove_file(units.join(name)));
    }
    drop(Command::new("systemctl").arg("daemon-reload").output());
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
