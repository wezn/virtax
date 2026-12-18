use std::process::Command;

use tempfile::TempDir;

use crate::stubs::executable;

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");

fn helper() -> String {
    let start = INSTALL_NODE
        .find("\napt_lock_wait=")
        .expect("apt_lock_wait")
        + 1;
    let end = INSTALL_NODE[start..]
        .find("\napt_get() {")
        .expect("apt_get")
        + start
        + 1;
    let body_end = INSTALL_NODE[end..].find("\n}\n").expect("apt_get ends") + end + 3;
    INSTALL_NODE[start..body_end].to_owned()
}

/// Runs `script` after the helper, with stand-ins for apt-get (as `apt` says) and pgrep (as `others` says), and
/// what apt-get was asked logged.
fn run(apt: &str, others: &str, script: &str) -> (String, String, Vec<String>) {
    let dir = TempDir::new().expect("a directory");
    let log = dir.path().join("asked");
    executable(
        &dir.path().join("apt-get"),
        &format!(
            "#!/bin/bash\necho \"LC_ALL=$LC_ALL $*\" >> {}\n{apt}\n",
            log.display()
        ),
    );
    executable(
        &dir.path().join("pgrep"),
        &format!("#!/bin/sh\nprintf '%s' '{others}'\n"),
    );
    let output = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "export PATH={}:$PATH\nsay() {{ echo \"virtax-node: $*\"; }}\nexec 4>&1\n{}\napt_lock_again=0\n{script}",
            dir.path().display(),
            helper()
        ))
        .output()
        .expect("bash runs");
    let asked = std::fs::read_to_string(&log)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
        asked,
    )
}

#[test]
fn apt_waits_for_the_dpkg_lock_and_says_once_for_which_program() {
    let (said, _, asked) = run(
        "exit 0",
        "1234 unattended-upgr\n",
        "apt_get install -y tree; apt_get install -y jq; echo \"exit $?\"",
    );
    assert_eq!(
        said,
        "virtax-node: another package manager runs on the host (unattended-upgr (1234)): apt waits up to 5 minutes for it at each step\nexit 0\n"
    );
    assert_eq!(
        asked,
        [
            "LC_ALL=C -o DPkg::Lock::Timeout=300 install -y tree",
            "LC_ALL=C -o DPkg::Lock::Timeout=300 install -y jq"
        ]
    );
    let (said, _, _) = run(
        "exit 0",
        "601 /usr/bin/python3 /usr/bin/unattended-upgrade --wait-for-signal\n",
        "apt_get install -y tree",
    );
    assert_eq!(
        said,
        "virtax-node: another package manager runs on the host (/usr/bin/unattended-upgrade (601)): apt waits up to 5 minutes for it at each step\n",
        "a program run by python is named by its script, as pgrep -a shows it on Debian and Ubuntu"
    );
    let (said, _, _) = run("exit 0", "", "apt_get install -y tree");
    assert_eq!(said, "", "nothing is said when nothing else runs");
}

#[test]
fn update_is_tried_again_while_the_lists_are_locked_and_ends_at_once_on_anything_else() {
    let locked = "n=$(wc -l < \"$(dirname \"$0\")/asked\"); if [ \"$n\" -lt 3 ]; then echo 'E: Could not get lock /var/lib/apt/lists/lock. It is held by process 99 (unattended-upgr)' >&2; exit 100; fi";
    let (said, _, asked) = run(locked, "", "apt_get update -qq; echo \"exit $?\"");
    assert_eq!(said, "exit 0\n");
    assert_eq!(asked.len(), 3, "tried until the lock was let go");
    let (said, told, asked) = run(
        "echo 'E: The repository is not signed.' >&2; exit 100",
        "",
        "apt_get update -qq; echo \"exit $?\"",
    );
    assert_eq!(said, "exit 100\n");
    assert_eq!(asked.len(), 1, "another failure ends it at once");
    assert!(told.contains("The repository is not signed"), "{told}");
    let (said, told, asked) = run(
        "echo 'E: Could not get lock /var/lib/apt/lists/lock. It is held by process 99 (apt)' >&2; exit 100",
        "",
        "apt_lock_wait=0; apt_get update -qq; echo \"exit $?\"",
    );
    assert!(
        said.ends_with("run up again once it has finished\nexit 100\n"),
        "a lock held past the wait is given up on, and said: {said}"
    );
    assert_eq!(asked.len(), 1);
    assert!(told.contains("Could not get lock"), "{told}");
}

#[test]
fn apt_that_still_finds_the_locks_held_after_the_wait_says_it_gave_up() {
    for (asked, lock) in [
        (
            "apt_lock_wait=0; LANG=de_DE.UTF-8 apt_get update -qq",
            "/var/lib/apt/lists/lock",
        ),
        (
            "LANG=de_DE.UTF-8 apt_get install -y tree",
            "/var/lib/dpkg/lock-frontend",
        ),
    ] {
        let (said, told, calls) = run(
            &format!(
                "echo 'E: Could not get lock {lock}. It is held by process 99 (unattended-upgr)' >&2; exit 100"
            ),
            "",
            &format!("{asked}; echo \"exit $?\""),
        );
        assert_eq!(
            said,
            format!(
                "virtax-node: gave up after {} minutes: another package manager still holds the host's package locks; run up again once it has finished\nexit 100\n",
                if asked.starts_with("apt_lock_wait=0") {
                    0
                } else {
                    5
                }
            ),
            "{asked}"
        );
        assert!(told.contains("Could not get lock"), "{told}");
        assert!(
            calls.iter().all(|call| call.starts_with("LC_ALL=C ")),
            "apt's words are read in its own language: {calls:?}"
        );
    }
}

#[test]
fn apt_s_own_words_for_a_dpkg_lock_still_held_are_given_up_on_too() {
    let (said, told, _) = run(
        "echo 'E: Unable to acquire the dpkg frontend lock (/var/lib/dpkg/lock-frontend), is another process using it?' >&2; exit 100",
        "",
        "apt_get install -y tree >/dev/null; echo \"exit $?\"",
    );
    assert_eq!(
        said,
        "virtax-node: gave up after 5 minutes: another package manager still holds the host's package locks; run up again once it has finished\nexit 100\n"
    );
    assert!(
        told.contains("Unable to acquire the dpkg frontend lock"),
        "{told}"
    );
}
