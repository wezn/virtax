use std::process::Command;

use tempfile::TempDir;

/// What the worker preflight says on a host that runs `running`, for the
/// release `r2`, which carries the module's package: the kernel's
/// configuration says gcc `gcc_major` built it, apt can install the
/// packages in `apt`, and the host has the compilers in `here`, each of its
/// major version.
fn preflight_package(
    running: &str,
    gcc_major: u32,
    apt: &[&str],
    here: &[(&str, u32)],
) -> (bool, String) {
    preflight_package_with(
        running,
        &format!(
            "CONFIG_CC_VERSION_TEXT=\"x86_64-linux-gnu-gcc-{gcc_major} (Ubuntu) {gcc_major}.2.0\"\nCONFIG_GCC_VERSION={gcc_major}0200\nCONFIG_CC_IS_GCC=y\nCONFIG_MAPPING_DIRTY_HELPERS=y\n"
        ),
        apt,
        here,
        None,
        "3.2.2-1ubuntu1",
    )
}

/// As [`preflight_package`], with the kernel's configuration `config`, dkms
/// installed at `dkms_installed` (none: not installed; "rc VERSION": removed and
/// not purged, as dpkg still knows its version) and apt's candidate
/// for it `dkms_candidate`.
fn preflight_package_with(
    running: &str,
    config: &str,
    apt: &[&str],
    here: &[(&str, u32)],
    dkms_installed: Option<&str>,
    dkms_candidate: &str,
) -> (bool, String) {
    let (ok, said, _) = preflight_package_reaching(
        running,
        config,
        apt,
        here,
        dkms_installed,
        dkms_candidate,
        Archive::Answers,
    );
    (ok, said)
}

/// What apt says of the distribution's archive in a preflight run.
#[derive(Clone, Copy)]
enum Archive {
    /// apt prints where it would fetch from (two places), and both answer.
    Answers,
    /// No place answers apt's downloader.
    Silent,
    /// The first place answers; the second (security.…) does not.
    SecondSilent,
    /// apt cannot say where it would fetch from (a held lock).
    AptCannotSay,
    /// apt has everything in its cache, so it prints nothing.
    NothingToFetch,
    /// apt has no lists of packages: apt-get update has never run on the host.
    NoLists,
    /// apt has no lists, and the kernel's headers are here (its build directory), as on a worker that worked before.
    NoListsHeadersHere,
}

/// As [`preflight_package_with`], with the distribution's archive as
/// `archive` says; also what apt's downloader was asked for.
fn preflight_package_reaching(
    running: &str,
    config: &str,
    apt: &[&str],
    here: &[(&str, u32)],
    dkms_installed: Option<&str>,
    dkms_candidate: &str,
    archive: Archive,
) -> (bool, String, Vec<String>) {
    let dir = TempDir::new().expect("temp dir");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin dir");
    std::fs::write(dir.path().join("config"), config).expect("the kernel's configuration");
    let candidates = apt
        .iter()
        .map(|package| format!("'{package}') echo '  Candidate: 1.0' ;;"))
        .collect::<Vec<_>>()
        .join("\n");
    crate::stubs::executable(
        &bin.join("apt-cache"),
        &format!(
            "#!/bin/sh\ncase \"$2\" in\n{candidates}\n'dkms') echo '  Candidate: {dkms_candidate}' ;;\n*) echo '  Candidate: (none)' ;;\nesac\n"
        ),
    );
    crate::stubs::executable(
        &bin.join("dpkg-query"),
        &dkms_installed.map_or("#!/bin/sh\nexit 1\n".to_owned(), |said| {
            let (status, version) = said
                .split_once("rc ")
                .map_or(("ii", said), |(_, version)| ("rc", version));
            format!(
                "#!/bin/sh\ncase \"$3\" in\n*Status-Abbrev*) printf '%s ' {status} ;;\n*) echo {version} ;;\nesac\n"
            )
        }),
    );
    for (command, major) in here {
        crate::stubs::executable(
            &bin.join(command),
            &format!("#!/bin/sh\necho {major}.2.0\n"),
        );
    }
    let asked = dir.path().join("asked");
    let uris = "'http://archive.ubuntu.example/ubuntu/pool/main/g/gcc-15/gcc-15.deb' gcc-15.deb 20000000 SHA256:00\n'http://archive.ubuntu.example/ubuntu/pool/main/l/linux/linux-headers.deb' linux-headers.deb 3000000 SHA256:00\n'http://security.ubuntu.example/ubuntu/pool/main/d/dkms/dkms.deb' dkms.deb 90000 SHA256:00";
    let apt_get = match archive {
        Archive::AptCannotSay => "#!/bin/sh\necho 'E: Could not get lock /var/lib/dpkg/lock-frontend. It is held by process 4242 (apt-get)'\nexit 100\n".to_owned(),
        Archive::NothingToFetch | Archive::NoLists | Archive::NoListsHeadersHere => {
            "#!/bin/sh\nexit 0\n".to_owned()
        }
        _ => {
            std::fs::write(dir.path().join("uris"), format!("{uris}\n")).expect("apt's lines");
            format!("#!/bin/sh\ncat {}\n", dir.path().join("uris").display())
        }
    };
    crate::stubs::executable(&bin.join("apt-get"), &apt_get);
    let refused = match archive {
        Archive::Silent => "*",
        Archive::SecondSilent => "http://security.*",
        _ => "nothing-is-refused",
    };
    crate::stubs::executable(
        &bin.join("apt-helper"),
        &format!(
            "#!/bin/sh\necho \"$2\" >> {asked}\ncase \"$2\" in\n{refused}) echo \"E: Failed to fetch $2  Could not connect to the archive\"; exit 100 ;;\nesac\n: > \"$3\"\n",
            asked = asked.display()
        ),
    );
    let lists = dir.path().join("lists");
    std::fs::create_dir_all(&lists).expect("lists");
    if matches!(archive, Archive::NoListsHeadersHere) {
        std::fs::write(dir.path().join("no-headers"), config)
            .expect("the kernel's build directory");
    }
    if !matches!(archive, Archive::NoLists | Archive::NoListsHeadersHere) {
        std::fs::write(
            lists.join("deb.debian.org_debian_dists_trixie_main_binary-amd64_Packages"),
            "",
        )
        .expect("a list");
    }
    let script = crate::up::kernel_check("r2", true)
        .replace(
            "/lib/modules/$running/build/include/config/auto.conf",
            &dir.path().join("no-headers").display().to_string(),
        )
        .replace(
            "/boot/config-$running",
            &dir.path().join("config").display().to_string(),
        )
        .replace(
            "/usr/lib/apt/apt-helper",
            &bin.join("apt-helper").display().to_string(),
        );
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!("set -eu\nuname() {{ echo {running}; }}\n{script}"))
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .env("aptlists", &lists)
        .output()
        .expect("sh runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        std::fs::read_to_string(&asked)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect(),
    )
}

#[test]
fn a_kernel_the_module_can_be_built_for_passes_the_preflight() {
    let (ok, said) = preflight_package(
        "7.0.0-44-generic-other",
        15,
        &["linux-headers-7.0.0-44-generic-other", "gcc-15"],
        &[],
    );
    assert!(ok, "{said}");
}

#[test]
fn a_kernel_whose_headers_or_compiler_cannot_be_had_is_refused_in_words_that_name_them() {
    let (ok, said) = preflight_package("7.0.0-44-generic-other", 15, &["gcc-15"], &[]);
    assert!(!ok);
    assert_eq!(
        said,
        "this host runs kernel 7.0.0-44-generic-other, and the host module cannot be built for it here: it lacks the kernel's headers (linux-headers-7.0.0-44-generic-other, which apt does not have: the build needs the kernel's build directory at /lib/modules/7.0.0-44-generic-other/build, as the kernel's own build made it, with the compiler that built the kernel; a distribution whose archive keeps only its newest kernel's headers, as a rolling one does, wants the host started on that kernel first)"
    );
    let (ok, said) = preflight_package(
        "7.0.0-44-generic-other",
        15,
        &["linux-headers-7.0.0-44-generic-other", "gcc-13"],
        &[("gcc", 13)],
    );
    assert!(!ok, "a gcc of another major version is never taken");
    assert!(
        said.ends_with("it lacks gcc 15, which built the kernel (gcc-15, which apt does not have)"),
        "{said}"
    );
    let (ok, _) = preflight_package(
        "7.0.0-44-generic-other",
        15,
        &["linux-headers-7.0.0-44-generic-other"],
        &[("gcc-15", 15)],
    );
    assert!(ok, "the kernel's own gcc here is enough");
}

#[test]
fn a_release_without_the_modules_package_is_refused_for_every_worker_in_words() {
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\nuname() {{ echo 7.0.0-44-generic; }}\n{}",
            crate::up::kernel_check("0.1.9", false)
        ))
        .output()
        .expect("sh runs");
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim(),
        "release 0.1.9 carries no package of the host module's source, and this installer installs the module only from that package: install release 0.1.9 with its own virtax-install"
    );
}

#[test]
fn a_kernel_below_6_17_is_refused_though_the_release_carries_the_package() {
    let (ok, said) = preflight_package(
        "6.8.0-147-generic",
        13,
        &["linux-headers-6.8.0-147-generic"],
        &[],
    );
    assert!(!ok);
    assert_eq!(
        said,
        "this host runs kernel 6.8.0-147-generic, and the host module needs 6.17 or later: start the host on a newer kernel of its distribution, such as Ubuntu 24.04's HWE kernel (apt install linux-generic-hwe-24.04) or Debian 13's from its backports (with trixie-backports in apt's sources: apt install -t trixie-backports linux-image-amd64)"
    );
}

#[test]
fn dkms_counts_installed_or_from_apt_and_the_refusal_names_both() {
    let gcc15 = "CONFIG_CC_VERSION_TEXT=\"gcc-15 (Ubuntu) 15.2.0\"\nCONFIG_GCC_VERSION=150200\nCONFIG_CC_IS_GCC=y\nCONFIG_MAPPING_DIRTY_HELPERS=y\n";
    let apt = ["linux-headers-7.0.0-44-generic-other", "gcc-15"];
    let (ok, said) = preflight_package_with(
        "7.0.0-44-generic-other",
        gcc15,
        &apt,
        &[],
        Some("3.0.6-1"),
        "3.2.2-1ubuntu1",
    );
    assert!(ok, "an older dkms installed and a newer one in apt: {said}");
    let (ok, said) = preflight_package_with(
        "7.0.0-44-generic-other",
        gcc15,
        &apt,
        &[],
        Some("3.0.6-1"),
        "3.0.6-1",
    );
    assert!(!ok);
    assert!(
        said.ends_with("it lacks dkms 3.0.11 or later (installed: 3.0.6-1; apt has: 3.0.6-1)"),
        "{said}"
    );
}

#[test]
fn a_kernel_built_by_clang_is_refused_until_the_package_is_tried_with_one() {
    let (ok, said) = preflight_package_with(
        "7.0.0-44-generic-other",
        "CONFIG_CC_VERSION_TEXT=\"clang version 21.1.0\"\nCONFIG_CC_IS_CLANG=y\nCONFIG_CLANG_VERSION=210100\nCONFIG_MAPPING_DIRTY_HELPERS=y\n",
        &["linux-headers-7.0.0-44-generic-other", "clang-21"],
        &[],
        None,
        "3.2.2-1ubuntu1",
    );
    assert!(!ok);
    assert!(
        said.ends_with("it lacks a kernel built by gcc (this one was built by clang, which the host module's package is not yet tried with)"),
        "{said}"
    );
}

#[test]
fn a_host_whose_archive_does_not_answer_apt_is_refused_before_anything_is_changed() {
    let gcc15 = "CONFIG_CC_VERSION_TEXT=\"gcc-15 (Ubuntu) 15.2.0\"\nCONFIG_GCC_VERSION=150200\nCONFIG_CC_IS_GCC=y\nCONFIG_MAPPING_DIRTY_HELPERS=y\n";
    let apt = ["linux-headers-7.0.0-44-generic-other", "gcc-15"];
    let run = |archive| {
        preflight_package_reaching(
            "7.0.0-44-generic-other",
            gcc15,
            &apt,
            &[],
            None,
            "3.2.2-1ubuntu1",
            archive,
        )
    };
    let lacks = "this host runs kernel 7.0.0-44-generic-other, and the host module cannot be built for it here: it lacks ";
    let (ok, said, asked) = run(Archive::Answers);
    assert!(ok, "{said}");
    assert_eq!(
        asked,
        [
            "http://archive.ubuntu.example/ubuntu/pool/main/l/linux/linux-headers.deb",
            "http://security.ubuntu.example/ubuntu/pool/main/d/dkms/dkms.deb",
        ],
        "each place once (by place), for its smallest file"
    );
    let (ok, said, _) = run(Archive::Silent);
    assert!(!ok);
    assert_eq!(
        said,
        format!(
            "{lacks}its distribution's archive, which does not answer apt (http://archive.ubuntu.example/ubuntu: Failed to fetch http://archive.ubuntu.example/ubuntu/pool/main/l/linux/linux-headers.deb  Could not connect to the archive; http://security.ubuntu.example/ubuntu: Failed to fetch http://security.ubuntu.example/ubuntu/pool/main/d/dkms/dkms.deb  Could not connect to the archive), from which it would get linux-headers-7.0.0-44-generic-other gcc-15 dkms"
        )
    );
    let (ok, said, _) = run(Archive::SecondSilent);
    assert!(!ok, "a second place that does not answer is found too");
    assert!(
        said.contains(
            "does not answer apt (http://security.ubuntu.example/ubuntu: Failed to fetch"
        ) && !said.contains("(http://archive.ubuntu.example"),
        "{said}"
    );
    let (ok, said, _) = run(Archive::AptCannotSay);
    assert!(!ok);
    assert_eq!(
        said,
        format!(
            "{lacks}an apt that can say where it would get linux-headers-7.0.0-44-generic-other gcc-15 dkms (it says: Could not get lock /var/lib/dpkg/lock-frontend. It is held by process 4242 (apt-get))"
        )
    );
    let (ok, said, _) = run(Archive::NoLists);
    assert!(!ok);
    assert!(
        said.ends_with("apt has no lists of packages (apt-get update has not run on this host); run apt-get update, and up again"),
        "{said}"
    );
    let (ok, said, asked) = preflight_package_reaching(
        "7.0.0-44-generic-other",
        gcc15,
        &[],
        &[("gcc-15", 15)],
        Some("3.2.2-1ubuntu1"),
        "3.2.2-1ubuntu1",
        Archive::NoListsHeadersHere,
    );
    assert!(
        ok,
        "a worker with its headers, its kernel's gcc and dkms here asks apt nothing, lists or none: {said}"
    );
    assert!(asked.is_empty());
    for (here, dkms) in [
        (&[][..], Some("3.2.2-1ubuntu1")),
        (&[("gcc-15", 15)][..], None),
        (&[("gcc-15", 15)][..], Some("rc 3.2.2-1ubuntu1")),
    ] {
        let (ok, said, _) = preflight_package_reaching(
            "7.0.0-44-generic-other",
            gcc15,
            &[],
            here,
            dkms,
            "3.2.2-1ubuntu1",
            Archive::NoListsHeadersHere,
        );
        assert!(!ok, "the compiler or dkms is to be looked up");
        assert!(said.ends_with("run apt-get update, and up again"), "{said}");
    }
    let (ok, said, asked) = run(Archive::NothingToFetch);
    assert!(ok, "apt has it all already: {said}");
    assert!(asked.is_empty());
}

#[test]
fn a_kernel_built_without_the_helpers_for_dirty_shared_mappings_is_refused_before_anything_is_changed()
 {
    let (ok, said) = preflight_package_with(
        "7.3.4+deb13-cloud-amd64",
        "CONFIG_CC_VERSION_TEXT=\"x86_64-linux-gnu-gcc-14 (Debian 14.2.0-19) 14.2.0\"\nCONFIG_GCC_VERSION=140200\nCONFIG_CC_IS_GCC=y\n",
        &["linux-headers-7.3.4+deb13-cloud-amd64", "gcc-14"],
        &[],
        Some("3.2.2-1~deb13u1"),
        "3.2.2-1~deb13u1",
    );
    assert!(!ok);
    assert_eq!(
        said,
        "this host runs kernel 7.3.4+deb13-cloud-amd64, and the host module cannot be built for it here: it lacks a kernel built with CONFIG_MAPPING_DIRTY_HELPERS, which the module calls into (this one is built without, as a cloud or minimal flavour may be, such as Debian's linux-image-cloud-amd64: the distribution's generic kernel has it)"
    );
}
