use std::net::Ipv4Addr;
use std::process::Command;

use tempfile::TempDir;

use crate::one_host::{ingress_own_ports, listening, taken_own_ports};
use crate::spec::{ClusterSpec, kept_for_examples};
use crate::stubs::executable;
use crate::up::outside_check;

const SINGLE_NODE: &str = include_str!("../single-node.example.toml");

/// Runs the worker's check of its card to the outside on a host whose cards are `cards`, its default route by
/// `leaves` (none when empty): what it said on stderr, and whether it passed.
fn outside(card: &str, cards: &[&str], leaves: &str) -> (bool, String) {
    outside_named(card, cards, leaves, &[])
}

/// As [`outside`], on a host whose cards also go by other names: each (other name, the card's own).
fn outside_named(
    card: &str,
    cards: &[&str],
    leaves: &str,
    altnames: &[(&str, &str)],
) -> (bool, String) {
    let dir = TempDir::new().expect("a directory");
    let net = dir.path().join("net");
    std::fs::create_dir_all(&net).expect("net");
    for card in cards {
        std::fs::create_dir_all(net.join(card)).expect("a card");
    }
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    let route = match leaves.is_empty() {
        true => String::new(),
        false => format!("default via 192.0.2.1 dev {leaves} proto dhcp src 192.0.2.10 metric 100"),
    };
    let links: String = altnames
        .iter()
        .map(|(other, own)| {
            format!(
                "[ \"$5\" = {other} ] && {{ echo '2: {own}: <BROADCAST,MULTICAST,UP,LOWER_UP> mtu 1500 qdisc fq_codel state UP mode DEFAULT group default qlen 1000\\    link/ether 52:54:00:12:34:56 brd ff:ff:ff:ff:ff:ff\\    altname {other}'; exit 0; }}\n"
            )
        })
        .collect();
    executable(
        &bin.join("ip"),
        &format!("#!/bin/sh\nif [ \"$1\" = -o ]; then\n{links}exit 1\nfi\necho '{route}'\n"),
    );
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\nexport PATH={}:$PATH sysnet={}\n{}",
            bin.display(),
            net.display(),
            outside_check("worker-0", card)
        ))
        .output()
        .expect("sh runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    )
}

#[test]
fn a_worker_s_card_to_the_outside_that_the_host_does_not_have_is_refused_with_the_ones_it_has() {
    let cards = [
        "lo",
        "enp3s0",
        "wlp2s0",
        "virtax-net0",
        "virtax-net-tun",
        "vx-ing",
    ];
    assert_eq!(outside("enp3s0", &cards, "enp3s0"), (true, String::new()));
    assert_eq!(
        outside("eth0", &cards, "enp3s0"),
        (
            false,
            "worker 'worker-0' says outside = \"eth0\", and the host has no such card: it has enp3s0, wlp2s0; its own traffic leaves by enp3s0".to_owned()
        )
    );
    assert_eq!(
        outside_named("enp0s3", &cards, "enp3s0", &[("enp0s3", "enp3s0")]),
        (
            false,
            "worker 'worker-0' says outside = \"enp0s3\", another name of the card enp3s0: write enp3s0, the name the worker's rules match the card by".to_owned()
        )
    );
    assert_eq!(
        outside("eth0", &["lo", "enp3s0"], ""),
        (
            false,
            "worker 'worker-0' says outside = \"eth0\", and the host has no such card: it has enp3s0; its own traffic leaves by no card (it has no default route)".to_owned()
        )
    );
}

#[test]
fn names_kept_for_examples_are_told_from_names_of_one_s_own() {
    for (name, kept) in [
        ("api.example.com", Some("example.com")),
        ("EXAMPLE.ORG.", Some("example.org")),
        ("console.example.net", Some("example.net")),
        ("ns1.lab.example", Some(".example")),
        ("api.cluster.test", Some(".test")),
        ("x.invalid", Some(".invalid")),
        ("api.virtax-example.com", None),
        ("example.com.au", None),
        ("api.cluster.internal", None),
    ] {
        assert_eq!(kept_for_examples(name), kept, "{name}");
    }
}

#[test]
fn a_name_kept_for_examples_is_refused_for_the_api_and_the_consoles_and_said_for_dns() {
    let refused = |text: &str| format!("{:#}", ClusterSpec::parse(text).expect_err("refused"));
    let with =
        |line: &str| SINGLE_NODE.replacen("[[control]]", &format!("{line}\n\n[[control]]"), 1);
    assert!(
        refused(&with("[cluster.api]\nhostname = \"api.example.com\"")).contains(
            "[cluster.api] hostname is \"api.example.com\", a name kept for examples (example.com) that no cluster is reached at"
        )
    );
    assert!(
        refused(&with(
            "[cluster.console]\nhostname = \"console.example.com\""
        ))
        .contains("[cluster.console] hostname is \"console.example.com\"")
    );
    assert!(
        refused(&with(
            "[cluster.sign_in]\nissuer = \"https://accounts.google.com\"\nclient = \"c\"\nsecret = \"s\"\nconsole = \"https://console.lab.test/\""
        ))
        .contains("[cluster.sign_in] console is \"console.lab.test\", a name kept for examples (.test)")
    );
    let dns = SINGLE_NODE.replace(
        "# dns = { address = \"192.0.2.10\", name = \"ns1.example.com\" }",
        "dns = { address = \"192.0.2.10\", name = \"ns1.example.com\" }",
    );
    assert_ne!(dns, SINGLE_NODE);
    assert_eq!(
        ClusterSpec::parse(&dns)
            .expect("an example name for DNS is said, not refused")
            .example_name_warnings(),
        [
            "ingress 'ingress-0' answers DNS as \"ns1.example.com\", a name kept for examples: the zones the cluster answers name a server nobody reaches; give the name that is delegated to this address"
        ]
    );
    assert!(
        ClusterSpec::parse(SINGLE_NODE)
            .expect("the starter's commented lines keep their example names")
            .example_name_warnings()
            .is_empty()
    );
    ClusterSpec::parse(&with("[cluster.api]\nhostname = \"api.cluster.internal\""))
        .expect("a name of one's own");
}

/// What `ss -Htlnp`, `---`, `ss -Hulnp` said on a host with a web server and a resolver of its own.
const SOCKETS: &str = r#"LISTEN 0      511          0.0.0.0:80        0.0.0.0:* users:(("nginx",pid=812,fd=6))
LISTEN 0      4096   127.0.0.53%lo:53        0.0.0.0:* users:(("systemd-resolve",pid=520,fd=15))
LISTEN 0      32     192.168.100.10:53       0.0.0.0:* users:(("dnsmasq",pid=901,fd=5))
LISTEN 0      4096         0.0.0.0:22        0.0.0.0:* users:(("sshd",pid=1464,fd=3))
LISTEN 0      511             [::]:443          [::]:* users:(("nginx",pid=812,fd=8))
---
UNCONN 0      0      192.168.100.10:53       0.0.0.0:* users:(("dnsmasq",pid=901,fd=4))
UNCONN 0      0      127.0.0.53%lo:53        0.0.0.0:* users:(("systemd-resolve",pid=520,fd=14))
"#;

#[test]
fn a_port_the_ingress_node_takes_for_itself_where_the_host_listens_already_is_named_with_its_program()
 {
    let host = Ipv4Addr::new(192, 168, 100, 10);
    let starter = SINGLE_NODE.replace("192.0.2.10", "192.168.100.10");
    let spec = ClusterSpec::parse(&starter).expect("the starter");
    let own = ingress_own_ports(&spec, host);
    assert_eq!(
        own,
        [(80, "tcp", "hosts"), (443, "tcp", "hosts")],
        "no DNS asked"
    );
    assert_eq!(
        taken_own_ports(&listening(SOCKETS), &own, host),
        ["nginx on 0.0.0.0:80/tcp"]
    );
    let with_dns = starter.replace(
        "# dns = { address = \"192.168.100.10\", name = \"ns1.example.com\" }",
        "dns = { address = \"192.168.100.10\", name = \"ns1.cluster.internal\" }",
    );
    let spec = ClusterSpec::parse(&with_dns).expect("with DNS");
    let own = ingress_own_ports(&spec, host);
    assert_eq!(own.len(), 4);
    assert_eq!(
        taken_own_ports(&listening(SOCKETS), &own, host),
        [
            "nginx on 0.0.0.0:80/tcp",
            "dnsmasq on 192.168.100.10:53/tcp",
            "dnsmasq on 192.168.100.10:53/udp"
        ],
        "the host's resolver on its loopback is not the host address's"
    );
}

/// Runs the preflight's check of the host's distribution on a host whose /etc/os-release is `said` (none when empty),
/// with the package tools `tools`: whether it passed, and what it said.
const APT_TOOLS: &[&str] = &["apt-get", "dpkg"];

fn distribution(said: &str, tools: &[&str]) -> (bool, String) {
    let dir = TempDir::new().expect("a directory");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    let awk = Command::new("sh")
        .args(["-c", "command -v awk"])
        .output()
        .expect("sh runs");
    let awk = String::from_utf8_lossy(&awk.stdout).trim().to_owned();
    std::os::unix::fs::symlink(&awk, bin.join("awk")).expect("awk");
    for tool in tools {
        executable(&bin.join(tool), "#!/bin/sh\nexit 0\n");
    }
    let release = dir.path().join("os-release");
    if !said.is_empty() {
        std::fs::write(&release, said).expect("os-release");
    }
    let output = Command::new("/bin/sh")
        .arg("-c")
        .arg(format!(
            "set -eu\nPATH={}\nosrelease={}\n{}",
            bin.display(),
            release.display(),
            crate::up::DISTRIBUTION_CHECK
        ))
        .output()
        .expect("sh runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    )
}

#[test]
fn a_host_of_debian_s_family_or_fedora_is_known_by_what_it_says_of_itself_and_another_is_named() {
    const DNF: &[&str] = &["dnf", "rpm"];
    for known in [
        "PRETTY_NAME=\"Ubuntu 24.04.3 LTS\"\nID=ubuntu\nID_LIKE=debian\n",
        "PRETTY_NAME=\"Debian GNU/Linux 13 (trixie)\"\nID=debian\n",
        "PRETTY_NAME=\"Kali GNU/Linux Rolling\"\nID=kali\nID_LIKE=debian\n",
        "NAME=\"Linux Mint\"\nID=linuxmint\nID_LIKE=\"ubuntu debian\"\n",
        "NAME=\"Pop!_OS\"\nID=pop\nID_LIKE=\"ubuntu debian\"\n",
    ] {
        assert_eq!(
            distribution(known, APT_TOOLS),
            (true, String::new()),
            "{known}"
        );
    }
    assert_eq!(
        distribution("NAME=\"Fedora Linux\"\nID=fedora\nVERSION_ID=44\n", DNF),
        (true, String::new()),
        "Fedora, with dnf and rpm"
    );
    assert_eq!(
        distribution("NAME=\"Fedora Linux\"\nID=fedora\n", APT_TOOLS),
        (
            false,
            "this host is fedora, of Fedora's and RHEL's family, and has no dnf: the installer installs packages with dnf and rpm".to_owned()
        )
    );
    let knows = "it knows Debian's family (Ubuntu, Debian and what is built on them) and Fedora's and RHEL's (Fedora, RHEL and what is built on them)";
    for said in [
        "NAME=\"Rocky Linux\"\nID=\"rocky\"\nID_LIKE=\"rhel centos fedora\"\n",
        "NAME=\"Red Hat Enterprise Linux\"\nID=\"rhel\"\nID_LIKE=\"fedora\"\n",
        "NAME=\"CentOS Stream\"\nID=\"centos\"\nID_LIKE=\"rhel fedora\"\n",
        "NAME=\"AlmaLinux\"\nID=\"almalinux\"\nID_LIKE=\"rhel centos fedora\"\n",
    ] {
        assert_eq!(
            distribution(said, DNF),
            (true, String::new()),
            "RHEL's family is known; its kernel decides: {said}"
        );
    }
    assert_eq!(
        distribution(
            "NAME=\"openSUSE Tumbleweed\"\nID=\"opensuse-tumbleweed\"\nID_LIKE=\"opensuse suse\"\n",
            &["zypper", "rpm"]
        )
        .1,
        format!(
            "this host is opensuse-tumbleweed, of the family of opensuse and suse, which the installer does not know yet: {knows}"
        )
    );
    assert_eq!(
        distribution("NAME=\"Arch Linux\"\nID=arch\n", &[]).1,
        format!("this host is arch, which the installer does not know yet: {knows}")
    );
    assert_eq!(
        distribution("ID=debian\n", &[]),
        (
            false,
            "this host is debian, of Debian's family, and has no apt-get: the installer installs packages with apt and dpkg".to_owned()
        )
    );
    let (passed, said) = distribution("", APT_TOOLS);
    assert!(!passed);
    assert!(
        said.starts_with("there is no /etc/os-release on this host (nor /usr/lib/os-release)"),
        "{said}"
    );
    let (passed, said) = distribution("NAME=\"Something\"\n", APT_TOOLS);
    assert!(!passed);
    assert!(
        said.starts_with("this host does not say which distribution it is ("),
        "{said}"
    );
}

/// Runs the preflight's check of the host's C library, the release needing `needed`, on a host whose getconf says
/// `said` (none when empty): whether it passed, and what it said.
fn glibc(needed: Option<&str>, said: &str) -> (bool, String) {
    let dir = TempDir::new().expect("a directory");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    executable(
        &bin.join("getconf"),
        &format!("#!/bin/sh\n[ -n '{said}' ] && echo 'glibc {said}'\n"),
    );
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\nexport PATH={}:$PATH\n{}",
            bin.display(),
            crate::up::glibc_check(needed)
        ))
        .output()
        .expect("sh runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    )
}

#[test]
fn a_host_whose_c_library_is_older_than_the_programs_need_is_refused_in_words() {
    assert_eq!(
        glibc(Some("2.34"), "2.41"),
        (true, String::new()),
        "Debian 13"
    );
    assert_eq!(glibc(Some("2.34"), "2.34"), (true, String::new()));
    assert_eq!(
        glibc(Some("2.34"), "2.31"),
        (
            false,
            "this host has glibc 2.31, and virtax's programs need 2.34 or later".to_owned()
        ),
        "Debian 11"
    );
    assert!(
        glibc(Some("2.9"), "2.10").0,
        "versions are compared as versions, not as words"
    );
    assert!(
        glibc(Some("2.34"), "")
            .1
            .starts_with("this host has no GNU C library that getconf can tell")
    );
    assert_eq!(
        glibc(None, "2.17"),
        (true, String::new()),
        "a release that does not say asks nothing"
    );
}

/// What side_upgrades reads in a package manager's dry run `plan`, apt-get -s's when `kind` is deb and dnf's
/// otherwise.
fn side(kind: &str, plan: &str, _packages: &str) -> String {
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "{}side_upgrades {kind}",
            crate::up::install_node_function("side_upgrades").unwrap_or_default()
        ))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("sh runs");
    std::io::Write::write_all(&mut child.stdin.take().expect("stdin"), plan.as_bytes())
        .expect("the plan");
    let output = child.wait_with_output().expect("sh ends");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

#[test]
fn what_a_run_would_install_is_refused_when_it_brings_a_kernel_or_a_newer_c_library() {
    let dnf_kernel = "Updating and loading repositories:\nRepositories loaded.\nPackage Arch Version Repository Size\nInstalling:\n dkms noarch 0:3.5.1-1.fc44 updates 1 MiB\nInstalling dependencies:\n kernel-core x86_64 0:7.3.9-200.fc44 updates 70 MiB\n kernel-devel-matched x86_64 0:7.3.9-200.fc44 updates 0 B\n kernel-modules x86_64 0:7.3.9-200.fc44 updates 60 MiB\nUpgrading:\n glibc x86_64 0:2.43-3.fc44 updates 6 MiB\n   replacing glibc x86_64 0:2.43-2.fc44 fedora 6 MiB\n\nTransaction Summary:\n Installing: 4 packages\nOperation aborted by the user.\n";
    assert_eq!(
        side("rpm", dnf_kernel, "dkms"),
        "glibc kernel-core kernel-modules",
        "Fedora's dkms on a host that does not run its newest kernel"
    );
    assert_eq!(
        side(
            "rpm",
            "Installing dependencies:\n kernel-rt-core x86_64 0:6.12.0 baseos 1 MiB\n kernel-64k-core aarch64 0:6.12.0 baseos 1 MiB\n kernel-uki-virt x86_64 0:6.12.0 baseos 1 MiB\n kernel-tools x86_64 0:6.12.0 baseos 1 MiB\n kernel-headers x86_64 0:6.12.0 baseos 1 MiB\n kernel-srpm-macros noarch 0:1.0 fedora 10 KiB\n kernel-abi-stablelists noarch 0:6.12.0 baseos 1 MiB\n kernel-devel-matched x86_64 0:6.12.0 baseos 0 B\n kernel x86_64 0:6.12.0 baseos 0 B\n kernel-modules-extra x86_64 0:6.12.0 baseos 1 MiB\nOperation aborted.\n",
            "dkms"
        ),
        "kernel kernel-64k-core kernel-modules-extra kernel-rt-core kernel-uki-virt",
        "the packages that boot, not its headers', tools', macros' or lists'"
    );
    let dnf_clean = "Package Arch Version Repository Size\nInstalling:\n kernel-devel x86_64 0:7.3.9-200.fc44 updates 70 MiB\n gcc x86_64 0:16.0.1-0.10.fc44 updates 40 MiB\nInstalling dependencies:\n cpp x86_64 0:16.0.1-0.10.fc44 updates 10 MiB\nOperation aborted by the user.\n";
    assert_eq!(
        side("rpm", dnf_clean, "kernel-devel gcc"),
        "",
        "the headers alone are no kernel"
    );
    let apt_kernel = "Inst linux-image-7.3.4+deb13-amd64 (7.3.4-1~bpo13+1 Debian Backports:13/trixie-backports [amd64])\nInst libc6 [2.41-12] (2.41-12+deb13u7 Debian:13.8/stable [amd64])\nInst libc-dev-bin (2.41-12+deb13u7 Debian:13.8/stable [amd64])\nInst gcc-14 (14.2.0-19 Debian:13.8/stable [amd64])\n";
    assert_eq!(
        side("deb", apt_kernel, "dkms"),
        "libc6 linux-image-7.3.4+deb13-amd64"
    );
    let apt_clean = "Inst linux-headers-7.3.4+deb13-amd64 (7.3.4-1~bpo13+1 Debian Backports:13/trixie-backports [amd64])\nInst libc6-dev (2.41-12 Debian:13.8/stable [amd64])\nInst dkms (3.2.2-1~deb13u1 Debian:13.8/stable [amd64])\n";
    assert_eq!(
        side("deb", apt_clean, "linux-headers-7.3.4+deb13-amd64 dkms"),
        "",
        "the C library's headers, installed new, are no newer C library"
    );
}

#[test]
fn a_kernel_too_old_is_told_where_its_own_distribution_has_a_newer_one() {
    let told = |said: &str| {
        let dir = TempDir::new().expect("a directory");
        let release = dir.path().join("os-release");
        std::fs::write(&release, said).expect("os-release");
        let output = Command::new("sh")
            .arg("-c")
            .arg(format!(
                "osrelease={}\n{}kernel_new_enough 6.12.0-55.el10.x86_64",
                release.display(),
                crate::up::install_node_function("kernel_new_enough").unwrap_or_default()
            ))
            .output()
            .expect("sh runs");
        assert!(!output.status.success());
        String::from_utf8_lossy(&output.stderr).trim().to_owned()
    };
    let lead =
        "this host runs kernel 6.12.0-55.el10.x86_64, and the host module needs 6.17 or later: ";
    assert_eq!(
        told("ID=\"rocky\"\nID_LIKE=\"rhel centos fedora\"\n"),
        format!(
            "{lead}RHEL 10 and the distributions built on it ship 6.12, so a newer one comes only from outside them, such as ELRepo's kernel-ml"
        )
    );
    assert_eq!(
        told("ID=fedora\n"),
        format!(
            "{lead}Fedora 43 and later ship one: bring the host up to date (sudo dnf upgrade --refresh) and restart it"
        )
    );
    assert_eq!(
        told("ID=\"amzn\"\nID_LIKE=\"fedora\"\n"),
        format!("{lead}Amazon Linux 2023 ships 6.18 as its kernel6.18 package")
    );
    assert!(told("ID=debian\n").contains("Debian 13's from its backports"));
}

/// What no_side_upgrade says of `packages` on a host that takes the .rpm, where `sudo -n dnf … --assumeno` prints
/// `plan`: whether the run may go on, and its words.
fn dnf_judged(plan: &str) -> (bool, String) {
    let dir = TempDir::new().expect("a directory");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    std::fs::write(dir.path().join("plan"), plan).expect("the plan");
    executable(
        &bin.join("sudo"),
        &format!(
            "#!/bin/sh\ncat {}\nexit 1\n",
            dir.path().join("plan").display()
        ),
    );
    let functions = ["side_upgrades", "no_side_upgrade"]
        .iter()
        .map(|name| crate::up::install_node_function(name).unwrap_or_default())
        .collect::<String>();
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "PATH={}:$PATH\npackaging() {{ echo rpm; }}\n{functions}no_side_upgrade dkms",
            bin.display()
        ))
        .output()
        .expect("sh runs");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    )
}

#[test]
fn a_dry_run_that_does_not_complete_is_refused_not_taken_for_nothing_to_refuse() {
    assert_eq!(
        dnf_judged(
            "Package Arch Version Repository Size\nInstalling:\n dkms noarch 0:3.5.1 epel 1 MiB\nOperation aborted.\n"
        ),
        (true, String::new())
    );
    let (ok, said) = dnf_judged(
        "Error: This command has to be run with superuser privileges (under the root user on most systems).\n",
    );
    assert!(!ok);
    assert_eq!(
        said,
        "dnf cannot say what installing what the run needs (dkms) would do (it says: Error: This command has to be run with superuser privileges (under the root user on most systems).); nothing on the host is changed: see to what it says, and run up again"
    );
}

#[test]
fn the_family_the_check_finds_decides_how_packages_are_installed() {
    let kind = |said: &str| {
        let dir = TempDir::new().expect("a directory");
        let release = dir.path().join("os-release");
        std::fs::write(&release, said).expect("os-release");
        let output = Command::new("sh")
            .arg("-c")
            .arg(format!(
                "osrelease={}\n{}packaging",
                release.display(),
                crate::up::install_node_function("packaging").unwrap_or_default()
            ))
            .output()
            .expect("sh runs");
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    };
    assert_eq!(kind("ID=fedora\n"), "rpm");
    assert_eq!(kind("ID=rocky\nID_LIKE=\"rhel centos fedora\"\n"), "rpm");
    assert_eq!(kind("ID=pop\nID_LIKE=\"ubuntu debian\"\n"), "deb");
    assert_eq!(
        kind("ID=mixed\nID_LIKE=\"ubuntu fedora\"\n"),
        "deb",
        "the first id it knows, as the check reads it"
    );
    assert_eq!(kind("ID=mixed\nID_LIKE=\"fedora debian\"\n"), "rpm");
}
