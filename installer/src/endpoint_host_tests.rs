//! A host brought to what its endpoint in a fabric needs, for real, in a
//! network namespace shaped as the first fabric's hosts are: a bond of two
//! ports that carries the node's address and its default route, and two
//! further ports as the links, each cabled to a switch's side in a namespace
//! of its own. What install-node.sh refuses, what it brings the host to, what
//! it leaves alone, what the host's own start brings back without it, and
//! that nothing of the bond changes.

use std::path::Path;
use std::process::{Command, Output};

use tempfile::TempDir;

const INSTALL_NODE: &str = include_str!("../node/install-node.sh");
const AT: &str = "10.0.0.21";
const ENDPOINT: &str = "10.255.0.21";
const FAR: &str = "10.255.0.99";

/// install-node.sh's own function `name`, as it stands in the script.
fn function(name: &str) -> &'static str {
    let start = INSTALL_NODE
        .find(&format!("\n{name}() {{"))
        .unwrap_or_else(|| panic!("install-node.sh has no {name}"))
        + 1;
    let end = start + INSTALL_NODE[start..].find("\n}\n").expect("its end") + 3;
    &INSTALL_NODE[start..end]
}

fn endpoint_functions() -> String {
    [
        "say",
        "put_whole",
        "put_text",
        "endpoint_reached",
        "endpoint_routes",
        "endpoint_refused",
        "endpoint_carried",
        "endpoint_settings",
        "endpoint_set",
        "endpoint_take_in",
        "endpoint_sysctl",
        "endpoint_link_up",
        "endpoint_up",
        "endpoint_differs",
        "endpoint_unit",
        "endpoint_udev",
        "endpoint_networkmanager",
        "endpoint_release",
        "endpoint_program_functions",
        "endpoint_program",
        "endpoint_speaker_unit",
        "endpoint_links_marked",
        "endpoint_left",
        "endpoint_take_back_link",
        "take_back_endpoint",
        "ensure_endpoint",
    ]
    .iter()
    .map(|name| function(name))
    .collect()
}

fn run(script: &str) -> Output {
    Command::new("bash")
        .args(["-c", script])
        .output()
        .expect("bash runs")
}

fn sh(script: &str) -> String {
    let output = run(&format!("set -e\n{script}"));
    assert!(
        output.status.success(),
        "{script}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The kinds of link this kernel cannot make, of `kinds`, each tried once in a
/// namespace of its own that is removed again.
fn missing_kinds(kinds: &[&str]) -> Vec<String> {
    static MADE: std::sync::Mutex<Vec<(String, bool)>> = std::sync::Mutex::new(Vec::new());
    let mut made = MADE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut missing = Vec::new();
    for kind in kinds {
        let known = made
            .iter()
            .find(|(name, _)| name == kind)
            .map(|(_, can)| *can);
        let can = known.unwrap_or_else(|| {
            let space = format!("vxk-{}-{kind}", std::process::id());
            let tried = match *kind {
                "vlan" => "ip link add kv type veth peer name kw && ip link add link kv name kv.100 type vlan id 100".to_owned(),
                "vrf" => "ip link add kf type vrf table 10".to_owned(),
                "bond" => "ip link add kb type bond mode active-backup".to_owned(),
                "veth" => "ip link add kv type veth peer name kw".to_owned(),
                other => format!("ip link add k type {other}"),
            };
            let can = run(&format!(
                "ip netns add {space} && ip netns exec {space} sh -c '{tried}' >/dev/null 2>&1; can=$?; ip netns delete {space}; exit $can"
            ))
            .status
            .success();
            made.push(((*kind).to_owned(), can));
            can
        });
        if !can {
            missing.push((*kind).to_owned());
        }
    }
    missing
}

/// Whether TEST is skipped on this machine for want of a kind of link among
/// `kinds`: said with the kinds it lacks, and written down in the file
/// VIRTAX_CHECK_SKIPPED names, so that ./check says how many it skipped.
fn skipped(test: &str, kinds: &[&str]) -> bool {
    let missing = missing_kinds(kinds);
    if missing.is_empty() {
        return false;
    }
    let line = format!(
        "SKIPPED {test}: this kernel makes no link of the kinds {}; worker/kernel/try/in-stock-vm runs it in a stock kernel",
        missing.join(", ")
    );
    eprintln!("{line}");
    if let Ok(file) = std::env::var("VIRTAX_CHECK_SKIPPED") {
        use std::io::Write as _;
        // Opened, never made: root may not make a file of another user's in /tmp (protected_regular), and
        // ./check makes it.
        if let Ok(mut file) = std::fs::OpenOptions::new().append(true).open(file) {
            drop(writeln!(file, "{line}"));
        }
    }
    true
}

/// The host and the switch's side of its cards, each a namespace, taken away
/// when dropped.
struct Host {
    host: String,
    switch: String,
}

impl Drop for Host {
    fn drop(&mut self) {
        for name in [&self.host, &self.switch] {
            drop(Command::new("ip").args(["netns", "delete", name]).status());
        }
    }
}

impl Host {
    /// bond0 of p0 and p1, active-backup, with the node's address, a default
    /// route and 9000 bytes; ens-a and ens-b as they come, down and 1500
    /// bytes; and the switch's side of all four. The host's own check of a
    /// packet's way back is on for every card, strict, as a host may have it.
    fn new(test: &str) -> Self {
        let host = Self {
            host: format!("vxh-{}-{test}", std::process::id()),
            switch: format!("vxs-{}-{test}", std::process::id()),
        };
        let (h, s) = (&host.host, &host.switch);
        sh(&format!(
            r#"
ip netns add {h}
ip netns add {s}
ip -n {s} link set lo up
ip -n {h} link set lo up
ip netns exec {h} sh -c 'echo 1 > /proc/sys/net/ipv4/conf/all/rp_filter; echo 1 > /proc/sys/net/ipv4/conf/default/rp_filter'
ip netns exec {s} sh -c 'echo 0 > /proc/sys/net/ipv4/conf/all/rp_filter; echo 0 > /proc/sys/net/ipv4/conf/default/rp_filter'
ip -n {h} link add bond0 type bond mode active-backup miimon 100
for port in p0 p1; do
    ip -n {h} link add $port type veth peer name s$port netns {s}
    ip -n {s} link set s$port mtu 9000 up
    ip -n {h} link set $port mtu 9000
    ip -n {h} link set $port master bond0
done
ip -n {h} link set bond0 mtu 9000 up
ip -n {h} addr add {AT}/24 dev bond0
ip -n {h} route add default via 10.0.0.1 dev bond0
ip -n {s} link add sbond type bond mode active-backup miimon 100
for port in sp0 sp1; do ip -n {s} link set $port down; ip -n {s} link set $port master sbond; done
ip -n {s} link set sbond mtu 9000 up
ip -n {s} addr add 10.0.0.1/24 dev sbond
for link in a b; do
    ip -n {h} link add ens-$link type veth peer name s$link netns {s}
    ip -n {s} link set s$link mtu 9000 up
done
ip -n {s} addr add {FAR}/32 dev lo
for card in sp0 sp1 sa sb; do ip netns exec {s} sh -c "echo 0 > /proc/sys/net/ipv4/conf/$card/rp_filter"; done
# Let IPv6 duplicate address detection finish before taking the bond's
# first snapshot. Otherwise its link-local address can lose 'tentative'
# during the test even when the installer leaves the bond alone.
for _ in $(seq 50); do
    [ -n "$(ip -n {h} -6 -o addr show dev bond0 tentative)" ] || break
    sleep 0.1
done
test -z "$(ip -n {h} -6 -o addr show dev bond0 tentative)"
"#
        ));
        host
    }

    fn inside(&self, script: &str) -> String {
        sh(&format!(
            "ip netns exec {} bash -c {}",
            self.host,
            quote(script)
        ))
    }

    fn run_inside(&self, script: &str) -> Output {
        run(&format!(
            "ip netns exec {} bash -c {}",
            self.host,
            quote(script)
        ))
    }

    /// Everything of the host's own network that is not the endpoint's: the
    /// bond and its ports as the kernel has them, its addresses, the bond's
    /// own state, and the IPv4 routes of the host's main table.
    fn bond(&self) -> String {
        self.inside(
            "{ ip -d -o link show dev bond0; ip -d -o link show dev p0; ip -d -o link show dev p1; \
             ip -o addr show dev bond0; ip route show table main; \
             grep -v 'Failure Count' /proc/net/bonding/bond0; \
             all=$(cat /proc/sys/net/ipv4/conf/all/rp_filter); \
             for card in lo bond0 p0 p1 default; do \
                 own=$(cat /proc/sys/net/ipv4/conf/$card/rp_filter); \
                 echo \"$card checks the way back: $(( own > all ? own : all ))\"; \
             done; } | sed 's/[a-z_]*_timer *[0-9.]*//g'",
        )
    }

    fn settled(&self, link: &str, path: &str) -> String {
        self.inside(&format!("cat /proc/sys/net/{path}"))
            .trim()
            .replace("LINK", link)
    }
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

/// What install-node.sh runs for an endpoint, with the files that bring the
/// host back under `root`, and a systemctl that only writes down what it is
/// asked and enables as systemctl would.
fn installing(root: &Path) -> String {
    let bin = stand_ins(root);
    std::fs::create_dir_all(root.join("etc/virtax")).expect("a directory");
    std::fs::create_dir_all(root.join("etc/NetworkManager")).expect("a directory");
    std::fs::write(
        root.join("etc/virtax/endpoint.env"),
        format!("VIRTAX_ENDPOINT={ENDPOINT}\nVIRTAX_LINKS='ens-a ens-b'\nVIRTAX_NODE_AT={AT}\n"),
    )
    .expect("the endpoint file");
    format!(
        "set -euo pipefail\nexport PATH={bin}:$PATH\nrole=worker\nrestart_speaker=0\nendpoint_kinds=veth\nendpoint_root={root}\n{functions}",
        bin = bin.display(),
        root = root.display(),
        functions = endpoint_functions(),
    )
}

/// A systemctl that only writes down what it is asked and enables as
/// systemctl would, and an ip that writes down every change it makes, under
/// `root`/bin.
fn stand_ins(root: &Path) -> std::path::PathBuf {
    let bin = root.join("bin");
    std::fs::create_dir_all(&bin).expect("a directory");
    crate::stubs::executable(
        &bin.join("systemctl"),
        &format!(
            "#!/bin/sh\necho \"$*\" >> {root}/systemctl.log\ncase \"$1\" in enable) mkdir -p {root}/etc/systemd/system/multi-user.target.wants && ln -sf ../virtax-endpoint.service {root}/etc/systemd/system/multi-user.target.wants/virtax-endpoint.service ;; esac\n",
            root = root.display()
        ),
    );
    crate::stubs::executable(
        &bin.join("ip"),
        &format!(
            "#!/bin/sh\ncase \" $* \" in *\" add \"*|*\" del \"*|*\" set \"*) echo \"ip $*\" >> {root}/changes.log ;; esac\nexec /usr/sbin/ip \"$@\"\n",
            root = root.display()
        ),
    );
    bin
}

fn changes(root: &Path) -> String {
    std::fs::read_to_string(root.join("changes.log")).unwrap_or_default()
}

/// What install-node.sh's probe says the host is not, for the endpoint
/// with the links `links`, its files under `root`.
fn probe(root: &Path, links: &str) -> String {
    format!(
        "{}{}{}{}{}endpoint_differs {} {AT} {ENDPOINT} {links}",
        function("endpoint_carried"),
        function("endpoint_routes"),
        function("endpoint_settings"),
        function("endpoint_links_marked"),
        function("endpoint_differs"),
        root.display()
    )
}

/// What install-node.sh's refusal says of the links `links` on `host`, with
/// `ssh` before it (an SSH connection, say). The links of these tests are
/// veth cards, which a test lets be links.
fn refusal_of(host: &Host, links: &str, ssh: &str) -> String {
    host.inside(&format!(
        "{ssh}endpoint_kinds=veth\n{}{}{}{}endpoint_refused {AT} {ENDPOINT} {links}",
        function("endpoint_reached"),
        function("endpoint_routes"),
        function("endpoint_carried"),
        function("endpoint_refused")
    ))
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_a_link_in_use_is_refused_and_the_host_is_left_as_it_was() {
    if skipped(
        "as_root_a_link_in_use_is_refused_and_the_host_is_left_as_it_was",
        &["bond", "veth", "bridge", "vlan", "vrf"],
    ) {
        return;
    }
    let host = Host::new("refused");
    let bond = host.bond();
    let refused = |links: &str, ssh: &str| refusal_of(&host, links, ssh);
    let in_use = |card: &str, kind: &str| {
        format!(
            "the card {card} is a member or the master of another device, has a device on it, is no plain card{kind}, or carries the address the node is reached at: it cannot be a link of its own to the fabric (link-in-use)\n"
        )
    };
    assert_eq!(
        refused("p0 nope", ""),
        "the host has no card named nope (link-not-there)\n",
        "a card the host lacks is said first, whichever link it is of"
    );
    assert_eq!(
        refused("ens-a p0", ""),
        in_use("p0", ""),
        "a port of the bond"
    );
    assert_eq!(
        refused("bond0", ""),
        in_use("bond0", " (it is a bond)"),
        "the bond itself"
    );

    host.inside("ip link add br0 type bridge; ip link set ens-b master br0");
    assert_eq!(
        refused("ens-a ens-b", ""),
        in_use("ens-b", ""),
        "a port of a bridge"
    );
    assert_eq!(
        refused("br0", ""),
        in_use("br0", " (it is a bridge)"),
        "a bridge with a port of its own"
    );
    host.inside("ip link set ens-b nomaster; ip link del br0");

    host.inside("ip link add link ens-b name ens-b.100 type vlan id 100");
    assert_eq!(
        refused("ens-a ens-b", ""),
        in_use("ens-b", ""),
        "a card with a VLAN on it"
    );
    host.inside("ip link del ens-b.100");

    host.inside("ip link add red type vrf table 10; ip link set ens-b master red");
    assert_eq!(
        refused("ens-a ens-b", ""),
        in_use("ens-b", ""),
        "a member of a VRF"
    );
    host.inside("ip link set ens-b nomaster; ip link del red");

    host.inside("ip addr add 10.9.9.2/24 dev ens-b");
    assert_eq!(
        refused(
            "ens-a ens-b",
            "export SSH_CONNECTION='10.9.9.1 50000 10.9.9.2 22'\n"
        ),
        "the card ens-b is the one the installer reaches the host through: a link in use is never taken for the fabric (link-in-use)\n"
    );
    assert_eq!(
        refused(
            "ens-a ens-b",
            "export SSH_CONNECTION='10.0.0.1 50000 10.0.0.21 22'\n"
        ),
        "the card ens-b carries addresses of the host's own (10.9.9.2/24): a link in use for something else is refused, not freed (link-in-use)\n"
    );
    let root = TempDir::new().expect("a directory");
    let output = host.run_inside(&format!("{}\nensure_endpoint", installing(root.path())));
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(
            "nothing of its network is changed: the card ens-b carries addresses of the host's own"
        ),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        changes(root.path()),
        "",
        "nothing is changed for a refused link"
    );
    host.inside("ip addr del 10.9.9.2/24 dev ens-b");

    host.inside(
        "ip link set ens-b up; ip -6 route add default via fe80::1 dev ens-b proto ra metric 1024",
    );
    assert_eq!(
        refused("ens-a ens-b", ""),
        "routes of the host's own go by the card ens-b (default via fe80::1 proto ra metric 1024 pref medium): a link in use for something else is refused, not freed (link-in-use)\n",
        "a default route a switch's advertisement gave, which adds no address"
    );
    host.inside("ip -6 route del default dev ens-b; ip link set ens-b down");

    host.inside(&format!("ip addr add {ENDPOINT}/24 dev bond0"));
    assert_eq!(
        refused("ens-a ens-b", ""),
        format!(
            "the endpoint address {ENDPOINT} is already the host's, on bond0: nothing of the host's is moved\n"
        )
    );
    host.inside(&format!("ip addr del {ENDPOINT}/24 dev bond0"));
    host.inside(&format!("ip addr del {AT}/24 dev bond0"));
    assert_eq!(
        refused("ens-a ens-b", ""),
        format!(
            "no card of the host has the node's address {AT}, so what the links between hosts carry cannot be told\n"
        )
    );
    host.inside(&format!(
        "ip addr add {AT}/24 dev bond0; ip route add default via 10.0.0.1 dev bond0"
    ));

    assert_eq!(
        refused(
            "ens-a ens-b",
            "export SSH_CONNECTION='10.0.0.1 50000 10.0.0.21 22'\n"
        ),
        ""
    );
    assert_eq!(host.bond(), bond, "nothing of the bond changed");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_the_host_is_brought_to_its_endpoint_left_alone_once_so_and_its_bond_untouched() {
    if skipped(
        "as_root_the_host_is_brought_to_its_endpoint_left_alone_once_so_and_its_bond_untouched",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("brought");
    let bond = host.bond();
    let root = TempDir::new().expect("a directory");
    let script = installing(root.path());
    host.inside(&format!("{script}\nensure_endpoint"));

    assert_eq!(
        host.inside("ip -o -4 addr show | awk '{print $2, $4}' | grep -v ' 127.0.0.1/8'"),
        format!("lo {ENDPOINT}/32\nbond0 {AT}/24\n"),
        "the endpoint address is the host's own, on its loopback device, which is no card, and no link has an IPv4 address"
    );
    assert_eq!(
        host.inside("ip -o -4 addr show label lo:virtax | awk '{print $4}'"),
        format!("{ENDPOINT}/32\n")
    );
    for link in ["ens-a", "ens-b"] {
        assert!(
            host.inside(&format!("ip link show {link}")).contains(",UP"),
            "{link} is up"
        );
        assert_eq!(
            host.inside(&format!("cat /sys/class/net/{link}/mtu")),
            "9000\n",
            "{link} carries what the links between hosts carry"
        );
        assert_eq!(
            host.inside(&format!(
                "ip -o addr show dev {link} | awk '{{print $3, $NF}}' | sort -u"
            )),
            "inet6 forever\n",
            "{link} has its link's own IPv6 address and nothing else"
        );
        for (path, value) in [
            ("ipv6/conf/LINK/accept_ra", "0"),
            ("ipv6/conf/LINK/autoconf", "0"),
            ("ipv6/conf/LINK/accept_redirects", "0"),
            ("ipv4/conf/LINK/accept_redirects", "0"),
            ("ipv4/conf/LINK/rp_filter", "0"),
            ("ipv4/conf/LINK/ignore_routes_with_linkdown", "1"),
            ("ipv6/conf/LINK/ignore_routes_with_linkdown", "1"),
        ] {
            assert_eq!(
                host.settled(link, &path.replace("LINK", link)),
                value,
                "{path} on {link}"
            );
        }
    }
    assert_eq!(host.settled("", "ipv4/fib_multipath_hash_policy"), "1");
    assert_eq!(
        host.settled("", "ipv4/conf/all/rp_filter"),
        "0",
        "the links' own check is off only with the check for every card off too"
    );
    let sysctl = std::fs::read_to_string(root.path().join("etc/sysctl.d/60-virtax-endpoint.conf"))
        .expect("the settings are kept for each start");
    assert!(
        sysctl.contains("net/ipv6/conf/ens-a/accept_ra = 0\n"),
        "{sysctl}"
    );
    assert!(
        sysctl.contains("net/ipv4/fib_multipath_hash_policy = 1\n"),
        "{sysctl}"
    );
    let unit = std::fs::read_to_string(
        root.path()
            .join("etc/systemd/system/virtax-endpoint.service"),
    )
    .expect("the unit");
    assert!(
        !unit.contains("Requires="),
        "the unit waits for no card: {unit}"
    );
    assert!(
        unit.contains("After=systemd-sysctl.service\nPartOf=systemd-sysctl.service\n"),
        "{unit}"
    );
    assert!(unit.contains("Before=network-pre.target virtax-speaker.service virtax-worker.service shutdown.target\n"), "{unit}");
    let program = std::fs::read_to_string(root.path().join("usr/local/lib/virtax/virtax-endpoint"))
        .expect("the program");
    assert!(
        program.contains(&format!("    endpoint_up {ENDPOINT} 9000 ens-a ens-b\n")),
        "{program}"
    );
    assert_eq!(
        std::fs::read_to_string(
            root.path()
                .join("etc/udev/rules.d/99-virtax-endpoint.rules")
        )
        .expect("the rules"),
        "# virtax: this host's endpoint in a fabric; written by virtax-install\n\
         ACTION==\"add\", SUBSYSTEM==\"net\", NAME==\"ens-a\", RUN+=\"/usr/local/lib/virtax/virtax-endpoint ens-a\"\n\
         ACTION==\"add\", SUBSYSTEM==\"net\", NAME==\"ens-b\", RUN+=\"/usr/local/lib/virtax/virtax-endpoint ens-b\"\n"
    );
    assert_eq!(
        std::fs::read_to_string(
            root.path()
                .join("etc/systemd/network/05-virtax-endpoint-ens-a.network")
        )
        .expect("networkd is told"),
        "[Match]\nName=ens-a\n\n[Link]\nUnmanaged=yes\n"
    );
    assert_eq!(
        std::fs::read_to_string(
            root.path()
                .join("etc/NetworkManager/conf.d/virtax-endpoint.conf")
        )
        .expect("NetworkManager is told"),
        "[keyfile]\nunmanaged-devices+=interface-name:ens-a;interface-name:ens-b\n"
    );
    let differs = probe(root.path(), "ens-a ens-b");
    assert_eq!(
        host.inside(&differs),
        "",
        "the probe finds the host as its endpoint needs"
    );
    assert_eq!(host.bond(), bond, "nothing of the bond changed");

    std::fs::remove_file(root.path().join("changes.log")).expect("the first run changed the host");
    std::fs::remove_file(root.path().join("systemctl.log")).expect("the first run asked systemd");
    host.inside(&format!("{script}\nensure_endpoint"));
    assert_eq!(
        changes(root.path()),
        "",
        "a host that already is so is left alone"
    );
    let asked = std::fs::read_to_string(root.path().join("systemctl.log")).expect("systemd asked");
    assert!(!asked.contains("daemon-reload"), "{asked}");

    host.inside("ip link set ens-b down; ip addr add 10.255.0.22/32 dev lo label lo:virtax; sysctl -q -w net.ipv4.fib_multipath_hash_policy=0");
    assert_eq!(
        host.inside(&differs),
        "the endpoint address\nthe link ens-b\nhow the host sends through its links\n",
        "the probe says what is not so"
    );
    host.inside(&format!("{script}\nensure_endpoint"));
    assert_eq!(host.inside(&differs), "");
    assert_eq!(host.bond(), bond, "nothing of the bond changed");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_the_host_s_own_start_brings_the_endpoint_back_without_the_installer() {
    if skipped(
        "as_root_the_host_s_own_start_brings_the_endpoint_back_without_the_installer",
        &["bond", "veth"],
    ) {
        return;
    }
    let root = TempDir::new().expect("a directory");
    {
        let host = Host::new("first");
        host.inside(&format!("{}\nensure_endpoint", installing(root.path())));
    }
    let host = Host::new("again");
    let bond = host.bond();
    host.inside(&format!(
        "{}/usr/local/lib/virtax/virtax-endpoint",
        root.path().display()
    ));
    let differs = probe(root.path(), "ens-a ens-b");
    assert_eq!(
        host.inside(&differs),
        "",
        "the host's own start alone brings it all back"
    );
    assert_eq!(host.bond(), bond, "nothing of the bond changed");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_flows_spread_over_the_links_a_link_down_carries_nothing_and_either_link_is_taken_in() {
    if skipped(
        "as_root_flows_spread_over_the_links_a_link_down_carries_nothing_and_either_link_is_taken_in",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("ways");
    let root = TempDir::new().expect("a directory");
    host.inside(&format!("{}\nensure_endpoint", installing(root.path())));
    let (h, s) = (&host.host, &host.switch);
    sh(&format!(
        "ip -n {h} route add {FAR}/32 proto 254 nexthop via inet6 fe80::a dev ens-a nexthop via inet6 fe80::b dev ens-b"
    ));
    let way = |port: u16| {
        host.inside(&format!(
            "ip route get {FAR} from {ENDPOINT} ipproto udp sport {port} dport 4789"
        ))
    };
    let ways: Vec<String> = (40_000..40_064).map(way).collect();
    assert!(
        ways.iter().any(|said| said.contains("dev ens-a")),
        "{ways:?}"
    );
    assert!(
        ways.iter().any(|said| said.contains("dev ens-b")),
        "{ways:?}"
    );
    for port in 40_000..40_016 {
        assert_eq!(way(port), way(port), "one flow keeps to one link");
    }
    sh(&format!(
        "ip -n {s} link set sa down
for _ in $(seq 50); do ip -n {h} route show {FAR} | grep -q 'dev ens-a .*linkdown' && break; sleep 0.1; done"
    ));
    for port in 40_000..40_064 {
        let said = way(port);
        assert!(
            said.contains("dev ens-b"),
            "a link whose carrier is gone carries nothing once the kernel has seen it go: {said}"
        );
    }
    sh(&format!(
        "ip -n {s} link set sa up
ip -n {h} route del {FAR}/32
ip -n {h} route add {FAR}/32 dev ens-b
ip -n {s} route add {ENDPOINT}/32 dev sa
sleep 1"
    ));
    let ping = run(&format!(
        "ip netns exec {s} ping -c 1 -W 2 -I {FAR} {ENDPOINT}"
    ));
    assert!(
        ping.status.success(),
        "what arrives by ens-a is taken though the answer leaves by ens-b: {}",
        String::from_utf8_lossy(&ping.stdout)
    );
}

/// What install-node.sh's probe says of a host with no endpoint at all.
fn left(host: &Host, root: &Path) -> String {
    host.inside(&format!(
        "{}{}endpoint_left {}",
        function("endpoint_links_marked"),
        function("endpoint_left"),
        root.display()
    ))
}

/// Every file an endpoint brought under `root`, by its path there.
fn endpoint_files(root: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for path in [
        "etc/systemd/system/virtax-endpoint.service",
        "etc/systemd/system/virtax-speaker.service",
        "usr/local/lib/virtax/virtax-endpoint",
        "etc/sysctl.d/60-virtax-endpoint.conf",
        "etc/NetworkManager/conf.d/virtax-endpoint.conf",
        "etc/systemd/network/05-virtax-endpoint-ens-a.network",
        "etc/systemd/network/05-virtax-endpoint-ens-b.network",
        "etc/udev/rules.d/99-virtax-endpoint.rules",
    ] {
        if root.join(path).exists() {
            found.push(path.to_owned());
        }
    }
    found
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_a_host_whose_endpoint_left_the_file_is_taken_back_and_its_bond_untouched() {
    if skipped(
        "as_root_a_host_whose_endpoint_left_the_file_is_taken_back_and_its_bond_untouched",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("back");
    let root = TempDir::new().expect("a directory");
    let script = installing(root.path());
    host.inside(&format!("{script}\nensure_endpoint"));
    let bond = host.bond();
    assert_eq!(
        endpoint_files(root.path()).len(),
        8,
        "everything an endpoint brings is there"
    );
    assert_eq!(
        left(&host, root.path()),
        "the endpoint address\nthe speaker\nwhat brings the endpoint back at a start\n"
    );

    std::fs::remove_file(root.path().join("etc/virtax/endpoint.env"))
        .expect("the endpoint left the file");
    std::fs::remove_file(root.path().join("systemctl.log")).expect("systemd was asked");
    host.inside(&format!("{script}\ntake_back_endpoint"));
    assert_eq!(
        endpoint_files(root.path()),
        Vec::<String>::new(),
        "nothing written for the endpoint is left"
    );
    assert_eq!(
        host.inside("ip -o -4 addr show label lo:virtax"),
        "",
        "the endpoint address is taken off"
    );
    assert_eq!(
        left(&host, root.path()),
        "",
        "the probe finds nothing of an endpoint"
    );
    for link in ["ens-a", "ens-b"] {
        assert!(
            host.inside(&format!("ip link show {link}")).contains(",UP"),
            "{link} stays up"
        );
        assert_eq!(
            host.inside(&format!(
                "ip -o addr show dev {link} | awk '{{print $3}}' | sort -u"
            )),
            "inet6\n",
            "{link} has nothing on it but its link's own address"
        );
    }
    let asked = std::fs::read_to_string(root.path().join("systemctl.log")).expect("systemd asked");
    assert!(
        asked.contains("disable --now virtax-speaker.service\n"),
        "{asked}"
    );
    assert!(
        asked.contains("disable --now virtax-endpoint.service\n"),
        "{asked}"
    );
    assert_eq!(
        host.bond(),
        bond,
        "nothing of the bond changed, and every other card's check of a packet's way back stays as it was given"
    );

    std::fs::remove_file(root.path().join("systemctl.log")).expect("systemd was asked");
    std::fs::remove_file(root.path().join("changes.log")).expect("the host was changed");
    host.inside(&format!("{script}\ntake_back_endpoint"));
    assert_eq!(
        changes(root.path()),
        "",
        "a host taken back already is left alone"
    );
    assert!(
        !root.path().join("systemctl.log").exists(),
        "and systemd is not asked"
    );
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_a_link_dropped_from_a_host_that_keeps_its_endpoint_is_taken_back() {
    if skipped(
        "as_root_a_link_dropped_from_a_host_that_keeps_its_endpoint_is_taken_back",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("dropped");
    let root = TempDir::new().expect("a directory");
    let script = installing(root.path());
    host.inside(&format!("{script}\nensure_endpoint"));
    let bond = host.bond();
    std::fs::write(
        root.path().join("etc/virtax/endpoint.env"),
        format!("VIRTAX_ENDPOINT={ENDPOINT}\nVIRTAX_LINKS='ens-a'\nVIRTAX_NODE_AT={AT}\n"),
    )
    .expect("the endpoint file");
    let differs = probe(root.path(), "ens-a");
    assert_eq!(
        host.inside(&differs),
        "the endpoint address\nthe link ens-b\n",
        "the probe says the dropped link is still marked as the endpoint's, and the program that brings the endpoint back still names it"
    );
    host.inside(&format!("{script}\nensure_endpoint"));
    assert_eq!(host.inside(&differs), "");
    assert!(
        !root
            .path()
            .join("etc/systemd/network/05-virtax-endpoint-ens-b.network")
            .exists()
    );
    let sysctl = std::fs::read_to_string(root.path().join("etc/sysctl.d/60-virtax-endpoint.conf"))
        .expect("kept");
    assert!(!sysctl.contains("ens-b"), "{sysctl}");
    let unit = std::fs::read_to_string(
        root.path()
            .join("etc/systemd/system/virtax-endpoint.service"),
    )
    .expect("kept");
    assert!(!unit.contains("ens-b"), "{unit}");
    let udev = std::fs::read_to_string(
        root.path()
            .join("etc/udev/rules.d/99-virtax-endpoint.rules"),
    )
    .expect("kept");
    assert!(
        udev.contains("NAME==\"ens-a\"") && !udev.contains("ens-b"),
        "{udev}"
    );
    assert_eq!(
        std::fs::read_to_string(
            root.path()
                .join("etc/NetworkManager/conf.d/virtax-endpoint.conf")
        )
        .expect("kept"),
        "[keyfile]\nunmanaged-devices+=interface-name:ens-a\n"
    );
    assert!(
        host.inside("ip link show ens-b").contains(",UP"),
        "the dropped link stays up"
    );
    assert_eq!(host.bond(), bond, "nothing of the bond changed");
}

/// The worker's program, as ./check builds it: the speaker is its subcommand.
fn worker_program() -> String {
    std::env::var("VIRTAX_WORKER").expect(
        "VIRTAX_WORKER names the virtax-worker program the speaker runs as (./check gives it)",
    )
}

/// A worker configuration with the endpoint the host was brought to.
fn speaker_config(root: &Path, links: &str) -> std::path::PathBuf {
    let path = root.join("etc/virtax/worker.toml");
    std::fs::create_dir_all(root.join("keep")).expect("a directory");
    std::fs::write(
        &path,
        format!(
            "[common]\naddresses = \"10.64.0.0/10\"\n\n[own]\nname = \"worker-0\"\nat = \"{AT}\"\nkeep = \"{}\"\n\n[own.evpn]\nas = 4200001021\nendpoint = \"{ENDPOINT}\"\nlinks = [{links}]\n",
            root.join("keep").display()
        ),
    )
    .expect("the worker's configuration");
    path
}

/// The speaker started on `host`: what it said and how it ended, given at
/// most `seconds` to begin and then a signal to stop, as systemd sends one.
fn speaker(host: &Host, root: &Path, config: &Path, seconds: u32) -> (String, String) {
    let said = root.join("speaker.log");
    let ended = host.inside(&format!(
        "VIRTAX_LOG=info {worker} speaker --config {config} --at {root}/speaker.sock --pins {root}/pins > {said} 2>&1 &
speaker=$!
for _ in $(seq {tenths}); do [ -S {root}/speaker.sock ] && break; kill -0 $speaker 2>/dev/null || break; sleep 0.1; done
if kill -0 $speaker 2>/dev/null; then
    sleep 1
    {worker} speaker-seen --at {root}/speaker.sock > {root}/seen 2>&1 || :
    kill -TERM $speaker
    for _ in $(seq 100); do kill -0 $speaker 2>/dev/null || break; sleep 0.1; done
    if kill -0 $speaker 2>/dev/null; then kill -KILL $speaker; echo 'did not stop'; exit 0; fi
    wait $speaker && echo 'stopped' || echo \"stopped with $?\"
else
    wait $speaker && echo 'ended by itself' || echo \"ended by itself with $?\"
fi",
        worker = worker_program(),
        config = config.display(),
        root = root.display(),
        said = said.display(),
        tenths = seconds * 10,
    ));
    (
        ended.trim().to_owned(),
        std::fs::read_to_string(&said).unwrap_or_default(),
    )
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_the_speaker_begins_on_a_host_brought_to_its_endpoint_and_stops_when_told() {
    if skipped(
        "as_root_the_speaker_begins_on_a_host_brought_to_its_endpoint_and_stops_when_told",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("speaks");
    let root = TempDir::new().expect("a directory");
    host.inside(&format!("{}\nensure_endpoint", installing(root.path())));
    let config = speaker_config(root.path(), "\"ens-a\", \"ens-b\"");
    let (ended, said) = speaker(&host, root.path(), &config, 10);
    assert_eq!(ended, "stopped", "{said}");
    assert!(said.contains("the speaker begins"), "{said}");
    let seen = std::fs::read_to_string(root.path().join("seen")).unwrap_or_default();
    assert!(
        seen.contains(&format!("\"endpoint\":\"{ENDPOINT}\""))
            && seen.contains("\"link\":\"ens-a\""),
        "virtax-worker speaker-seen answers what the speaker has seen: {seen}"
    );
    assert!(!said.contains("does not describe an endpoint"), "{said}");
    let unit = std::fs::read_to_string(
        root.path()
            .join("etc/systemd/system/virtax-speaker.service"),
    )
    .expect("the unit");
    assert!(unit.contains(
        "ExecStart=/usr/local/bin/virtax-worker speaker --config /etc/virtax/worker.toml
"
    ));
    assert!(
        unit.contains("PartOf=virtax-worker.service\n"),
        "it stops and restarts with the worker"
    );
    assert!(
        unit.contains("Before=virtax-worker.service\n"),
        "it starts before the worker and stops after it"
    );
    assert!(
        unit.contains("Wants=virtax-endpoint.service\n") && !unit.contains("Requires="),
        "it starts once the host is as its endpoint needs, and nothing of the endpoint's unit is passed on to it"
    );
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_what_the_speaker_refuses_at_a_host_the_installer_refuses_or_brings_about() {
    if skipped(
        "as_root_what_the_speaker_refuses_at_a_host_the_installer_refuses_or_brings_about",
        &["bond", "veth", "bridge"],
    ) {
        return;
    }
    let root = TempDir::new().expect("a directory");
    let script = installing(root.path());
    let differs = |host: &Host, links: &str| host.inside(&probe(root.path(), links));

    let bare = Host::new("bare");
    let config = speaker_config(root.path(), "\"ens-a\", \"ens-b\"");
    let (ended, said) = speaker(&bare, root.path(), &config, 10);
    assert!(ended.starts_with("ended by itself with"), "{ended}: {said}");
    assert!(
        said.contains("the endpoint address 10.255.0.21 is on none of the host's cards"),
        "{said}"
    );
    assert!(
        differs(&bare, "ens-a ens-b").contains("the endpoint address\n"),
        "the installer finds the same and brings it about"
    );
    bare.inside(&format!("{script}\nensure_endpoint"));
    bare.inside("ip link set ens-b down");
    let (ended, said) = speaker(&bare, root.path(), &config, 10);
    assert!(ended.starts_with("ended by itself with"), "{ended}: {said}");
    assert!(said.contains("the link ens-b is not up"), "{said}");
    assert_eq!(
        differs(&bare, "ens-a ens-b"),
        "the link ens-b\n",
        "the installer finds the same and brings it about"
    );

    let config = speaker_config(root.path(), "\"ens-a\", \"p0\"");
    let (ended, said) = speaker(&bare, root.path(), &config, 10);
    assert!(ended.starts_with("ended by itself with"), "{ended}: {said}");
    assert!(said.contains("link-in-use (p0)"), "{said}");
    assert!(
        refusal_of(&bare, "ens-a p0", "")
            .contains("the card p0 is a member or the master of another device"),
        "the installer refuses the same link before it changes the host"
    );
    let config = speaker_config(root.path(), "\"ens-a\", \"nope\"");
    let (_, said) = speaker(&bare, root.path(), &config, 10);
    assert!(said.contains("link-not-there (nope)"), "{said}");
    assert!(
        refusal_of(&bare, "ens-a nope", "")
            .contains("the host has no card named nope (link-not-there)")
    );

    // A link left taking from its switch's advertisements: the speaker's own check of the link's settings and the
    // installer's (endpoint_settings) must find the same, whichever of the two changes.
    bare.inside("ip link set ens-b up; echo 1 > /proc/sys/net/ipv6/conf/ens-b/accept_ra");
    let config = speaker_config(root.path(), "\"ens-a\", \"ens-b\"");
    let (ended, said) = speaker(&bare, root.path(), &config, 10);
    assert!(ended.starts_with("ended by itself with"), "{ended}: {said}");
    assert!(said.contains("the link ens-b would take"), "{said}");
    assert_eq!(
        differs(&bare, "ens-a ens-b"),
        "the link ens-b\n",
        "the installer finds the same and brings it about"
    );
    bare.inside(&format!("{script}\nensure_endpoint"));
    let (ended, said) = speaker(&bare, root.path(), &config, 10);
    assert_eq!(
        ended, "stopped",
        "brought about again, the speaker begins: {said}"
    );

    // What the speaker refuses as a link in use, the installer refuses too: a bridge's port and the card with the
    // node's address. The installer refuses more (a card with a device on it, one of a kind, one with routes, one a
    // network manager configures): stricter is no drift, and a host it prepares is one the speaker begins on.
    bare.inside("ip link add br9 type bridge; ip link set ens-b master br9");
    let (_, said) = speaker(&bare, root.path(), &config, 10);
    assert!(said.contains("link-in-use (ens-b)"), "{said}");
    assert!(
        refusal_of(&bare, "ens-a ens-b", "").contains("the card ens-b is a member or the master")
    );
    bare.inside("ip link set ens-b nomaster; ip link del br9");
    let config = speaker_config(root.path(), "\"ens-a\", \"bond0\"");
    let (_, said) = speaker(&bare, root.path(), &config, 10);
    assert!(said.contains("link-in-use (bond0)"), "{said}");
    assert!(
        refusal_of(&bare, "ens-a bond0", "").contains("the card bond0 is a member or the master")
    );
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_a_link_whose_card_is_missing_holds_nothing_up_and_comes_up_when_it_appears() {
    if skipped(
        "as_root_a_link_whose_card_is_missing_holds_nothing_up_and_comes_up_when_it_appears",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("missing");
    let root = TempDir::new().expect("a directory");
    host.inside(&format!("{}\nensure_endpoint", installing(root.path())));
    let program = format!(
        "{}/usr/local/lib/virtax/virtax-endpoint",
        root.path().display()
    );
    let (h, s) = (&host.host, &host.switch);
    sh(&format!(
        "ip -n {h} link del ens-b; ip -n {h} addr flush label lo:virtax"
    ));
    let output = host.run_inside(&program);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "virtax-endpoint: the card of the link ens-b is not there; the link is brought up when it appears\n"
    );
    assert_eq!(
        host.inside("ip -o -4 addr show label lo:virtax | awk '{print $4}'"),
        format!("{ENDPOINT}/32\n"),
        "the rest of the endpoint is brought back"
    );
    sh(&format!(
        "ip -n {h} link add ens-b type veth peer name sb2 netns {s}; ip -n {s} link set sb2 mtu 9000 up"
    ));
    host.inside(&format!("{program} ens-b"));
    assert!(host.inside("ip link show ens-b").contains(",UP"));
    assert_eq!(host.inside("cat /sys/class/net/ens-b/mtu"), "9000\n");
    assert_eq!(host.settled("ens-b", "ipv6/conf/ens-b/accept_ra"), "0");
    assert_eq!(host.inside(&probe(root.path(), "ens-a ens-b")), "");
}

/// NetworkManager's own reading of its configuration, as VIRTAX_NETWORKMANAGER
/// names its program.
fn networkmanager() -> String {
    std::env::var("VIRTAX_NETWORKMANAGER").expect(
        "VIRTAX_NETWORKMANAGER names a NetworkManager program to read its configuration with",
    )
}

#[test]
#[ignore = "needs NetworkManager: VIRTAX_NETWORKMANAGER names it"]
fn networkmanager_keeps_the_host_s_own_list_of_cards_it_leaves_alone_and_adds_the_links() {
    let dir = TempDir::new().expect("a directory");
    let (etc, lib) = (dir.path().join("etc"), dir.path().join("lib"));
    std::fs::create_dir_all(etc.join("conf.d")).expect("a directory");
    std::fs::create_dir_all(&lib).expect("a directory");
    std::fs::write(etc.join("NetworkManager.conf"), "[main]\nplugins=keyfile\n").expect("written");
    std::fs::write(
        lib.join("10-globally-managed-devices.conf"),
        "[keyfile]\nunmanaged-devices=*,except:type:wifi,except:type:gsm,except:type:cdma\n",
    )
    .expect("written");
    std::fs::write(
        etc.join("conf.d/10-netplan.conf"),
        "[keyfile]\nunmanaged-devices+=interface-name:eth9\n",
    )
    .expect("written");
    let ours = sh(&format!(
        "{}endpoint_networkmanager ens-a ens-b",
        function("endpoint_networkmanager")
    ));
    std::fs::write(etc.join("conf.d/virtax-endpoint.conf"), ours).expect("written");
    let merged = sh(&format!(
        "{} --print-config --config={}/NetworkManager.conf --config-dir={}/conf.d --system-config-dir={}",
        networkmanager(),
        etc.display(),
        etc.display(),
        lib.display()
    ));
    assert!(
        merged.lines().any(|line| line
            == "unmanaged-devices=*,except:type:wifi,except:type:gsm,except:type:cdma,interface-name:eth9,interface-name:ens-a,interface-name:ens-b"),
        "{merged}"
    );
}

/// For the tests that run a host's own services (systemd-networkd, udevd)
/// and mount over /etc: only in a machine of their own.
fn throwaway() {
    assert_eq!(
        std::env::var("VIRTAX_THROWAWAY").as_deref(),
        Ok("yes"),
        "this test mounts over /etc and runs the host's own services: only in a machine of its own, with VIRTAX_THROWAWAY=yes"
    );
}

#[test]
#[ignore = "runs systemd-networkd and mounts over /etc: only in a machine of its own, with VIRTAX_THROWAWAY=yes"]
fn throwaway_a_link_networkd_configures_is_refused_and_networkd_is_never_reloaded() {
    throwaway();
    let root = TempDir::new().expect("a directory");
    let script = installing(root.path());
    sh(&format!(
        r#"
for dir in /etc/systemd/network /etc/sysctl.d /etc/udev/rules.d /etc/systemd/system /usr/local/lib; do mount -t tmpfs tmpfs $dir; done
mkdir -p /run/dbus /run/systemd/netif
dbus-daemon --system --fork --nopidfile
modprobe dummy
ip link add uplink type dummy
ip addr add {AT}/24 dev uplink
ip link set uplink mtu 9000 up
for link in ens-n ens-o ens-p; do ip link add $link type veth peer name s$link; ip link set s$link mtu 9000 up; done
printf '[Match]\nName=ens-n\n\n[Network]\nDHCP=yes\nIPv6AcceptRA=yes\n' > /etc/systemd/network/10-netplan-ens-n.network
printf '[Match]\nName=ens-o\n\n[Network]\nAddress=192.0.2.5/24\n' > /etc/systemd/network/10-netplan-ens-o.network
/usr/lib/systemd/systemd-networkd > {root}/networkd.log 2>&1 &
for _ in $(seq 50); do networkctl list 2>/dev/null | grep -q 'ens-o .*configured' && break; sleep 0.1; done
printf '[Match]\nName=ens-o\n\n[Network]\nAddress=198.51.100.5/24\n' > /etc/systemd/network/10-netplan-ens-o.network
"#,
        root = root.path().display()
    ));
    let marks = root.path().join("etc/systemd/network");
    sh(&format!(
        "mkdir -p {} && ln -s /etc/systemd/network {}",
        root.path().join("etc/systemd").display(),
        marks.display()
    ));

    let refused = refusal_of_on_this_host("ens-n");
    assert_eq!(
        refused,
        "systemd-networkd configures the card ens-n now (its setup is configuring): a link in use for something else is refused, not freed, and the installer reloads no network manager (link-in-use). What tells it to leave the card alone is a file such as /etc/systemd/network/05-virtax-endpoint-ens-n.network that says [Match] Name=ens-n and [Link] Unmanaged=yes; it takes effect when systemd-networkd next starts or the host's operator reloads it\n"
    );

    std::fs::write(
        root.path().join("etc/virtax/endpoint.env"),
        format!("VIRTAX_ENDPOINT={ENDPOINT}\nVIRTAX_LINKS='ens-p'\nVIRTAX_NODE_AT={AT}\n"),
    )
    .expect("the endpoint file");
    sh(&format!("{script}\nensure_endpoint"));
    sh("sleep 2");
    assert!(
        std::path::Path::new("/etc/systemd/network/05-virtax-endpoint-ens-p.network").exists(),
        "a link networkd leaves alone is marked, so that a later start leaves it alone too"
    );
    assert_eq!(
        sh("ip -o -4 addr show dev ens-o | awk '{print $4}'"),
        "192.0.2.5/24\n",
        "the host's own change waiting for networkd is not applied: networkd was not reloaded"
    );
    let log = std::fs::read_to_string(root.path().join("networkd.log")).unwrap_or_default();
    assert!(!log.contains("Reloading"), "{log}");
}

/// install-node.sh's refusal of `links` on this machine itself, with the
/// links veth cards a test may give.
fn refusal_of_on_this_host(links: &str) -> String {
    sh(&format!(
        "endpoint_kinds=veth\n{}{}{}{}{}endpoint_refused {AT} {ENDPOINT} {links}",
        function("endpoint_reached"),
        function("endpoint_routes"),
        function("endpoint_carried"),
        function("endpoint_networkd"),
        function("endpoint_refused")
    ))
}

#[test]
#[ignore = "runs udevd and mounts over /etc: only in a machine of its own, with VIRTAX_THROWAWAY=yes"]
fn throwaway_a_link_whose_card_udev_renames_as_it_appears_is_brought_up() {
    throwaway();
    let root = TempDir::new().expect("a directory");
    let script = installing(root.path());
    std::fs::write(
        root.path().join("etc/virtax/endpoint.env"),
        format!("VIRTAX_ENDPOINT={ENDPOINT}\nVIRTAX_LINKS='ens-r'\nVIRTAX_NODE_AT={AT}\n"),
    )
    .expect("the endpoint file");
    sh(&format!(
        r#"
for dir in /etc/systemd/network /etc/udev/rules.d /usr/local/lib /run/udev; do mount -t tmpfs tmpfs $dir; done
modprobe dummy
ip link add uplink type dummy
ip addr add {AT}/24 dev uplink
ip link set uplink mtu 9000 up
ip link add ens-r type veth peer name sens-r
ip link set sens-r up
printf '[Match]\nOriginalName=veth0\n\n[Link]\nName=ens-r\n' > /etc/systemd/network/10-test-rename.link
"#
    ));
    sh(&format!(
        "{script}\nendpoint_kinds=veth\nensure_endpoint\nmkdir -p /usr/local/lib/virtax /etc/udev/rules.d\ncp {root}/usr/local/lib/virtax/virtax-endpoint /usr/local/lib/virtax/\ncp {root}/etc/udev/rules.d/99-virtax-endpoint.rules /etc/udev/rules.d/",
        root = root.path().display()
    ));
    sh("ip link del ens-r
/usr/lib/systemd/systemd-udevd --daemon
udevadm control --reload
ip link add type veth peer name svxr0
ip link set svxr0 up
udevadm settle --timeout=10");
    let link = sh("ip link show ens-r");
    assert!(
        link.contains(",UP"),
        "the card the kernel named veth0, renamed ens-r by udev, is brought up as it appears: {link}"
    );
    assert_eq!(sh("cat /sys/class/net/ens-r/mtu"), "9000\n");
    assert_eq!(sh("cat /proc/sys/net/ipv6/conf/ens-r/accept_ra"), "0\n");
}

/// The units as the installer writes them, under this machine's own systemd,
/// each named for this test alone and with a stand-in program: a restart or a
/// stop of the host's settings (systemd-sysctl, here a unit of the test's own
/// in its place) runs the endpoint's settings again and never reaches the
/// speaker. Skipped, and said, on a machine that no systemd manages.
#[test]
#[ignore = "needs root and a machine systemd manages: ./check runs it with sudo"]
fn as_root_the_host_s_settings_applied_anew_redo_the_endpoint_and_leave_the_speaker_running() {
    let test =
        "as_root_the_host_s_settings_applied_anew_redo_the_endpoint_and_leave_the_speaker_running";
    if !Path::new("/run/systemd/system").is_dir() {
        let line = format!("SKIPPED {test}: no systemd manages this machine");
        eprintln!("{line}");
        return;
    }
    let units = Path::new("/run/systemd/system");
    let own = format!("vxunits-{}", std::process::id());
    let named = |text: &str| {
        text.replace("systemd-sysctl.service", &format!("{own}-sysctl.service"))
            .replace(
                "virtax-endpoint.service",
                &format!("{own}-endpoint.service"),
            )
            .replace("virtax-worker.service", &format!("{own}-worker.service"))
            .replace("virtax-speaker.service", &format!("{own}-speaker.service"))
    };
    let dir = TempDir::new().expect("a directory");
    let ran = dir.path().join("ran");
    let functions = format!(
        "{}{}",
        function("endpoint_unit"),
        function("endpoint_speaker_unit")
    );
    let endpoint = named(&sh(&format!("{functions}endpoint_unit"))).replace(
        "ExecStart=/usr/local/lib/virtax/virtax-endpoint",
        &format!("ExecStart=/bin/sh -c 'echo ran >> {}'", ran.display()),
    );
    let speaker = named(&sh(&format!("{functions}endpoint_speaker_unit"))).replace(
        "ExecStart=/usr/local/bin/virtax-worker speaker --config /etc/virtax/worker.toml",
        "ExecStart=/bin/sleep infinity",
    );
    assert!(
        endpoint.contains(&format!("PartOf={own}-sysctl.service")),
        "{endpoint}"
    );
    assert!(
        speaker.contains(&format!("Wants={own}-endpoint.service"))
            && !speaker.contains("Requires="),
        "{speaker}"
    );
    let written = [
        (
            format!("{own}-sysctl.service"),
            "[Service]\nType=oneshot\nRemainAfterExit=yes\nExecStart=/bin/true\n".to_owned(),
        ),
        (format!("{own}-endpoint.service"), endpoint),
        (
            format!("{own}-worker.service"),
            "[Service]\nExecStart=/bin/sleep infinity\n".to_owned(),
        ),
        (format!("{own}-speaker.service"), speaker),
    ];
    for (name, text) in &written {
        std::fs::write(units.join(name), text).expect("a unit");
    }
    let manager = |what: &str| sh(&format!("systemctl {what}"));
    let pid = || {
        manager(&format!("show -p MainPID --value {own}-speaker.service"))
            .trim()
            .to_owned()
    };
    let runs = || {
        std::fs::read_to_string(&ran)
            .unwrap_or_default()
            .lines()
            .count()
    };
    let outcome = std::panic::catch_unwind(|| {
        manager("daemon-reload");
        manager(&format!(
            "start {own}-sysctl.service {own}-endpoint.service {own}-worker.service {own}-speaker.service"
        ));
        let speaking = pid();
        assert_ne!(speaking, "0", "the speaker runs");
        assert_eq!(runs(), 1);

        manager(&format!("restart {own}-sysctl.service"));
        for _ in 0..50 {
            if runs() == 2
                && manager(&format!("is-active {own}-endpoint.service")).trim() == "active"
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert_eq!(
            runs(),
            2,
            "the endpoint's settings are made again after the host's are applied anew"
        );
        assert_eq!(
            pid(),
            speaking,
            "the speaker's process is as it was: no session ended"
        );
        assert_eq!(
            manager(&format!("is-active {own}-speaker.service")).trim(),
            "active"
        );

        manager(&format!("stop {own}-sysctl.service"));
        std::thread::sleep(std::time::Duration::from_millis(1000));
        assert_eq!(
            pid(),
            speaking,
            "a stop of the host's settings leaves the speaker running"
        );
        assert_eq!(
            manager(&format!("is-active {own}-speaker.service")).trim(),
            "active"
        );
    });
    drop(sh(&format!(
        "systemctl stop {} 2>/dev/null || true",
        written
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    )));
    for (name, _) in &written {
        drop(std::fs::remove_file(units.join(name)));
    }
    drop(sh("systemctl daemon-reload"));
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// What of the host an endpoint can change, read: every address and card, the
/// links' and the host's settings, and the endpoint's files under `root`.
fn everything(host: &Host, root: &Path) -> String {
    let mut seen = host.inside(
        "ip -o addr show | sed 's/ valid_lft.*//'; ip -o link show | sed 's/ link\\/.*//'; \
         for link in ens-a ens-b; do grep -H . /proc/sys/net/ipv6/conf/$link/accept_ra /proc/sys/net/ipv4/conf/$link/rp_filter /sys/class/net/$link/mtu; done; \
         grep -H . /proc/sys/net/ipv4/conf/*/rp_filter /proc/sys/net/ipv4/fib_multipath_hash_policy",
    );
    seen.push_str(&format!("{:?}\n", endpoint_files(root)));
    seen
}

/// installer/try/endpoint's scripts (virtax-install built with `try`) run on `host` as root, with the
/// stand-in systemctl and the veth cards a test may give.
fn endpoint_command(host: &Host, root: &Path, script: &str) -> Output {
    let bin = stand_ins(root);
    std::fs::create_dir_all(root.join("etc/NetworkManager")).expect("a directory");
    host.run_inside(&format!(
        "export PATH={}:$PATH\nendpoint_kinds=veth\n{script}",
        bin.display()
    ))
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_endpoint_up_and_down_for_one_host_say_every_change_in_a_dry_run_and_make_none() {
    if skipped(
        "as_root_endpoint_up_and_down_for_one_host_say_every_change_in_a_dry_run_and_make_none",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("alone");
    let root = TempDir::new().expect("a directory");
    let at = root.path().display().to_string();
    let given = crate::endpoint::Given {
        ssh: String::new(),
        at: AT.parse().expect("an address"),
        number: 4_200_001_021,
        endpoint: ENDPOINT.to_owned(),
        links: vec!["ens-a".to_owned(), "ens-b".to_owned()],
        addresses: None,
    };
    let endpoint = crate::endpoint::judged(&given).expect("an endpoint");
    let env = crate::render::endpoint_env(given.at, &endpoint);
    let before = everything(&host, root.path());

    let dry = endpoint_command(
        &host,
        root.path(),
        &crate::endpoint::up_script(&env, true, &at),
    );
    let said = String::from_utf8_lossy(&dry.stdout).into_owned();
    assert!(
        dry.status.success(),
        "{said}{}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert_eq!(
        everything(&host, root.path()),
        before,
        "a dry run changes nothing: {said}"
    );
    for change in [
        format!("would write {at}/etc/virtax/endpoint.env (mode 0644)"),
        format!("would write {at}/etc/sysctl.d/60-virtax-endpoint.conf (mode 0644)"),
        format!("would write {at}/etc/udev/rules.d/99-virtax-endpoint.rules (mode 0644)"),
        format!("would run ip addr add {ENDPOINT}/32 dev lo label lo:virtax"),
        "would set net/ipv6/conf/ens-a/accept_ra from 1 to 0".to_owned(),
        "would set net/ipv4/conf/all/rp_filter from 1 to 0".to_owned(),
        "would run ip link set dev ens-b mtu 9000".to_owned(),
        "would run systemctl enable virtax-endpoint.service".to_owned(),
    ] {
        assert!(said.contains(&change), "{change}: {said}");
    }
    assert_eq!(
        said.matches("would ").count(),
        said.matches("    taken back: ").count(),
        "every change says how it is taken back: {said}"
    );
    assert!(
        !said.contains("virtax-speaker"),
        "no speaker's unit is written: {said}"
    );
    assert!(
        said.lines().last().is_some_and(
            |line| line.starts_with("dry run: ") && line.ends_with(" changes, none made")
        ),
        "{said}"
    );

    let up = endpoint_command(
        &host,
        root.path(),
        &crate::endpoint::up_script(&env, false, &at),
    );
    assert!(
        up.status.success(),
        "{}",
        String::from_utf8_lossy(&up.stderr)
    );
    assert_eq!(
        host.inside(&probe(root.path(), "ens-a ens-b")),
        "",
        "the host is as its endpoint needs"
    );
    assert!(
        !root
            .path()
            .join("etc/systemd/system/virtax-speaker.service")
            .exists(),
        "and no speaker's unit is written"
    );
    let again = endpoint_command(
        &host,
        root.path(),
        &crate::endpoint::up_script(&env, true, &at),
    );
    assert!(
        String::from_utf8_lossy(&again.stdout).contains("dry run: 2 changes, none made"),
        "once so, a dry run says only the unit's enable and start: {}",
        String::from_utf8_lossy(&again.stdout)
    );

    let prepared = everything(&host, root.path());
    let dry = endpoint_command(&host, root.path(), &crate::endpoint::down_script(true, &at));
    let said = String::from_utf8_lossy(&dry.stdout).into_owned();
    assert!(
        dry.status.success(),
        "{said}{}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert_eq!(
        everything(&host, root.path()),
        prepared,
        "a dry run of down changes nothing: {said}"
    );
    assert!(
        said.contains(&format!(
            "would run ip addr del {ENDPOINT}/32 dev lo label lo:virtax"
        )),
        "{said}"
    );
    assert!(
        said.contains(&format!(
            "would remove {at}/etc/sysctl.d/60-virtax-endpoint.conf"
        )),
        "{said}"
    );

    let down = endpoint_command(
        &host,
        root.path(),
        &crate::endpoint::down_script(false, &at),
    );
    assert!(
        down.status.success(),
        "{}",
        String::from_utf8_lossy(&down.stderr)
    );
    assert_eq!(endpoint_files(root.path()), Vec::<String>::new());
    assert!(!root.path().join("etc/virtax/endpoint.env").exists());
    assert_eq!(host.inside("ip -o -4 addr show label lo:virtax"), "");
}

#[test]
#[ignore = "needs CAP_NET_ADMIN: ./check runs it with sudo"]
fn as_root_endpoint_up_refuses_a_link_in_use_before_it_changes_anything() {
    if skipped(
        "as_root_endpoint_up_refuses_a_link_in_use_before_it_changes_anything",
        &["bond", "veth"],
    ) {
        return;
    }
    let host = Host::new("alonerefused");
    let root = TempDir::new().expect("a directory");
    let at = root.path().display().to_string();
    let given = crate::endpoint::Given {
        ssh: String::new(),
        at: AT.parse().expect("an address"),
        number: 4_200_001_021,
        endpoint: ENDPOINT.to_owned(),
        links: vec!["ens-a".to_owned(), "p0".to_owned()],
        addresses: None,
    };
    let endpoint = crate::endpoint::judged(&given).expect("judged from the file alone");
    let env = crate::render::endpoint_env(given.at, &endpoint);
    let before = everything(&host, root.path());
    for dry_run in [true, false] {
        let up = endpoint_command(
            &host,
            root.path(),
            &crate::endpoint::up_script(&env, dry_run, &at),
        );
        assert!(!up.status.success());
        assert!(
            String::from_utf8_lossy(&up.stderr)
                .contains("the card p0 is a member or the master of another device"),
            "{}",
            String::from_utf8_lossy(&up.stderr)
        );
        assert_eq!(everything(&host, root.path()), before, "nothing is changed");
    }
}
