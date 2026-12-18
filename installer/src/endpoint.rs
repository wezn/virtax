//! The test cluster's `endpoint` command, reached through installer/try/endpoint and built only with
//! the feature `try`, never in a release: one host brought to its endpoint in a fabric, or taken back
//! from it, with none of the rest of an install, for a cluster whose nodes another tool runs. The
//! spec has no such command; a real cluster's hosts are brought to their endpoints by `up`. It judges the
//! endpoint as `up` does, refuses a host as `up`'s preflight does before it changes anything, and
//! then runs install-node.sh's own endpoint functions on the host. With `--dry-run` every change is
//! said, with how `endpoint down` takes it back, and none is made.

use std::net::{IpAddr, Ipv4Addr};

use anyhow::{Context, Result};
use virtax_fabric_endpoint::{Block, Endpoint, Judged, Number, Said};

use crate::spec::MACHINE_ADDRESSES;
use crate::ssh::shell_quote;
use crate::up::install_node_function;
#[cfg(feature = "try")]
use {crate::render::endpoint_env, crate::ssh, crate::up::links_check, anyhow::bail};

/// What `endpoint up` is given of one host's endpoint.
pub struct Given {
    #[cfg_attr(
        not(feature = "try"),
        expect(dead_code, reason = "read by the try tool's command alone")
    )]
    pub ssh: String,
    pub at: Ipv4Addr,
    pub number: i64,
    pub endpoint: String,
    pub links: Vec<String>,
    pub addresses: Option<String>,
}

/// The endpoint `given` describes, judged by the one rule a worker's configuration is judged by.
pub(crate) fn judged(given: &Given) -> Result<Endpoint> {
    let addresses = given.addresses.as_deref().unwrap_or(MACHINE_ADDRESSES);
    let machines = Block::parse(addresses)
        .with_context(|| format!("--addresses ({addresses:?}) is not a block of IPv4 addresses"))?;
    virtax_fabric_endpoint::endpoint(
        Said {
            number: Some(Number::Whole(given.number)),
            endpoint: Some(&given.endpoint),
            links: &given.links,
        },
        Judged {
            node: IpAddr::V4(given.at),
            machines,
        },
    )
    .map_err(|wrong| {
        anyhow::anyhow!(
            "the endpoint given does not describe an endpoint in a fabric, and nothing is changed: {wrong} ({})",
            wrong.why()
        )
    })
}

/// install-node.sh's functions an endpoint's bringing about and taking back run with.
const FUNCTIONS: &[&str] = &[
    "say",
    "put_whole",
    "put_text",
    "endpoint_reached",
    "endpoint_routes",
    "endpoint_carried",
    "endpoint_networkd",
    "endpoint_refused",
    "endpoint_settings",
    "endpoint_set",
    "endpoint_take_in",
    "endpoint_sysctl",
    "endpoint_link_up",
    "endpoint_up",
    "endpoint_unit",
    "endpoint_udev",
    "endpoint_networkmanager",
    "endpoint_release",
    "endpoint_speaker_unit",
    "endpoint_links_marked",
    "endpoint_left",
    "endpoint_take_back_link",
    "take_back_endpoint",
    "endpoint_program_functions",
    "endpoint_program",
    "ensure_endpoint",
];

/// A dry run's stand-ins for everything that changes a host: each says the change and how
/// `endpoint down` takes it back, and makes none; what only reads runs as it is.
const DRY: &str = r#"
endpoint_functions=$(endpoint_program_functions)
exec 3>&1
counted=$(mktemp)
trap 'command rm -f "$counted" "${endpoint_env:-}"' EXIT
say() { echo "after these changes: $*"; }
change() {
    printf . >>"$counted"
    printf 'would %s\n    taken back: %s\n' "$1" "$2" >&3
}
put_text() {
    local dest=$1 mode=$2 text=$3
    if [ -f "$dest" ] && printf '%s' "$text" | cmp -s - "$dest" && [ "$(stat -c '%a' "$dest")" = "${mode#0}" ]; then
        return 0
    fi
    change "write $dest (mode $mode)" "endpoint down removes it"
}
endpoint_set() {
    change "set ${1#/proc/sys/} from $(cat "$1") to $2" "it stays until the host restarts: endpoint down leaves the links' settings and the check the other cards were given as they are, and the host's own settings apply again at its next start"
}
ip() {
    case " $* " in
    *" addr add "*) change "run ip $*" "endpoint down takes the address off" ;;
    *" addr del "*) change "run ip $*" "it is an address under virtax's own label: not put back" ;;
    *" mtu "*) change "run ip $*" "endpoint down leaves the link's size; the card has its own again at the host's next start" ;;
    *" add "* | *" del "* | *" set "* | *" flush "*) change "run ip $*" "endpoint down leaves the link up, as a card with nothing on it" ;;
    *) command ip "$@" ;;
    esac
}
systemctl() {
    change "run systemctl $*" "endpoint down stops, disables and removes virtax-endpoint.service"
}
nmcli() {
    change "run nmcli $*" "NetworkManager takes the card again at its next start, once endpoint down has removed the mark"
}
rm() {
    change "remove ${*: -1}" "not put back"
}
endpoint_take_back_link() {
    change "take the link $1 back (its mark removed: it is no longer the endpoint's)" "not put back"
}
"#;

fn host_functions() -> String {
    FUNCTIONS
        .iter()
        .map(|name| install_node_function(name).unwrap_or_default())
        .collect()
}

/// The script that brings a host to the endpoint `env` (install-node.sh's endpoint file) gives, as
/// root, with what it writes under `root` (the host's own root, or a test's directory).
pub(crate) fn up_script(env: &str, dry_run: bool, root: &str) -> String {
    let mut script = format!(
        "set -euo pipefail\nrole=worker\nrestart_speaker=0\nendpoint_speaker=0\nendpoint_root={}\n{}",
        shell_quote(root),
        host_functions()
    );
    let env = shell_quote(env);
    if dry_run {
        script.push_str(DRY);
        script.push_str(&format!(
            "endpoint_env=$(mktemp)\nprintf '%s' {env} >\"$endpoint_env\"\n\
             put_text \"$endpoint_root/etc/virtax/endpoint.env\" 0644 {env}\nensure_endpoint\n\
             echo \"dry run: $(wc -c <\"$counted\") changes, none made\"\n"
        ));
    } else {
        script.push_str(&format!(
            "mkdir -p \"$endpoint_root/etc/virtax\"\nput_text \"$endpoint_root/etc/virtax/endpoint.env\" 0644 {env}\nensure_endpoint\n"
        ));
    }
    script
}

/// The script that takes a host back from its endpoint, as root, under `root`. A speaker that runs
/// is the worker's: the host is not taken back from under it.
pub(crate) fn down_script(dry_run: bool, root: &str) -> String {
    let mut script = format!(
        "set -euo pipefail\nrole=worker\nendpoint_root={}\n{}",
        shell_quote(root),
        host_functions()
    );
    script.push_str(
        "running=$(systemctl list-units --no-legend --state=active 'virtax-speaker*' 2>/dev/null | awk '{print $1}' | tr '\\n' ' ')\n\
         if [ -n \"$running\" ]; then echo \"a speaker runs on this host ($running): stop the worker and its speaker first; nothing is taken back\" >&2; exit 1; fi\n",
    );
    if dry_run {
        script.push_str(DRY);
    }
    script.push_str(
        "take_back_endpoint\n[ ! -e \"$endpoint_root/etc/virtax/endpoint.env\" ] || rm -f \"$endpoint_root/etc/virtax/endpoint.env\"\n",
    );
    if dry_run {
        script.push_str("echo \"dry run: $(wc -c <\"$counted\") changes, none made\"\n");
    }
    script
}

#[cfg(feature = "try")]
/// `endpoint up`: the host refused before anything changes, as `up`'s preflight refuses it, then
/// brought to its endpoint, or with `dry_run` each change said.
pub async fn up(given: &Given, dry_run: bool) -> Result<()> {
    let endpoint = judged(given)?;
    let check = format!("set -eu\n{}", links_check(given.at, &endpoint));
    ssh::run_stdin(&given.ssh, "sh -s", check.as_bytes())
        .await
        .with_context(|| {
            format!(
                "{} cannot be this endpoint, and nothing of it is changed",
                given.ssh
            )
        })?;
    println!(
        "virtax-install: {} can be the endpoint {} on the links {}{}",
        given.ssh,
        endpoint.address,
        given.links.join(" "),
        if dry_run {
            "; a dry run: nothing is changed"
        } else {
            ""
        }
    );
    let script = up_script(&endpoint_env(given.at, &endpoint), dry_run, "");
    let output = ssh::run_stdin(&given.ssh, "sudo bash -s", script.as_bytes())
        .await
        .with_context(|| format!("bringing {} to its endpoint", given.ssh))?;
    print!("{}", output.stdout);
    Ok(())
}

#[cfg(feature = "try")]
/// `endpoint down`: the host taken back from its endpoint, or with `dry_run` each change said.
pub async fn down(target: &str, dry_run: bool) -> Result<()> {
    if target.trim().is_empty() {
        bail!("--ssh names the host");
    }
    let output = ssh::run_stdin(target, "sudo bash -s", down_script(dry_run, "").as_bytes())
        .await
        .with_context(|| format!("taking {target} back from its endpoint"))?;
    print!("{}", output.stdout);
    Ok(())
}
