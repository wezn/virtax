use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::io::Write as _;
use std::net::Ipv4Addr;
use std::process::{Command, Stdio};

use tracing::debug;

use crate::{CardName, Error};

const TABLE: &str = "ip virtax-net";

pub(crate) fn keep(outside: &crate::Outside) -> Result<(), Error> {
    let card = &outside.card;
    // nft maps ports only after a transport is matched: TCP and UDP take
    // their source ports from the span, the rest is translated plainly.
    let within = match &outside.source_ports {
        Some(ports) => format!(
            "add rule {TABLE} out oifname \"{card}\" ip saddr @nets meta l4proto {{ tcp, udp }} masquerade to :{}-{}\n",
            ports.start(),
            ports.end()
        ),
        None => String::new(),
    };
    nft(&format!(
        "table {TABLE} {{\n\
         \tset nets {{ type ipv4_addr; }}\n\
         \tchain out {{ type nat hook postrouting priority srcnat; policy accept; }}\n\
         }}\n\
         flush chain {TABLE} out\n\
         {within}\
         add rule {TABLE} out oifname \"{card}\" ip saddr @nets masquerade\n"
    ))
}

pub(crate) fn translate(addresses: impl IntoIterator<Item = Ipv4Addr>) -> Result<(), Error> {
    let mut ruleset = format!("flush set {TABLE} nets\n");
    let mut elements = String::new();
    for address in addresses {
        let separator = if elements.is_empty() { "" } else { ", " };
        write!(elements, "{separator}{address}").map_err(|_| Error::Nft(String::new()))?;
    }
    if !elements.is_empty() {
        writeln!(ruleset, "add element {TABLE} nets {{ {elements} }}")
            .map_err(|_| Error::Nft(String::new()))?;
    }
    nft(&ruleset)
}

pub(crate) fn remove() -> Result<(), Error> {
    nft(&format!("table {TABLE} {{}}\ndelete table {TABLE}\n"))
}

/// Whether the host has the worker's table as it was last written: the rule
/// that translates what leaves by `card`, and the set holding `nets` and no
/// other. Something else on the host may have wiped it (a flush of every
/// rule); then it is not there, and false is said.
pub(crate) fn holds(card: &CardName, nets: &BTreeSet<Ipv4Addr>) -> Result<bool, Error> {
    let listed = Command::new("nft")
        .args(["-n", "list", "table", "ip", "virtax-net"])
        .output()
        .map_err(|error| Error::Nft(error.to_string()))?;
    if !listed.status.success() {
        return Ok(false);
    }
    let text = String::from_utf8_lossy(&listed.stdout);
    let rule = text.contains(&format!("oifname \"{card}\"")) && text.contains("@nets masquerade");
    Ok(rule && elements(&text) == *nets)
}

/// The addresses nft lists in the set's elements.
fn elements(listed: &str) -> BTreeSet<Ipv4Addr> {
    let Some((_, after)) = listed.split_once("elements = {") else {
        return BTreeSet::new();
    };
    let inside = after.split_once('}').map_or(after, |(inside, _)| inside);
    inside
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter_map(|word| word.parse().ok())
        .collect()
}

pub(crate) fn nft(ruleset: &str) -> Result<(), Error> {
    let failed = |error: std::io::Error| Error::Nft(error.to_string());
    let mut child = Command::new("nft")
        .args(["-f", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(failed)?;
    child
        .stdin
        .take()
        .ok_or_else(|| Error::Nft("nft took no input".to_owned()))?
        .write_all(ruleset.as_bytes())
        .map_err(failed)?;
    let output = child.wait_with_output().map_err(failed)?;
    if !output.status.success() {
        return Err(Error::Nft(
            String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        ));
    }
    debug!(
        lines = ruleset.lines().count(),
        "nftables brought up to date"
    );
    Ok(())
}
