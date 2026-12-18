use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use clap::Args;

use crate::failure::Failure;

#[derive(Args, Clone, Debug, Default)]
pub struct Describe {
    #[arg(
        long,
        help = "what to call it; any number of things may have the same name"
    )]
    pub name: Option<String>,
    #[arg(long, value_parser = pair, help = "a label, key=value; give it once for each label")]
    pub label: Vec<(String, String)>,
    #[arg(long, help = "a tag; give it once for each tag")]
    pub tag: Vec<String>,
}

#[derive(Args, Clone, Debug, Default)]
pub struct Redescribe {
    #[command(flatten)]
    pub describe: Describe,
    #[arg(long, help = "take every label away")]
    pub no_labels: bool,
    #[arg(long, help = "take every tag away")]
    pub no_tags: bool,
}

#[derive(Args, Clone, Debug, Default)]
pub struct Connect {
    #[arg(
        long,
        help = "connect it to this routed network of an EVPN fabric, by its number there, such as 10042; whoever runs the fabric gives it. Needs --evpn-import and --evpn-export, and a range"
    )]
    pub evpn_vni: Option<u32>,
    #[command(flatten)]
    pub targets: Reconnect,
}

#[derive(Args, Clone, Debug, Default)]
pub struct Reconnect {
    #[arg(
        long,
        value_parser = target,
        help = "a route target it takes routes in by, such as 65000:10042; give it once for each"
    )]
    pub evpn_import: Vec<String>,
    #[arg(
        long,
        value_parser = target,
        help = "a route target its own routes carry, such as 65000:10042; give it once for each"
    )]
    pub evpn_export: Vec<String>,
}

/// What a network is connected to: nothing when none of the three flags is
/// given, the evpn kind with the number and both lists of targets, each in
/// the order given, when all three are, and otherwise the failure that names
/// what is missing. None of them is ever filled in from another.
pub fn connecting(flags: Connect) -> Result<Option<virtax::Extern>, Failure> {
    let Reconnect {
        evpn_import: import,
        evpn_export: export,
    } = flags.targets;
    let lacks: Vec<&str> = [
        ("--evpn-vni", flags.evpn_vni.is_none()),
        ("--evpn-import", import.is_empty()),
        ("--evpn-export", export.is_empty()),
    ]
    .into_iter()
    .filter_map(|(flag, missing)| missing.then_some(flag))
    .collect();
    match (flags.evpn_vni, lacks.len()) {
        (None, 3) => Ok(None),
        (Some(vni), 0) => Ok(Some(virtax::Extern::Evpn(virtax::Evpn {
            vni,
            import,
            export,
        }))),
        _ => Err(Failure::invalid(
            "a network is connected to an EVPN fabric with its number there and its targets together",
        )
        .detail("lacks", lacks)),
    }
}

/// What of a connected network's targets changes: nothing when neither list
/// is given, and otherwise each list that is, whole, the other left as it is.
pub fn reconnecting(flags: Reconnect) -> Option<virtax::ExternChange> {
    if flags.evpn_import.is_empty() && flags.evpn_export.is_empty() {
        return None;
    }
    Some(virtax::ExternChange::Evpn(virtax::EvpnChange {
        import: (!flags.evpn_import.is_empty()).then_some(flags.evpn_import),
        export: (!flags.evpn_export.is_empty()).then_some(flags.evpn_export),
    }))
}

/// A route target as it was written: two whole numbers with a colon between,
/// either a number up to 65535 and then one up to 4294967295, or a number up to
/// 4294967295 and then one up to 65535; the one rule, the fabric's names'.
pub fn target(word: &str) -> Result<String, String> {
    match virtax_fabric_names::is_target(word) {
        true => Ok(word.to_owned()),
        false => Err(format!(
            "'{word}' is not a route target: two whole numbers with a colon between, a number up to 65535 and then one up to 4294967295 or a number up to 4294967295 and then one up to 65535, such as 65000:10042"
        )),
    }
}

#[derive(Args, Clone, Debug, Default)]
pub struct Filter {
    #[arg(long, help = "only those with this very name")]
    pub name: Option<String>,
    #[arg(long, value_parser = pair, help = "only those with this label, key=value; give it once for each label, and each must match")]
    pub label: Vec<(String, String)>,
    #[arg(
        long,
        help = "only those with this tag; give it once for each tag, and each must match"
    )]
    pub tag: Vec<String>,
}

pub fn pair(word: &str) -> Result<(String, String), String> {
    match word.split_once('=') {
        Some((key, value)) if !key.is_empty() => Ok((key.to_owned(), value.to_owned())),
        _ => Err(format!("'{word}' is not key=value")),
    }
}

#[derive(Args, Clone, Debug, Default)]
pub struct Inner {
    #[arg(long, value_parser = pair, help = "a variable, NAME=VALUE; give it once for each variable")]
    pub env: Vec<(String, String)>,
    #[arg(long, value_parser = pair, help = "a variable whose value is a secret's, NAME=STORE/SECRET; give it once for each variable")]
    pub env_secret: Vec<(String, String)>,
    #[arg(
        long,
        help = "every secret of a store as a variable of the secret's name; give it once for each store"
    )]
    pub env_from: Vec<String>,
    #[arg(
        long,
        value_parser = secret_file,
        help = "a secret as a file inside the machine, PATH=STORE/SECRET, or PATH=STORE/SECRET:MODE with the mode in octal, such as /run/secrets/db=sto_1/DB:0400; 0644 unless given; give it once for each file"
    )]
    pub file: Vec<SecretFileWord>,
}

#[derive(Args, Clone, Debug, Default)]
pub struct Services {
    #[arg(long, value_parser = pair, help = "a guest service's config, SERVICE=JSON; give it once for each service that takes one")]
    pub config: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretRef {
    pub store: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortTarget {
    pub machine: String,
    pub net: String,
    pub port: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostTarget {
    pub machine: String,
    pub port: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ports {
    One(u16),
    Span(u16, u16),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Allow,
    Deny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Tcp,
    Udp,
    Icmp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    pub action: Action,
    pub block: String,
    pub protocol: Option<Protocol>,
    pub ports: Vec<Ports>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockDevice {
    pub name: String,
    pub disk: String,
    pub mount_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EgressWord {
    All,
    None,
    Rule(Rule),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NetDevice {
    pub name: String,
    pub network: String,
    pub address: Option<String>,
}

const KIB: u64 = 1024;

fn number(digits: &str) -> Option<u64> {
    (!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

fn split_number(word: &str) -> (&str, &str) {
    let end = word
        .find(|letter: char| !letter.is_ascii_digit())
        .unwrap_or(word.len());
    word.split_at(end)
}

pub fn size(word: &str) -> Result<u64, String> {
    let wrong = || format!("'{word}' is not a size, such as 512MiB or 20G");
    let (digits, unit) = split_number(word);
    let amount = number(digits).ok_or_else(wrong)?;
    let power = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "kib" | "k" => 1,
        "mib" | "m" => 2,
        "gib" | "g" => 3,
        "tib" | "t" => 4,
        _ => return Err(wrong()),
    };
    amount
        .checked_mul(KIB.pow(power))
        .ok_or_else(|| format!("'{word}' is too large a size"))
}

pub fn brief(word: &str) -> Result<Duration, String> {
    let wrong = || format!("'{word}' is not a short span of time, such as 50ms, 250ms or 1s");
    let (digits, unit) = split_number(word);
    let amount = number(digits).ok_or_else(wrong)?;
    match unit {
        "ms" => Ok(Duration::from_millis(amount)),
        "s" => amount
            .checked_mul(1000)
            .map(Duration::from_millis)
            .ok_or_else(wrong),
        _ => Err(wrong()),
    }
}

pub fn span(word: &str) -> Result<u64, String> {
    let wrong = || format!("'{word}' is not a span of time, such as 30s, 10m or 1h30m");
    if let Some(seconds) = number(word) {
        return Ok(seconds);
    }
    let mut rest = word;
    let mut total: u64 = 0;
    if rest.is_empty() {
        return Err(wrong());
    }
    while !rest.is_empty() {
        let (digits, after) = split_number(rest);
        let amount = number(digits).ok_or_else(wrong)?;
        let mut letters = after.chars();
        let unit = match letters.next() {
            Some('s') => 1,
            Some('m') => 60,
            Some('h') => 3600,
            Some('d') => 86_400,
            _ => return Err(wrong()),
        };
        rest = letters.as_str();
        total = amount
            .checked_mul(unit)
            .and_then(|seconds| total.checked_add(seconds))
            .ok_or_else(|| format!("'{word}' is too long a span of time"))?;
    }
    Ok(total)
}

pub fn time(word: &str) -> Result<jiff::Timestamp, String> {
    if let Ok(at) = word.parse::<jiff::Timestamp>() {
        return Ok(at);
    }
    let seconds = span(word).map_err(|_| {
        format!("'{word}' is not a time, such as 2026-12-31T00:00:00Z, or a span of time from now, such as 30d")
    })?;
    i64::try_from(seconds)
        .ok()
        .and_then(|seconds| jiff::SignedDuration::from_secs(seconds).try_into().ok())
        .and_then(|later: jiff::Span| jiff::Timestamp::now().checked_add(later).ok())
        .ok_or_else(|| format!("'{word}' is too far from now"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretFileWord {
    pub path: String,
    pub secret: SecretRef,
    pub mode: Option<u32>,
}

pub fn secret_file(word: &str) -> Result<SecretFileWord, String> {
    let (path, rest) = word
        .split_once('=')
        .filter(|(path, _)| !path.is_empty())
        .ok_or_else(|| {
            format!("'{word}' is not a secret's file, written PATH=STORE/SECRET or PATH=STORE/SECRET:MODE")
        })?;
    let (secret_word, mode) = match rest.rsplit_once(':') {
        Some((secret_word, mode)) => {
            let read = (!mode.is_empty() && mode.bytes().all(|digit| matches!(digit, b'0'..=b'7')))
                .then(|| u32::from_str_radix(mode, 8).ok())
                .flatten()
                .ok_or_else(|| {
                    format!("'{mode}' in '{word}' is not a mode in octal, such as 0400")
                })?;
            (secret_word, Some(read))
        }
        None => (rest, None),
    };
    Ok(SecretFileWord {
        path: path.to_owned(),
        secret: secret(secret_word)?,
        mode,
    })
}

pub fn secret(word: &str) -> Result<SecretRef, String> {
    match word.split_once('/') {
        Some((store, name)) if !store.is_empty() && !name.is_empty() => Ok(SecretRef {
            store: store.to_owned(),
            name: name.to_owned(),
        }),
        _ => Err(format!("'{word}' is not a secret, written STORE/NAME")),
    }
}

fn port(digits: &str) -> Option<u16> {
    number(digits)
        .and_then(|port| u16::try_from(port).ok())
        .filter(|port| *port != 0)
}

pub fn port_target(word: &str) -> Result<PortTarget, String> {
    let wrong = || format!("'{word}' is not a port of a machine's net, written MACHINE:NET:PORT");
    let mut parts = word.split(':');
    let (Some(machine), Some(net), Some(digits), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(wrong());
    };
    if machine.is_empty() || net.is_empty() {
        return Err(wrong());
    }
    let port = port(digits)
        .ok_or_else(|| format!("'{digits}' in '{word}' is not a port from 1 to 65535"))?;
    Ok(PortTarget {
        machine: machine.to_owned(),
        net: net.to_owned(),
        port,
    })
}

pub fn host_target(word: &str) -> Result<HostTarget, String> {
    let Some((machine, digits)) = word
        .rsplit_once(':')
        .filter(|(machine, _)| !machine.is_empty())
    else {
        return Err(format!(
            "'{word}' is not a port of a machine, written MACHINE:PORT"
        ));
    };
    let port = port(digits)
        .ok_or_else(|| format!("'{digits}' in '{word}' is not a port from 1 to 65535"))?;
    Ok(HostTarget {
        machine: machine.to_owned(),
        port,
    })
}

pub fn ports(word: &str) -> Result<Ports, String> {
    let wrong =
        || format!("'{word}' is not a port from 1 to 65535, or a span of ports such as 8000-8099");
    match word.split_once('-') {
        None => port(word).map(Ports::One).ok_or_else(wrong),
        Some((first, last)) => match (port(first), port(last)) {
            (Some(first), Some(last)) if first <= last => Ok(Ports::Span(first, last)),
            (Some(_), Some(_)) => Err(format!("'{word}' ends before it starts")),
            _ => Err(wrong()),
        },
    }
}

pub fn rule(word: &str) -> Result<Rule, String> {
    let wrong = || {
        format!(
            "'{word}' is not a rule, such as 'deny 0.0.0.0/0 tcp 25' or 'allow 10.0.0.0/8 tcp 80,443,8000-8099'"
        )
    };
    let mut parts = word.split_whitespace();
    let action = match parts.next() {
        Some("allow") => Action::Allow,
        Some("deny") => Action::Deny,
        Some(other) => return Err(format!("'{other}' in '{word}' is not allow or deny")),
        None => return Err(wrong()),
    };
    let block = block(parts.next().ok_or_else(wrong)?)?;
    let protocol = match parts.next() {
        None => None,
        Some("tcp") => Some(Protocol::Tcp),
        Some("udp") => Some(Protocol::Udp),
        Some("icmp") => Some(Protocol::Icmp),
        Some(other) => return Err(format!("'{other}' in '{word}' is not tcp, udp or icmp")),
    };
    let ports = match parts.next() {
        None => Vec::new(),
        Some(_) if protocol == Some(Protocol::Icmp) => {
            return Err(format!("'{word}' gives ports for icmp, which has none"));
        }
        Some(list) => list.split(',').map(ports).collect::<Result<_, _>>()?,
    };
    if parts.next().is_some() {
        return Err(wrong());
    }
    Ok(Rule {
        action,
        block,
        protocol,
        ports,
    })
}

pub fn egress_word(word: &str) -> Result<(String, EgressWord), String> {
    let wrong = || {
        format!("'{word}' is not what a net may send out, written NET=all, NET=none or NET=RULE")
    };
    let (net, said) = word.split_once('=').ok_or_else(wrong)?;
    if net.is_empty() {
        return Err(wrong());
    }
    let said = match said {
        "all" => EgressWord::All,
        "none" => EgressWord::None,
        rule_word => EgressWord::Rule(rule(rule_word)?),
    };
    Ok((net.to_owned(), said))
}

pub fn block_device(word: &str) -> Result<BlockDevice, String> {
    let wrong = || format!("'{word}' is not a block, written NAME=DISK or NAME=DISK:PATH");
    let (name, rest) = word.split_once('=').ok_or_else(wrong)?;
    let (disk, mount_at) = match rest.split_once(':') {
        Some((disk, path)) if !path.is_empty() => (disk, Some(path.to_owned())),
        Some(_) => return Err(wrong()),
        None => (rest, None),
    };
    if name.is_empty() || disk.is_empty() {
        return Err(wrong());
    }
    Ok(BlockDevice {
        name: name.to_owned(),
        disk: disk.to_owned(),
        mount_at,
    })
}

pub fn net_device(word: &str) -> Result<NetDevice, String> {
    let wrong = || format!("'{word}' is not a net, written NAME=NETWORK or NAME=NETWORK:ADDRESS");
    let (name, rest) = word.split_once('=').ok_or_else(wrong)?;
    let (network, address) = match rest.split_once(':') {
        Some((network, address)) => {
            address
                .parse::<Ipv4Addr>()
                .map_err(|_| format!("'{address}' in '{word}' is not an IPv4 address"))?;
            (network, Some(address.to_owned()))
        }
        None => (rest, None),
    };
    if name.is_empty() || network.is_empty() {
        return Err(wrong());
    }
    Ok(NetDevice {
        name: name.to_owned(),
        network: network.to_owned(),
        address,
    })
}

pub fn block(word: &str) -> Result<String, String> {
    let wrong = || {
        format!(
            "'{word}' is not addresses, written as an address and a prefix length, such as 203.0.113.0/24"
        )
    };
    let (address, prefix) = match word.split_once('/') {
        Some((address, prefix)) => (address, Some(prefix)),
        None => (word, None),
    };
    let longest = match address.parse::<IpAddr>().map_err(|_| wrong())? {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    };
    match prefix {
        None => Ok(word.to_owned()),
        Some(prefix) => match number(prefix) {
            Some(length) if length <= longest => Ok(word.to_owned()),
            _ => Err(wrong()),
        },
    }
}

pub fn bits(word: &str) -> Result<u32, String> {
    let wrong = || format!("'{word}' is not permission bits in octal, such as 644 or 0755");
    if word.is_empty()
        || word.len() > 4
        || !word.bytes().all(|digit| (b'0'..=b'7').contains(&digit))
    {
        return Err(wrong());
    }
    u32::from_str_radix(word, 8).map_err(|_| wrong())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(size("512"), Ok(512));
        assert_eq!(size("512B"), Ok(512));
        assert_eq!(size("512MiB"), Ok(512 << 20));
        assert_eq!(size("20G"), Ok(20 << 30));
        assert_eq!(size("1K"), Ok(1024));
        assert_eq!(size("2TiB"), Ok(2 << 40));
        assert_eq!(size("2g"), Ok(2 << 30));
        assert_eq!(size("2gib"), Ok(2 << 30));
        assert_eq!(size("512mib"), Ok(512 << 20));
        assert_eq!(size("512MIB"), Ok(512 << 20));
        assert_eq!(size("4k"), Ok(4096));
        assert_eq!(size("1t"), Ok(1 << 40));
        assert_eq!(size("7b"), Ok(7));
        assert!(size("2gb").is_err());
        assert!(size("1.5G").is_err());
        assert!(size("G").is_err());
        assert!(size("20GB").is_err());
        assert!(size("").is_err());
        assert!(size("99999999999T").is_err());
        assert!(size("20X").unwrap_err().contains("'20X'"));
    }

    #[test]
    fn spans() {
        assert_eq!(span("90"), Ok(90));
        assert_eq!(span("90s"), Ok(90));
        assert_eq!(span("10m"), Ok(600));
        assert_eq!(span("1h30m"), Ok(5400));
        assert_eq!(span("7d"), Ok(604_800));
        assert_eq!(span("1d2h3m4s"), Ok(93_784));
        assert!(span("").is_err());
        assert!(span("h").is_err());
        assert!(span("1h30").is_err());
        assert!(span("1w").unwrap_err().contains("'1w'"));
    }

    #[test]
    fn times() {
        assert_eq!(
            time("2026-12-31T00:00:00Z"),
            Ok("2026-12-31T00:00:00Z".parse().unwrap())
        );
        let later = time("30d").unwrap();
        let expected = jiff::Timestamp::now().as_second() + 30 * 86_400;
        assert!((later.as_second() - expected).abs() < 5);
        assert!(time("tomorrow").unwrap_err().contains("'tomorrow'"));
    }

    #[test]
    fn pairs() {
        assert_eq!(pair("a=b=c"), Ok(("a".into(), "b=c".into())));
        assert_eq!(pair("a="), Ok(("a".into(), String::new())));
        assert!(pair("a").is_err());
        assert!(pair("=b").is_err());
    }

    #[test]
    fn secrets() {
        assert_eq!(
            secret("s-1/db/password"),
            Ok(SecretRef {
                store: "s-1".into(),
                name: "db/password".into()
            })
        );
        assert!(secret("nostore").is_err());
        assert!(secret("/name").is_err());
        assert!(secret("store/").is_err());
    }

    #[test]
    fn port_targets() {
        assert_eq!(
            port_target("m-7f3a:eth0:8080"),
            Ok(PortTarget {
                machine: "m-7f3a".into(),
                net: "eth0".into(),
                port: 8080
            })
        );
        assert!(port_target("m-7f3a:8080").is_err());
        assert!(port_target("m:n:0").is_err());
        assert!(port_target("m:n:70000").is_err());
        assert!(port_target("m:n:1:2").is_err());
    }

    #[test]
    fn host_targets() {
        assert_eq!(
            host_target("m-7f3a:8080"),
            Ok(HostTarget {
                machine: "m-7f3a".into(),
                port: 8080
            })
        );
        assert_eq!(host_target("a:b:22").map(|to| to.machine), Ok("a:b".into()));
        assert!(host_target("m-7f3a").is_err());
        assert!(host_target(":80").is_err());
    }

    #[test]
    fn port_spans() {
        assert_eq!(ports("8080"), Ok(Ports::One(8080)));
        assert_eq!(ports("8000-8099"), Ok(Ports::Span(8000, 8099)));
        assert!(ports("8099-8000").is_err());
        assert!(ports("0").is_err());
        assert!(ports("a-b").is_err());
    }

    #[test]
    fn rules() {
        assert_eq!(
            rule("allow 10.0.0.0/8 tcp 80,443,8000-8099"),
            Ok(Rule {
                action: Action::Allow,
                block: "10.0.0.0/8".into(),
                protocol: Some(Protocol::Tcp),
                ports: vec![Ports::One(80), Ports::One(443), Ports::Span(8000, 8099)],
            })
        );
        assert_eq!(
            rule("deny 0.0.0.0/0"),
            Ok(Rule {
                action: Action::Deny,
                block: "0.0.0.0/0".into(),
                protocol: None,
                ports: Vec::new(),
            })
        );
        assert_eq!(
            rule("deny 1.2.3.4 icmp").map(|rule| rule.protocol),
            Ok(Some(Protocol::Icmp))
        );
        assert!(rule("permit 0.0.0.0/0").is_err());
        assert!(rule("deny").is_err());
        assert!(rule("deny 0.0.0.0/0 sctp").is_err());
        assert!(rule("deny 0.0.0.0/0 icmp 8").is_err());
        assert!(rule("deny 0.0.0.0/0 tcp 25 more").is_err());
        assert!(rule("deny 0.0.0.0/99").is_err());
    }

    #[test]
    fn block_devices() {
        assert_eq!(
            block_device("data=d-1"),
            Ok(BlockDevice {
                name: "data".into(),
                disk: "d-1".into(),
                mount_at: None
            })
        );
        assert_eq!(
            block_device("data=d-1:/var/lib/data").map(|device| device.mount_at),
            Ok(Some("/var/lib/data".into()))
        );
        assert!(block_device("data").is_err());
        assert!(block_device("=d-1").is_err());
        assert!(block_device("data=d-1:").is_err());
    }

    #[test]
    fn net_devices() {
        assert_eq!(
            net_device("eth0=n-1"),
            Ok(NetDevice {
                name: "eth0".into(),
                network: "n-1".into(),
                address: None
            })
        );
        assert_eq!(
            net_device("eth0=n-1:10.0.0.5").map(|device| device.address),
            Ok(Some("10.0.0.5".into()))
        );
        assert!(net_device("eth0=n-1:nowhere").is_err());
        assert!(net_device("eth0").is_err());
    }

    #[test]
    fn egress_words() {
        assert_eq!(
            egress_word("eth0=all"),
            Ok(("eth0".into(), EgressWord::All))
        );
        assert_eq!(
            egress_word("eth0=none"),
            Ok(("eth0".into(), EgressWord::None))
        );
        assert!(matches!(
            egress_word("eth0=deny 0.0.0.0/0 tcp 25"),
            Ok((net, EgressWord::Rule(_))) if net == "eth0"
        ));
        assert!(egress_word("eth0=maybe").is_err());
        assert!(egress_word("=none").is_err());
        assert!(egress_word("none").is_err());
    }

    #[test]
    fn blocks() {
        assert_eq!(block("203.0.113.0/24"), Ok("203.0.113.0/24".into()));
        assert_eq!(block("203.0.113.7"), Ok("203.0.113.7".into()));
        assert_eq!(block("2001:db8::/32"), Ok("2001:db8::/32".into()));
        assert!(block("203.0.113.0/33").is_err());
        assert!(block("somewhere").is_err());
    }

    #[test]
    fn permission_bits() {
        assert_eq!(bits("644"), Ok(0o644));
        assert_eq!(bits("0755"), Ok(0o755));
        assert!(bits("8").is_err());
        assert!(bits("12345").is_err());
        assert!(bits("").is_err());
    }
}

#[cfg(test)]
mod brief_tests;
