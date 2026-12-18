use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, Ipv6Addr};
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::apply::public::Block;

mod endpoint;
mod reserved;
use crate::node::{Control, NodeAddress, NodeName};
pub use endpoint::{AsNumber, Endpoint, EvpnSaid, EvpnUnusable, Link, NotAnEndpoint};
pub use reserved::{Reserved, RouteTarget, Vni};

macro_rules! name {
    ($($name:ident),* $(,)?) => {$(
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(name: String) -> Self {
                Self(name)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    )*};
}

name!(
    RangeName,
    AddressBlock,
    OutsideAddress,
    DnsName,
    ServiceName,
    MachineAddress,
    ImageName,
    IssuerName,
    Pem,
    StoreId,
    SecretName,
);

macro_rules! hidden {
    ($($name:ident),* $(,)?) => {$(
        #[derive(Clone, PartialEq, Eq, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn expose(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(concat!(stringify!($name), "(..)"))
            }
        }
    )*};
}

hidden!(SecretKey, NodeKey, ClientSecret, AccountKeyId, AccountKey);

impl SecretKey {
    pub(crate) fn made(text: String) -> Self {
        Self(text)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(transparent)]
pub struct Seconds(pub u64);

/// A span in seconds that may be a fraction, such as 0.05.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct Span(pub f64);

impl Eq for Span {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RangeUse {
    Ports,
    Hosts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "WrittenPorts")]
pub struct Ports {
    first: NonZeroU16,
    last: NonZeroU16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenPorts {
    from: NonZeroU16,
    to: NonZeroU16,
}

#[derive(Debug, thiserror::Error)]
#[error("a span of ports from {from} to {to}: its first port is after its last")]
pub struct Backwards {
    from: u16,
    to: u16,
}

impl TryFrom<WrittenPorts> for Ports {
    type Error = Backwards;

    fn try_from(written: WrittenPorts) -> Result<Self, Backwards> {
        if written.from > written.to {
            return Err(Backwards {
                from: written.from.get(),
                to: written.to.get(),
            });
        }
        Ok(Self {
            first: written.from,
            last: written.to,
        })
    }
}

impl Ports {
    pub fn first(self) -> u16 {
        self.first.get()
    }

    pub fn last(self) -> u16 {
        self.last.get()
    }
}

/// How the answers to what arrives at a range's public ports leave.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AnswersLeave {
    /// Back, wrapped, to the ingress node that holds the address, and out
    /// from it: as before.
    #[default]
    ThroughIngress,
    /// Out through the card of the worker the machine is on, under the
    /// public port's address and port.
    FromWorker,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "WrittenRange")]
pub struct RangeConfig {
    pub name: RangeName,
    pub r#use: RangeUse,
    pub blocks: Vec<AddressBlock>,
    pub only: Option<Vec<Ports>>,
    /// How the answers to what arrives at its public ports leave: in a range
    /// for ports only. A node of a build that does not know the key refuses
    /// a configuration that has it, so it is written only once every node
    /// runs a build that does.
    pub answers: AnswersLeave,
    /// The largest TCP segment, in bytes, a caller may offer a machine as it
    /// opens a connection through one of its public ports: in a range for
    /// ports only. Written only once every node runs a build that knows the
    /// key, as answers.
    pub largest_segment: u16,
}

/// The largest TCP segment a caller may offer through a range for ports
/// that does not say.
pub const DEFAULT_LARGEST_SEGMENT: u16 = 1360;

/// The smallest largest segment a range may set: what every IPv4 host must
/// take (RFC 1122).
pub const SMALLEST_LARGEST_SEGMENT: u16 = 536;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenRange {
    name: RangeName,
    r#use: RangeUse,
    blocks: Vec<AddressBlock>,
    #[serde(default, deserialize_with = "spans")]
    only: Option<Vec<Ports>>,
    #[serde(default)]
    answers: Option<AnswersLeave>,
    #[serde(default)]
    largest_segment: Option<u16>,
}

impl TryFrom<WrittenRange> for RangeConfig {
    type Error = String;

    fn try_from(written: WrittenRange) -> Result<Self, String> {
        if written.r#use == RangeUse::Hosts && written.answers.is_some() {
            return Err(format!(
                "range {} is for hosts, whose answers leave from where the host listens: answers is only for a range for ports",
                written.name.as_str()
            ));
        }
        if written.r#use == RangeUse::Hosts && written.largest_segment.is_some() {
            return Err(format!(
                "range {} is for hosts: largest_segment is only for a range for ports",
                written.name.as_str()
            ));
        }
        if let Some(bytes) = written.largest_segment
            && bytes < SMALLEST_LARGEST_SEGMENT
        {
            return Err(format!(
                "range {} sets largest_segment {bytes}, below {SMALLEST_LARGEST_SEGMENT}, the least every IPv4 host takes",
                written.name.as_str()
            ));
        }
        Ok(Self {
            name: written.name,
            r#use: written.r#use,
            blocks: written.blocks,
            only: written.only,
            answers: written.answers.unwrap_or_default(),
            largest_segment: written.largest_segment.unwrap_or(DEFAULT_LARGEST_SEGMENT),
        })
    }
}

fn spans<'de, D: serde::Deserializer<'de>>(into: D) -> Result<Option<Vec<Ports>>, D::Error> {
    let spans = Vec::<Ports>::deserialize(into)?;
    if spans.is_empty() {
        return Err(serde::de::Error::custom(
            "only lists the spans of ports a range gives out, and a range for ports gives out at least one",
        ));
    }
    Ok(Some(spans))
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretRef {
    pub store: StoreId,
    pub name: SecretName,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Variable {
    Text(String),
    Secret(SecretRef),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostService {
    pub name: ServiceName,
    pub at: MachineAddress,
    pub image: ImageName,
    pub command: Option<Vec<String>>,
    #[serde(default)]
    pub args: Vec<String>,
    pub config: Option<serde_json::Value>,
    #[serde(default)]
    pub variables: BTreeMap<String, Variable>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Hook {
    BeforeCapture,
    AfterStartFromPoint,
    AfterWake,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestService {
    pub name: ServiceName,
    pub image: ImageName,
    pub command: Vec<String>,
    pub hooks: Vec<Hook>,
    pub keeps: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provider {
    pub issuer: String,
    pub client: String,
    pub secret: Option<ClientSecret>,
    pub console: String,
    pub admit: Option<Admit>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admit {
    #[serde(default)]
    pub emails: Vec<String>,
    #[serde(default)]
    pub domains: Vec<String>,
}

impl Admit {
    pub fn lets_in(&self, email: &str) -> bool {
        let email = email.trim().to_lowercase();
        let Some((_, domain)) = email.rsplit_once('@') else {
            return false;
        };
        self.emails
            .iter()
            .any(|known| known.trim().to_lowercase() == email)
            || self.domains.iter().any(|known| {
                let known = known.trim().trim_start_matches('@').to_lowercase();
                domain == known
                    || domain
                        .strip_suffix(&known)
                        .is_some_and(|rest| rest.ends_with('.'))
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ca {
    pub name: IssuerName,
    pub certificate: Pem,
    pub key: Pem,
    pub days: Option<u32>,
}

/// An issuer's external account binding: the key id and the key the
/// authority gave, written in the configuration or kept in a file on the
/// control node that only the control program reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Account {
    Given(Binding),
    File(BindingFile),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub key_id: AccountKeyId,
    pub key: AccountKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingFile {
    pub file: PathBuf,
}

impl Account {
    /// The key id, when the configuration gives it.
    pub fn key_id(&self) -> Option<&AccountKeyId> {
        match self {
            Self::Given(given) => Some(&given.key_id),
            Self::File(_) => None,
        }
    }

    /// The binding, read from its file when it is kept in one. Only the
    /// control program asks, when it makes the issuer's account; what goes
    /// wrong names the file and never what it holds.
    pub fn binding(&self) -> Result<Binding, String> {
        let file = match self {
            Self::Given(given) => return Ok(given.clone()),
            Self::File(BindingFile { file }) => file,
        };
        let text = std::fs::read_to_string(file).map_err(|error| {
            format!(
                "the account binding file {} cannot be read: {}",
                file.display(),
                error.kind()
            )
        })?;
        toml::from_str::<Binding>(&text).map_err(|_| {
            format!(
                "the account binding file {} does not hold a key_id and a key, and nothing else",
                file.display()
            )
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
pub enum Challenge {
    #[serde(rename = "http-01")]
    Http01,
    #[serde(rename = "dns-01")]
    Dns01,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acme {
    pub name: IssuerName,
    pub directory: String,
    pub email: Option<String>,
    pub account: Option<Account>,
    #[serde(alias = "challenge", deserialize_with = "one_or_more")]
    pub challenges: Vec<Challenge>,
}

impl Acme {
    pub fn proves(&self, challenge: Challenge) -> bool {
        self.challenges.contains(&challenge)
    }
}

fn one_or_more<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<Challenge>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Given {
        One(Challenge),
        More(Vec<Challenge>),
    }
    let mut challenges = match Given::deserialize(deserializer)? {
        Given::One(challenge) => vec![challenge],
        Given::More(challenges) => challenges,
    };
    challenges.dedup();
    if challenges.is_empty() {
        return Err(serde::de::Error::custom(
            "an ACME issuer proves names one way at least: dns-01, http-01 or both",
        ));
    }
    Ok(challenges)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Issuer {
    Ca(Ca),
    Acme(Acme),
}

impl Issuer {
    pub fn name(&self) -> &IssuerName {
        match self {
            Self::Ca(Ca { name, .. }) | Self::Acme(Acme { name, .. }) => name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Common {
    pub controls: Vec<Control>,
    #[serde(default)]
    pub ranges: Vec<RangeConfig>,
    #[serde(default = "machine_addresses")]
    pub addresses: AddressBlock,
    pub kek: Option<SecretKey>,
    pub node_key: Option<NodeKey>,
    #[serde(default)]
    pub name_servers: Vec<String>,
    /// The routed networks and route targets of a fabric that no network of
    /// the cluster may name; none when not given.
    #[serde(default)]
    pub reserved: Reserved,
    pub api: Option<OwnName>,
    pub console: Option<OwnName>,
    #[serde(default)]
    pub host_services: Vec<HostService>,
    #[serde(default)]
    pub guest_services: Vec<GuestService>,
    pub sign_in: Option<Provider>,
    #[serde(default = "thirty_days")]
    pub sessions_last: Seconds,
    #[serde(default)]
    pub issuers: Vec<Issuer>,
    pub default_issuer: Option<IssuerName>,
    #[serde(default = "thirty_seconds")]
    pub dead_after: Seconds,
    #[serde(default = "an_hour")]
    pub left_behind: Seconds,
    /// How long every node must have been able to apply newer rules, without
    /// a break, before the leader raises the cluster's rules to them. An hour
    /// when not given; no wait at all when zero.
    #[serde(default = "an_hour")]
    pub raise_after: Seconds,
    /// How long a moving machine is held still for the switch, in seconds
    /// (a fraction, such as 0.05): what the rounds aim at. 50 milliseconds
    /// when not given.
    pub move_still: Option<Span>,
    /// The longest a machine may be held still for a move before the switch
    /// is called off and tried again, in seconds, when the move asks for no
    /// span of its own. One second when not given.
    pub move_still_at_most: Option<Span>,
    pub telemetry: Option<virtax_program::telemetry::TelemetryConfig>,
    /// Whether the cluster sends boxd its usage reports; sent unless given
    /// false, which holds only while a license allows it.
    #[serde(default)]
    pub usage_reports: UsageReports,
}

/// What the configuration says of the cluster's usage reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "bool")]
pub enum UsageReports {
    #[default]
    Sent,
    TurnedOff,
}

impl From<bool> for UsageReports {
    fn from(sent: bool) -> Self {
        if sent { Self::Sent } else { Self::TurnedOff }
    }
}

impl Common {
    /// Each block of a range for ports with the largest TCP segment a caller
    /// may offer through its public ports.
    pub fn largest_segments(&self) -> impl Iterator<Item = (&AddressBlock, u16)> {
        self.ranges
            .iter()
            .filter(|range| range.r#use == RangeUse::Ports)
            .flat_map(|range| {
                range
                    .blocks
                    .iter()
                    .map(|block| (block, range.largest_segment))
            })
    }

    /// The blocks of the ranges for ports whose answers leave from the worker.
    pub fn answered_from_worker(&self) -> impl Iterator<Item = &AddressBlock> {
        self.ranges
            .iter()
            .filter(|range| range.answers == AnswersLeave::FromWorker)
            .flat_map(|range| &range.blocks)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Overcommit {
    Times(f64),
    Disabled,
}

impl Eq for Overcommit {}

impl Default for Overcommit {
    fn default() -> Self {
        Self::Times(2.0)
    }
}

impl Overcommit {
    pub fn proto(self) -> crate::proto::Overcommit {
        use crate::proto::overcommit::Most;
        crate::proto::Overcommit {
            most: Some(match self {
                Self::Times(times) => Most::Times(times),
                Self::Disabled => Most::Disabled(true),
            }),
        }
    }
}

impl<'de> Deserialize<'de> for Overcommit {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Given {
            Times(f64),
            Word(String),
        }
        match Given::deserialize(deserializer)? {
            Given::Times(times) if times.is_finite() && times >= 1.0 => Ok(Self::Times(times)),
            Given::Word(word) if word == "disabled" => Ok(Self::Disabled),
            _ => Err(serde::de::Error::custom(
                "overcommit is a number no less than 1, or \"disabled\"",
            )),
        }
    }
}

fn thirty_days() -> Seconds {
    Seconds(30 * 24 * 60 * 60)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnName {
    pub hostname: String,
    pub issuer: Option<IssuerName>,
    #[serde(default)]
    pub from: Vec<String>,
}

fn thirty_seconds() -> Seconds {
    Seconds(30)
}

fn an_hour() -> Seconds {
    Seconds(60 * 60)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dns {
    pub address: OutsideAddress,
    pub name: DnsName,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngressConfig {
    pub addresses: Vec<AddressBlock>,
    pub dns: Option<Dns>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    #[serde(default = "two")]
    pub spare: u32,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self { spare: two() }
    }
}

fn two() -> u32 {
    2
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Own {
    pub name: NodeName,
    pub at: NodeAddress,
    #[serde(default = "everywhere")]
    pub listen: IpAddr,
    /// A control node's: the address and port its API also listens at for
    /// callers, beside port 7400 of `listen`, where the other nodes and the
    /// console reach it; only there unless given.
    pub api_listen: Option<std::net::SocketAddr>,
    #[serde(default)]
    pub addresses: Vec<AddressBlock>,
    pub dns: Option<Dns>,
    pub spare: Option<u32>,
    #[serde(default = "kept_in")]
    pub keep: PathBuf,
    /// How far placement may promise this worker's memory past what it has:
    /// a number no less than 1, or "disabled"; 2 unless given.
    #[serde(default)]
    pub overcommit: Overcommit,
    #[serde(default)]
    pub put_away: Option<PutAway>,
    /// The endpoint of this worker's host in a fabric: see [`Own::evpn`].
    evpn: Option<EvpnSaid>,
    /// How many layers a region of a machine's memory may have before the
    /// worker merges some of them into one; 8 unless given.
    pub longest: Option<u32>,
    /// How a moving machine's memory is read on this worker: "mapping",
    /// through a mapping of it, or "module", region by region through the
    /// host module; "module" unless given when `put_away` is set, "mapping"
    /// unless given otherwise. Read at start; see [`Own::move_reader`].
    pub move_reader: Option<MoveReader>,
    /// Whether reads through the host module are checked against a mapping
    /// of the same memory, a sample of pages each read, counted and logged
    /// without ever holding a move up; off unless given, and refused with
    /// `put_away`.
    #[serde(default)]
    pub move_self_check: bool,
    /// How a machine moves away from this worker: "straight", its memory sent
    /// to the other worker in rounds while it runs, or "pool", held still and
    /// handed over through the pool with no rounds; "straight" unless given.
    /// Read at start.
    #[serde(default)]
    pub move_way: MoveWay,
    /// How a move's calls reach the worker the machine moves to: "each", a
    /// connection of its own for each call of a round and of the last, or
    /// "shared", every call on one connection; "each" unless given. Read at
    /// start.
    #[serde(default)]
    pub move_connections: MoveConnections,
    /// Where a control node sends the usage reports when it leads, for
    /// tests: boxd's receiver unless given. The cluster file has no word for
    /// it.
    pub report_to: Option<url::Url>,
    /// How long a control node waits, when it leads, before its first usage
    /// report and between reports, for tests: an hour unless given. The
    /// cluster file has no word for it.
    pub report_every: Option<Seconds>,
}

/// How a move's calls reach the worker the machine moves to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MoveConnections {
    Shared,
    #[default]
    Each,
}

/// How a machine moves away from a worker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MoveWay {
    #[default]
    Straight,
    Pool,
}

/// How a moving machine's memory is read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MoveReader {
    Module,
    #[default]
    Mapping,
}

/// Where a worker puts its machines' memory away, how much room it has there,
/// and how much memory machines may hold before it does.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutAway {
    pub file: PathBuf,
    pub size: Size,
    pub keep: Option<Size>,
}

/// A number of bytes, written as a number or as one followed by B, K, M, G or
/// T, or KiB, MiB, GiB or TiB, for the same powers of 1024.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "Written")]
pub struct Size(pub u64);

#[derive(Deserialize)]
#[serde(untagged)]
enum Written {
    Bytes(u64),
    Words(String),
}

impl TryFrom<Written> for Size {
    type Error = String;

    fn try_from(written: Written) -> Result<Self, String> {
        let words = match written {
            Written::Bytes(bytes) => return Ok(Self(bytes)),
            Written::Words(words) => words,
        };
        let trimmed = words.trim();
        let digits = trimmed
            .find(|character: char| !character.is_ascii_digit())
            .unwrap_or(trimmed.len());
        let (number, unit) = trimmed.split_at(digits);
        let shift = match unit.trim() {
            "" | "B" => 0,
            "K" | "KiB" => 10,
            "M" | "MiB" => 20,
            "G" | "GiB" => 30,
            "T" | "TiB" => 40,
            _ => return Err(format!("'{words}' is not a size, such as 64G or 512MiB")),
        };
        number
            .parse::<u64>()
            .ok()
            .and_then(|number| number.checked_mul(1 << shift))
            .map(Self)
            .ok_or_else(|| format!("'{words}' is not a size, such as 64G or 512MiB"))
    }
}

fn machine_addresses() -> AddressBlock {
    AddressBlock::from(virtax_fabric_endpoint::MACHINES.to_owned())
}

fn kept_in() -> PathBuf {
    PathBuf::from("/var/lib/virtax")
}

impl Own {
    pub fn ingress(&self) -> IngressConfig {
        IngressConfig {
            addresses: self.addresses.clone(),
            dns: self.dns.clone(),
        }
    }

    pub fn worker(&self) -> WorkerConfig {
        self.spare
            .map_or_else(WorkerConfig::default, |spare| WorkerConfig { spare })
    }

    /// How many layers a region of a machine's memory may have before the
    /// worker makes it shorter.
    pub fn longest(&self) -> u32 {
        self.longest.unwrap_or(8)
    }

    /// How a moving machine's memory is read. With memory put away, a move,
    /// a capture and a hibernation take a machine's memory whole, what is
    /// put away included, without bringing it back into memory: only the
    /// host module reads it so, and a mapping would bring every page put
    /// away back in.
    pub fn move_reader(&self) -> Result<MoveReader, MappingPutAway> {
        match (self.move_reader, &self.put_away) {
            (Some(MoveReader::Mapping), Some(_)) => Err(MappingPutAway),
            (Some(reader), _) => Ok(reader),
            (None, Some(_)) => Ok(MoveReader::Module),
            (None, None) => Ok(MoveReader::Mapping),
        }
    }

    /// Whether the host module's reads of a moving machine's memory are
    /// checked against a mapping of it. With memory put away they are not:
    /// the check reads its samples through a mapping, which would bring every
    /// sampled page that is put away back into memory, under the hold for the
    /// move's last.
    pub fn move_self_check(&self) -> Result<bool, SelfCheckPutAway> {
        match (self.move_self_check, &self.put_away) {
            (true, Some(_)) => Err(SelfCheckPutAway),
            (checked, _) => Ok(checked),
        }
    }
}

/// A worker told to put memory away and to check the module's reads of a
/// moving machine's memory against a mapping of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "[own] put_away is set and move_self_check is on: the check reads its samples through a mapping of the machine's memory, which would bring every sampled page that is put away back into memory, under the hold for a move's last. Leave move_self_check out or set it to false"
)]
pub struct SelfCheckPutAway;

/// A worker told to put memory away and to read a moving machine's memory
/// through a mapping of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "[own] put_away is set and move_reader is \"mapping\": with memory put away, a move, a capture and a hibernation read a machine's memory through the host module, which takes what is put away as it is; a mapping would bring every page put away back into memory. Leave move_reader out or set it to \"module\""
)]
pub struct MappingPutAway;

fn everywhere() -> IpAddr {
    IpAddr::V6(Ipv6Addr::UNSPECIFIED)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub common: Common,
    pub own: Own,
}

#[derive(Debug, thiserror::Error)]
pub enum Unreadable {
    #[error("cannot read {}", path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot parse {}", path.display())]
    Parse {
        path: PathBuf,
        #[source]
        source: virtax_program::telemetry::config::Unparsed,
    },
    #[error("cannot use {}", path.display())]
    Unusable {
        path: PathBuf,
        #[source]
        source: OnlyMissing,
    },
    #[error("cannot use {}", path.display())]
    ApiListen {
        path: PathBuf,
        #[source]
        source: ApiListenClash,
    },
    #[error("{} does not describe an endpoint in a fabric", path.display())]
    NotAnEndpoint {
        path: PathBuf,
        #[source]
        source: EvpnUnusable,
    },
    #[error(
        "{} gives an endpoint in a fabric under [own.evpn], which only a worker's configuration has",
        path.display()
    )]
    OnlyAWorker { path: PathBuf },
    #[error("invalid telemetry configuration in {}", path.display())]
    Telemetry {
        path: PathBuf,
        #[source]
        source: virtax_program::telemetry::ConfigError,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sharer {
    Hosts(RangeName),
    Dns(OutsideAddress),
}

impl fmt::Display for Sharer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hosts(range) => write!(f, "carry the hosts of the range {range}"),
            Self::Dns(address) => write!(f, "carry this node's DNS listener, {address}"),
        }
    }
}

/// The port a control node's API listens on at its `listen`: the control
/// API's own (virtax_control_api::PORT, which a control test holds equal).
pub const CONTROL_API_PORT: u16 = 7400;

/// An `api_listen` a control node could not bind beside a listener of its
/// own: the same port at the same address, or at an address of every
/// interface on either side, which takes the port on all of them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "api_listen {at} cannot be bound beside this control node's {what} at {theirs}: both take port {port}{wide}; give api_listen another address or port, or leave it out",
    port = at.port(),
    wide = if at.ip().is_unspecified() || theirs.ip().is_unspecified() {
        ", and an address of every interface takes it on all of them"
    } else {
        ""
    }
)]
pub struct ApiListenClash {
    pub at: std::net::SocketAddr,
    pub what: &'static str,
    pub theirs: std::net::SocketAddr,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the range {range} gives out ports on addresses that also {sharer}, so it must name the ports it gives out with only"
)]
pub struct OnlyMissing {
    pub range: RangeName,
    pub sharer: Sharer,
}

fn overlap(ours: &[AddressBlock], theirs: &[AddressBlock]) -> bool {
    let parsed = |blocks: &[AddressBlock]| -> Vec<Block> {
        blocks
            .iter()
            .filter_map(|block| Block::parse(block.as_str()))
            .collect()
    };
    let theirs = parsed(theirs);
    parsed(ours)
        .iter()
        .any(|ours| theirs.iter().any(|theirs| ours.overlaps(theirs)))
}

fn parse<T: serde::de::DeserializeOwned>(path: &Path, text: &str) -> Result<T, Unreadable> {
    toml::from_str(text).map_err(|error| Unreadable::Parse {
        path: path.to_owned(),
        source: virtax_program::telemetry::config::Unparsed::new(
            error.message(),
            error.span(),
            text,
        ),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryOnly {
    pub node: NodeName,
    pub telemetry: Option<virtax_program::telemetry::TelemetryConfig>,
}

#[derive(Deserialize)]
struct TelemetryView {
    common: TelemetryCommon,
    own: TelemetryOwn,
}

#[derive(Deserialize)]
struct TelemetryCommon {
    telemetry: Option<virtax_program::telemetry::TelemetryConfig>,
}

#[derive(Deserialize)]
struct TelemetryOwn {
    name: NodeName,
}

impl Configuration {
    pub fn telemetry_only(path: &Path) -> Result<TelemetryOnly, Unreadable> {
        let text = std::fs::read_to_string(path).map_err(|source| Unreadable::Read {
            path: path.to_owned(),
            source,
        })?;
        let view: TelemetryView = parse(path, &text)?;
        if let Some(telemetry) = &view.common.telemetry {
            virtax_program::telemetry::config::validate_config(telemetry).map_err(|source| {
                Unreadable::Telemetry {
                    path: path.to_owned(),
                    source,
                }
            })?;
        }
        Ok(TelemetryOnly {
            node: view.own.name,
            telemetry: view.common.telemetry,
        })
    }

    /// A control node's configuration, or any but a worker's: one that gives
    /// an endpoint in a fabric is refused, as a key it does not know is.
    pub fn load(path: &Path) -> Result<Self, Unreadable> {
        let configuration = Self::loaded(path)?;
        if configuration.gives_an_endpoint() {
            return Err(Unreadable::OnlyAWorker {
                path: path.to_owned(),
            });
        }
        Ok(configuration)
    }

    /// A worker's configuration, which may give its host's endpoint in a
    /// fabric: judged here, and the configuration refused when it cannot be.
    pub fn load_worker(path: &Path) -> Result<Self, Unreadable> {
        let configuration = Self::loaded(path)?;
        configuration
            .evpn()
            .map_err(|source| Unreadable::NotAnEndpoint {
                path: path.to_owned(),
                source,
            })?;
        Ok(configuration)
    }

    fn loaded(path: &Path) -> Result<Self, Unreadable> {
        let text = std::fs::read_to_string(path).map_err(|source| Unreadable::Read {
            path: path.to_owned(),
            source,
        })?;
        let configuration: Self = parse(path, &text)?;
        if let Some(telemetry) = &configuration.common.telemetry {
            virtax_program::telemetry::config::validate_config(telemetry).map_err(|source| {
                Unreadable::Telemetry {
                    path: path.to_owned(),
                    source,
                }
            })?;
        }
        configuration
            .check()
            .map_err(|source| Unreadable::Unusable {
                path: path.to_owned(),
                source,
            })?;
        configuration
            .api_listen_clash()
            .map_err(|source| Unreadable::ApiListen {
                path: path.to_owned(),
                source,
            })?;
        Ok(configuration)
    }

    /// Whether the file gives an endpoint in a fabric: only a worker's may.
    pub fn gives_an_endpoint(&self) -> bool {
        self.own.evpn.is_some()
    }

    /// The endpoint of this node's host in a fabric, when its configuration
    /// gives one, judged by everything the configuration alone tells.
    pub fn evpn(&self) -> Result<Option<Endpoint>, EvpnUnusable> {
        self.own
            .evpn
            .as_ref()
            .map(|said| said.endpoint(self.own.at.as_str(), self.common.addresses.as_str()))
            .transpose()
    }

    /// Refuses an `api_listen` that cannot be bound beside the control
    /// node's own listeners: its API, the nodes' port and the replica's
    /// port, each at `listen`. One equal to the API's own address is served
    /// once, and is no clash.
    pub fn api_listen_clash(&self) -> Result<(), ApiListenClash> {
        let Some(at) = self.own.api_listen else {
            return Ok(());
        };
        let listen = |port| std::net::SocketAddr::new(self.own.listen, port);
        if at == listen(CONTROL_API_PORT) {
            return Ok(());
        }
        let own = [
            ("API", listen(CONTROL_API_PORT)),
            ("port for the nodes", listen(crate::ports::NODES)),
            ("port for the replicas", listen(crate::ports::REPLICA)),
        ];
        match own.into_iter().find(|(_, theirs)| clash(at, *theirs)) {
            Some((what, theirs)) => Err(ApiListenClash { at, what, theirs }),
            None => Ok(()),
        }
    }

    pub fn check(&self) -> Result<(), OnlyMissing> {
        let unbounded = self
            .common
            .ranges
            .iter()
            .filter(|range| range.r#use == RangeUse::Ports && range.only.is_none());
        for ports in unbounded {
            let hosts = self.common.ranges.iter().find(|hosts| {
                hosts.r#use == RangeUse::Hosts && overlap(&ports.blocks, &hosts.blocks)
            });
            if let Some(hosts) = hosts {
                return Err(OnlyMissing {
                    range: ports.name.clone(),
                    sharer: Sharer::Hosts(hosts.name.clone()),
                });
            }
            let dns = self.own.dns.as_ref().filter(|dns| {
                dns.address.as_str().parse().is_ok_and(|address| {
                    ports
                        .blocks
                        .iter()
                        .filter_map(|block| Block::parse(block.as_str()))
                        .any(|block| block.contains(address))
                })
            });
            if let Some(dns) = dns {
                return Err(OnlyMissing {
                    range: ports.name.clone(),
                    sharer: Sharer::Dns(dns.address.clone()),
                });
            }
        }
        Ok(())
    }
}

/// Whether two listeners cannot both be bound: one port, and one address or
/// an address of every interface on either side.
pub fn clash(one: std::net::SocketAddr, other: std::net::SocketAddr) -> bool {
    one.port() == other.port()
        && (one.ip() == other.ip() || one.ip().is_unspecified() || other.ip().is_unspecified())
}

impl RangeConfig {
    pub fn spans(&self) -> Vec<virtax_machine::proto::PortRange> {
        self.only
            .iter()
            .flatten()
            .map(|span| virtax_machine::proto::PortRange {
                from: u32::from(span.first()),
                to: u32::from(span.last()),
            })
            .collect()
    }
}

#[cfg(test)]
mod only_tests;

#[cfg(test)]
mod usage_tests;

#[cfg(test)]
mod answers_tests;

#[cfg(test)]
mod segment_tests;

#[cfg(test)]
mod challenges_tests;

#[cfg(test)]
mod overcommit_tests;

#[cfg(test)]
mod binding_tests;

#[cfg(test)]
mod api_listen_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn written(text: &str) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), text).unwrap();
        file
    }

    fn chain(error: &dyn std::error::Error) -> String {
        let mut said = format!("{error} {error:?}");
        let mut source = error.source();
        while let Some(inner) = source {
            said.push_str(&format!(" {inner} {inner:?}"));
            source = inner.source();
        }
        said
    }

    #[test]
    fn a_configuration_that_cannot_be_read_never_shows_a_header_value() {
        const BASE: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n";
        const OWN: &str = "\n[own]\nname = \"ctl-0\"\nat = \"10.0.0.1\"\n";
        for telemetry in [
            "telemetry = { endpoint = \"http://c:4317\", headers = { authorization = \"Bearer s3cret\", x = 5 } }",
            "telemetry = { endpoint = \"http://c:4317\", headers = { authorization = 7357s3cret } }",
            "telemetry = { endpoint = \"http://c:4317\", headers = { authorization = \"Bearer s3cret\" }, nope = 1 }",
            "telemetry = { endpoint = \"http://c:4317\", headers = { authorization = \"Bearer s3cret\" ",
            "telemetry = { endpoint = \"http://c:4317\", headers = { authorization = \"Bearer s3cret\\nx\" } }",
        ] {
            let file = written(&format!("{BASE}{telemetry}\n{OWN}"));
            let error = Configuration::load(file.path()).expect_err(telemetry);
            assert!(!chain(&error).contains("s3cret"), "{}", chain(&error));
            let error = Configuration::telemetry_only(file.path()).expect_err(telemetry);
            assert!(!chain(&error).contains("s3cret"), "{}", chain(&error));
        }
    }

    #[test]
    fn telemetry_only_reads_past_the_rest_of_the_configuration() {
        let file = written(
            "[common]\nunknown = 1\ntelemetry = { endpoint = \"http://c:4317\" }\n\n[own]\nname = \"ctl-0\"\n",
        );
        assert!(Configuration::load(file.path()).is_err());
        let only = Configuration::telemetry_only(file.path()).unwrap();
        assert_eq!(only.node.as_str(), "ctl-0");
        assert_eq!(
            only.telemetry.map(|telemetry| telemetry.endpoint),
            Some("http://c:4317".to_owned())
        );
    }

    #[test]
    fn a_worker_reads_a_moving_machines_memory_through_a_mapping_unless_told_otherwise() {
        const BASE: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n\n[own]\nname = \"worker-0\"\nat = \"10.0.0.2\"\n";
        let plain: Configuration = toml::from_str(BASE).unwrap();
        assert_eq!(
            (plain.own.move_reader(), plain.own.move_self_check),
            (Ok(MoveReader::Mapping), false)
        );
        let told: Configuration = toml::from_str(&format!(
            "{BASE}move_reader = \"module\"\nmove_self_check = true\n"
        ))
        .unwrap();
        assert_eq!(
            (told.own.move_reader(), told.own.move_self_check),
            (Ok(MoveReader::Module), true)
        );
        assert!(
            toml::from_str::<Configuration>(&format!("{BASE}move_reader = \"vmm\"\n")).is_err(),
            "a reader the worker does not know is refused"
        );
    }

    #[test]
    fn a_worker_that_puts_memory_away_reads_it_through_the_module_and_refuses_a_mapping() {
        const BASE: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n\n[own]\nname = \"worker-0\"\nat = \"10.0.0.2\"\n";
        const AWAY: &str = "[own.put_away]\nfile = \"/var/lib/virtax/away\"\nsize = 1073741824\n";
        let read = |reader: &str| {
            toml::from_str::<Configuration>(&format!("{BASE}{reader}{AWAY}"))
                .unwrap()
                .own
                .move_reader()
        };
        assert_eq!(read(""), Ok(MoveReader::Module), "the module unless told");
        assert_eq!(read("move_reader = \"module\"\n"), Ok(MoveReader::Module));
        let refused = read("move_reader = \"mapping\"\n");
        assert_eq!(refused, Err(MappingPutAway));
        let said = refused.unwrap_err().to_string();
        assert!(
            said.contains("put_away") && said.contains("move_reader"),
            "the reason names both settings: {said}"
        );
    }

    #[test]
    fn a_worker_that_puts_memory_away_does_not_check_the_modules_reads_against_a_mapping() {
        const BASE: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n\n[own]\nname = \"worker-0\"\nat = \"10.0.0.2\"\n";
        const AWAY: &str = "[own.put_away]\nfile = \"/var/lib/virtax/away\"\nsize = 1073741824\n";
        let checked = |check: &str, away: &str| {
            toml::from_str::<Configuration>(&format!("{BASE}{check}{away}"))
                .unwrap()
                .own
                .move_self_check()
        };
        assert_eq!(checked("move_self_check = true\n", ""), Ok(true));
        assert_eq!(checked("", AWAY), Ok(false));
        let refused = checked("move_self_check = true\n", AWAY);
        assert_eq!(refused, Err(SelfCheckPutAway));
        let said = refused.unwrap_err().to_string();
        assert!(
            said.contains("put_away") && said.contains("move_self_check"),
            "{said}"
        );
    }

    #[test]
    fn a_worker_moves_machines_straight_unless_told_to_move_them_through_the_pool() {
        const BASE: &str = "[common]\ncontrols = [{ name = \"ctl-0\", at = \"10.0.0.1\" }]\n\n[own]\nname = \"worker-0\"\nat = \"10.0.0.2\"\n";
        let plain: Configuration = toml::from_str(BASE).unwrap();
        assert_eq!(plain.own.move_way, MoveWay::Straight);
        assert_eq!(
            plain.own.move_connections,
            MoveConnections::Each,
            "a connection for each call unless told otherwise"
        );
        let shared: Configuration =
            toml::from_str(&format!("{BASE}move_connections = \"shared\"\n")).unwrap();
        assert_eq!(shared.own.move_connections, MoveConnections::Shared);
        assert!(
            toml::from_str::<Configuration>(&format!("{BASE}move_connections = \"many\"\n"))
                .is_err()
        );
        let pool: Configuration = toml::from_str(&format!("{BASE}move_way = \"pool\"\n")).unwrap();
        assert_eq!(pool.own.move_way, MoveWay::Pool);
        let straight: Configuration =
            toml::from_str(&format!("{BASE}move_way = \"straight\"\n")).unwrap();
        assert_eq!(straight.own.move_way, MoveWay::Straight);
        assert!(
            toml::from_str::<Configuration>(&format!("{BASE}move_way = \"rounds\"\n")).is_err(),
            "a way the worker does not know is refused"
        );
    }

    #[test]
    fn reads_the_common_part_and_the_own_part() {
        let configuration: Configuration = toml::from_str(
            r#"
            [common]
            controls = [{ name = "ctl-0", at = "10.0.0.1" }]
            ranges = []
            kek = "kek"
            node_key = "node"

            [own]
            name = "worker-0"
            at = "10.0.0.2"
            "#,
        )
        .unwrap();
        assert_eq!(configuration.common.controls.len(), 1);
        assert_eq!(configuration.common.dead_after, Seconds(30));
        assert_eq!(configuration.own.name.as_str(), "worker-0");
        assert_eq!(configuration.own.listen, everywhere());
        assert_eq!(configuration.own.worker().spare, 2);
        assert!(configuration.own.ingress().addresses.is_empty());
    }

    #[test]
    fn reads_every_part_of_the_common_configuration() {
        let configuration: Configuration = toml::from_str(
            r#"
            [common]
            controls = [{ name = "ctl-0", at = "10.0.0.1" }]
            ranges = [
                { name = "public", use = "ports", blocks = ["203.0.113.0/28"] },
                { name = "web", use = "hosts", blocks = ["203.0.113.16"] },
            ]
            kek = "kek"
            node_key = "node"
            name_servers = ["1.1.1.1"]
            sign_in = { issuer = "https://accounts.google.com", client = "c", console = "https://console" }
            sessions_last = 3600
            default_issuer = "le"
            dead_after = 10
            left_behind = 60

            [[common.host_services]]
            name = "meta"
            at = "169.254.169.254"
            image = "meta:1"
            config = { a = [1, 2] }
            variables = { TOKEN = { store = "s", name = "token" }, MODE = "on" }

            [[common.guest_services]]
            name = "agent"
            image = "agent:1"
            command = ["/agent"]
            hooks = ["before-capture", "after-wake"]

            [[common.issuers]]
            kind = "acme"
            name = "le"
            directory = "https://acme"
            challenge = "dns-01"
            account = { key_id = "k", key = "pem" }

            [[common.issuers]]
            kind = "ca"
            name = "own"
            certificate = "pem"
            key = "pem"

            [own]
            name = "ingress-0"
            at = "10.0.0.3"
            listen = "10.0.0.3"
            addresses = ["203.0.113.0/28"]
            dns = { address = "203.0.113.1", name = "ns1.example.com" }
            "#,
        )
        .unwrap();
        let common = &configuration.common;
        assert_eq!(common.ranges[1].r#use, RangeUse::Hosts);
        assert_eq!(common.issuers.len(), 2);
        assert_eq!(common.issuers[1].name().as_str(), "own");
        assert_eq!(
            common.host_services[0].variables["MODE"],
            Variable::Text("on".to_owned())
        );
        assert!(matches!(
            common.host_services[0].variables["TOKEN"],
            Variable::Secret(_)
        ));
        assert_eq!(
            common.guest_services[0].hooks,
            [Hook::BeforeCapture, Hook::AfterWake]
        );
        assert_eq!(common.sessions_last, Seconds(3600));
        assert!(configuration.own.ingress().dns.is_some());
    }

    #[test]
    fn refuses_fields_it_does_not_know() {
        let read = toml::from_str::<Configuration>(
            r#"
            [common]
            controls = []
            ranges = []
            kek = "kek"
            node_key = "node"
            leader = "ctl-0"

            [own]
            name = "worker-0"
            at = "10.0.0.2"
            "#,
        );
        assert!(read.is_err());
    }

    #[test]
    fn refuses_an_issuer_with_a_field_it_does_not_know() {
        let read = toml::from_str::<Configuration>(
            r#"
            [common]
            controls = []
            ranges = []
            kek = "kek"
            node_key = "node"
            issuers = [{ kind = "ca", name = "own", certificate = "c", key = "k", color = "red" }]

            [own]
            name = "worker-0"
            at = "10.0.0.2"
            "#,
        );
        assert!(read.is_err());
    }

    #[test]
    fn hides_the_keys() {
        let key: SecretKey = toml::Value::String("kek".to_owned()).try_into().unwrap();
        assert_eq!(format!("{key:?}"), "SecretKey(..)");
    }
}
