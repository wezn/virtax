//! Every failure of the control API, as one [`Error`].
//!
//! A failure is one of six classes, and inside each class the API's own failure with its fields, read from what the
//! API sent and never from its words. Match on what you can act on and pass the rest on with `?`:
//!
//! ```no_run
//! # async fn example(client: virtax::Client, id: virtax::MachineId) -> Result<(), virtax::Error> {
//! use virtax::{Conflict, Error, Missing};
//!
//! match client.machine(&id).hibernate().await {
//!     Ok(wanted) => println!("{} is on its way to {}", wanted.machine, wanted.wanted),
//!     Err(Error::Conflict(Conflict::WrongPhase { phase, toward })) => {
//!         println!("it is {phase} and on its way to {toward:?}: ask again once it is there")
//!     }
//!     Err(Error::Missing(Missing::NoSuchMachine { machine })) => println!("{machine} is gone"),
//!     Err(other) => return Err(other),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! [`Display`](std::fmt::Display) gives the API's own sentence with the failure's fields, fit to show a person;
//! [`Debug`] prints it whole, with its class, the API's name for it and every field.

use std::fmt;
use std::time::Duration;

use prost::Message;
use tonic::Code;
use virtax_cluster_proto as cluster;
use virtax_control_api as api;
use virtax_machine::proto as model;

use crate::ids::{
    CertificateId, CredentialId, DiskId, GatewayId, HostId, IssuerName, KeyId, MachineId,
    NetworkId, NodeName, PointId, PortId, RangeName, SshKeyId, StoreId, ZoneId,
};
use crate::machine::{Most, Phase, SecretRef};
use crate::units::Bytes;
use crate::words::words;
use crate::zones::RecordKind;

/// A call that did not do what it was asked: one of the six classes of the control API's failures, or the
/// connection to the API itself.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The request itself is wrong: fix it before asking again.
    Invalid(Invalid),
    /// Something the request names does not exist.
    Missing(Missing),
    /// The request is fine, but the state of what it names does not allow it now.
    Conflict(Conflict),
    /// The cluster has no room or nothing free for it.
    Exhausted(Exhausted),
    /// The caller is not allowed to do this.
    Forbidden(Forbidden),
    /// The control API could not do it now; asking again later may work.
    Unavailable(Unavailable),
    /// No answer came back from the control API: it could not be reached, or the connection broke.
    Transport(Transport),
}

/// The six classes a failure of the control API is one of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Class {
    /// The request itself is wrong.
    Invalid,
    /// Something the request names does not exist.
    Missing,
    /// The state of what the request names does not allow it now.
    Conflict,
    /// The cluster has no room or nothing free for it.
    Exhausted,
    /// The caller is not allowed to do this.
    Forbidden,
    /// The control API could not do it now.
    Unavailable,
}

impl Class {
    /// The class's name, as vx and the API's JSON write it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::Missing => "missing",
            Self::Conflict => "conflict",
            Self::Exhausted => "exhausted",
            Self::Forbidden => "forbidden",
            Self::Unavailable => "unavailable",
        }
    }
}

impl fmt::Display for Class {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Error {
    /// The failure's class; none for [`Error::Transport`], where the API gave no answer.
    #[must_use]
    pub const fn class(&self) -> Option<Class> {
        match self {
            Self::Invalid(_) => Some(Class::Invalid),
            Self::Missing(_) => Some(Class::Missing),
            Self::Conflict(_) => Some(Class::Conflict),
            Self::Exhausted(_) => Some(Class::Exhausted),
            Self::Forbidden(_) => Some(Class::Forbidden),
            Self::Unavailable(_) => Some(Class::Unavailable),
            Self::Transport(_) => None,
        }
    }
}

impl Error {
    /// The API's own sentence for the failure, without its fields; for [`Error::Transport`], what went wrong.
    #[must_use]
    pub fn reason(&self) -> std::borrow::Cow<'_, str> {
        match self {
            Self::Invalid(failure) => failure.reason().into(),
            Self::Missing(failure) => failure.reason().into(),
            Self::Conflict(failure) => failure.reason().into(),
            Self::Exhausted(failure) => failure.reason().into(),
            Self::Forbidden(failure) => failure.reason().into(),
            Self::Unavailable(failure) => failure.reason().into(),
            Self::Transport(failure) => failure.to_string().into(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(failure) => failure.fmt(f),
            Self::Missing(failure) => failure.fmt(f),
            Self::Conflict(failure) => failure.fmt(f),
            Self::Exhausted(failure) => failure.fmt(f),
            Self::Forbidden(failure) => failure.fmt(f),
            Self::Unavailable(failure) => failure.fmt(f),
            Self::Transport(failure) => failure.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(transport) => transport.source(),
            _ => None,
        }
    }
}

/// Writes the API's sentence, then the fields that were given, as `sentence (name value, name value)`.
struct Said<'a> {
    sentence: std::borrow::Cow<'a, str>,
    fields: Vec<(&'static str, String)>,
}

impl<'a> Said<'a> {
    fn new(sentence: impl Into<std::borrow::Cow<'a, str>>) -> Self {
        Self {
            sentence: sentence.into(),
            fields: Vec::new(),
        }
    }

    fn field(mut self, name: &'static str, value: impl fmt::Display) -> Self {
        self.fields.push((name, value.to_string()));
        self
    }

    fn maybe(self, name: &'static str, value: Option<impl fmt::Display>) -> Self {
        match value {
            Some(value) => self.field(name, value),
            None => self,
        }
    }
}

impl fmt::Display for Said<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.sentence)?;
        for (index, (name, value)) in self.fields.iter().enumerate() {
            let open = if index == 0 { " (" } else { ", " };
            write!(f, "{open}{name} {value}")?;
        }
        if !self.fields.is_empty() {
            f.write_str(")")?;
        }
        Ok(())
    }
}

words! {
    /// Which list of route targets a connected network lacks: [`Invalid::NoTargets`].
    TargetList, "list of route targets" {
        /// The targets it takes routes in by.
        Import => "import",
        /// The targets its own routes carry.
        Export => "export",
    }
}

words! {
    /// What is longer than it may be, or of which there are too many.
    Limited, "limit" {
        /// A thing's name.
        Name => "name",
        /// A thing's labels: there are too many.
        Labels => "labels",
        /// A label's key.
        Key => "key",
        /// A label's value.
        Value => "value",
        /// A thing's tags: there are too many.
        Tags => "tags",
        /// One tag.
        Tag => "tag",
        /// A net's egress rules: there are too many.
        Rules => "rules",
        /// The blocks of addresses a public port, an SSH gateway or a host lets in.
        From => "from",
        /// The names a net is found by.
        Names => "names",
        /// The route targets a connected network imports, or those it exports.
        Targets => "targets",
    }
}

words! {
    /// The part of a rule that cannot be read.
    RulePart, "part" {
        /// Allow or deny.
        Action => "action",
        /// The block of addresses.
        To => "to",
        /// The protocol.
        Protocol => "protocol",
        /// The ports.
        Ports => "ports",
        /// A part this build of the SDK does not know.
        Unknown => "unknown",
    }
}

/// The request is wrong in itself: the same request fails again until it is changed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Invalid {
    /// Two devices of a machine have the same name: give each its own.
    NameTwice {
        /// The name given twice.
        name: String,
    },
    /// No command was given, and the boot disk was not made from an image that says what to run: give a command.
    NothingToRun {
        /// The boot disk.
        disk: DiskId,
    },
    /// A disk can be made larger, never smaller.
    NotSmaller {
        /// The disk's size now.
        size: Bytes,
    },
    /// This is not the name of a signal, such as `TERM` or `RTMIN+3`.
    NotASignal {
        /// What was given.
        signal: String,
    },
    /// The text is not a license this cluster takes; the cluster's license is as it was.
    NotTaken {
        /// Why.
        why: crate::license::Rejection,
    },
    /// A name, a label or a tag is longer than it may be, or there are too many of something.
    OverLimit {
        /// What is too long or too many.
        what: Limited,
        /// The API's own sentence, as control sent it.
        sentence: String,
    },
    /// A part of a rule cannot be read: its action or protocol is none a
    /// rule may have, its block of addresses is none, or it names a port
    /// that is not one or a span that ends before it begins.
    RuleNotRead {
        /// Which of the rules, counted from the first as 0.
        rule: u32,
        /// The part that cannot be read.
        what: RulePart,
    },
    /// The request leaves out a field its operation does not mark optional.
    NotGiven {
        /// The field's name.
        field: String,
    },
    /// A name of a net is not one DNS allows: letters, digits, hyphens and dots.
    NotAName {
        /// What was given.
        name: String,
    },
    /// More than the machine can be grown to: its own limit says how far.
    OverMost {
        /// The machine's limit.
        most: Most,
    },
    /// A running machine's memory changes in steps of 128 MiB from what it started with: ask for one of the two
    /// sizes around what was asked.
    NotAStep {
        /// The step below what was asked.
        below: Bytes,
        /// The step above, when there is one.
        above: Option<Bytes>,
    },
    /// The registry credential is for another registry than the image's.
    OtherRegistry {
        /// The credential given.
        credential: CredentialId,
        /// The registry it is for.
        registry: String,
        /// The image asked for.
        image: String,
    },
    /// The node is not a worker.
    NotWorker {
        /// The node named.
        node: NodeName,
    },
    /// The address is not one of the range's.
    NotInRange {
        /// The address given.
        address: String,
    },
    /// The range's addresses are for hosts, and none of their ports is given out: allocate in a range for ports.
    NotForPorts {
        /// The range.
        range: RangeName,
    },
    /// The range never gives out this port.
    PortNotGiven {
        /// The range.
        range: RangeName,
        /// The port asked for.
        port: u16,
    },
    /// The SDK refused to send a number its field cannot carry as it was given: not whole in the field's unit, or
    /// more than the field holds. Nothing was sent.
    NotAsGiven {
        /// The field, as the control API names it.
        field: String,
        /// What was given.
        given: Given,
    },
    /// This is not a public key in OpenSSH's form.
    NotAKey,
    /// This is not a port, or not a span of ports.
    NotAPort {
        /// The number or the span, as it was asked.
        asked: AskedPort,
    },
    /// A host that passes TLS through has no certificate.
    Unneeded {
        /// The host, when it exists already.
        host: Option<HostId>,
    },
    /// The name is not in the zone.
    NotInZone {
        /// The name given.
        name: String,
        /// The zone.
        zone: ZoneId,
    },
    /// No certificate and no issuer were given, and the configuration names no default issuer.
    NoIssuer,
    /// An issuer that proves over DNS can only get names in the cluster's zones.
    OutsideZones {
        /// The name outside them.
        hostname: String,
    },
    /// The certificate does not cover the host's name in DNS.
    NotCovered {
        /// The certificate.
        certificate: CertificateId,
        /// The host's name.
        hostname: String,
    },
    /// An ACME issuer proving over HTTP cannot get a certificate for a wildcard.
    CannotProveWildcard {
        /// The wildcard.
        hostname: String,
    },
    /// The secrets do not hold a certificate and the key that goes with it.
    NotACertificate {
        /// The secret meant to hold the certificate.
        certificate: SecretRef,
        /// The secret meant to hold its key.
        key: SecretRef,
    },
    /// Only a certificate from an issuer can be got anew.
    NotIssued {
        /// The certificate.
        certificate: CertificateId,
    },
    /// The longest a machine may be held still for a move's switch is more than nothing.
    NotASpan {
        /// What was given, in milliseconds.
        held_still_at_most: i64,
    },
    /// This is not a number a fabric knows a routed network by: not a whole number from 1 to 16777215.
    NotAVni {
        /// The number given.
        vni: u64,
    },
    /// This is not a route target.
    NotATarget {
        /// The first target given, to import or to export, that is not one, as it was written.
        target: String,
    },
    /// A connected network imports at least one route target and exports at least one.
    NoTargets {
        /// The list that has none.
        missing: TargetList,
    },
    /// A connected network needs a range of its own.
    NoRangeGiven,
    /// The range of a connected network shares addresses with the addresses the cluster gives its own machines.
    InOwnAddresses {
        /// The range given.
        range: String,
        /// The addresses the cluster gives its own machines.
        addresses: String,
    },
    /// A network's range is not within the addresses the cluster gives machines, or holds the gateway's address.
    NotInAddresses {
        /// The range given.
        range: String,
        /// The addresses the cluster gives machines.
        addresses: String,
    },
    /// A block of addresses given is not one.
    NotABlock {
        /// The block as given.
        block: String,
    },
    /// The address asked for a net is not one of its network's range.
    NotOfTheNetwork {
        /// The address given.
        address: String,
        /// The network's range.
        range: String,
    },
    /// [`Client::builder`](crate::Client::builder) was given no API: the variable that names it is not set, or
    /// is empty. Nothing was called.
    NoApi {
        /// The variable, `VIRTAX_API`.
        variable: String,
    },
    /// A variable [`Client::builder`](crate::Client::builder) reads holds what it cannot stand for: an API that is
    /// not a name or an address, or a key that is not a secret. Nothing was called.
    NotReadable {
        /// The variable, `VIRTAX_API` or `VIRTAX_API_KEY`.
        variable: String,
    },
    /// Symlinks on the path lead in a circle.
    Loop {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// A name on the path is too long.
    TooLong {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// This is not a path: it is empty or has a zero byte in it.
    BadPath,
    /// Fewer or more bytes arrived than the write said it would send.
    SizeMismatch {
        /// How many bytes the write said it would send.
        said: Bytes,
        /// How many arrived.
        arrived: Bytes,
    },
    /// The machine has no such user.
    NoSuchUser {
        /// The user given.
        user: String,
    },
    /// The provider's answer does not vouch for anyone.
    Refused,
    /// A failure of this class that this SDK does not know by name, with the API's own words.
    Other {
        /// The API's name for the failure, such as `virtax.machine.Something`; empty when it sent none.
        name: String,
        /// The API's sentence.
        reason: String,
    },
}

impl Invalid {
    /// The API's own sentence for the failure, without its fields.
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::NameTwice { .. } => "two devices of a machine have the same name",
            Self::NothingToRun { .. } => {
                "no command was given, and the boot disk was not made from an image that says what to run"
            }
            Self::NotSmaller { .. } => "a disk can be made larger, never smaller",
            Self::NotASignal { .. } => "this is not the name of a signal",
            Self::NotTaken { .. } => "the text is not a license this cluster takes",
            Self::OverLimit { sentence, .. } => sentence,
            Self::RuleNotRead { .. } => "a part of a rule cannot be read",
            Self::NotGiven { .. } => "the request leaves out a field",
            Self::NotAName { .. } => {
                "a name of a net is not one DNS allows: letters, digits, hyphens and dots, labels of at most 63 and 253 in all"
            }
            Self::OverMost { .. } => "more than the machine can be grown to",
            Self::NotAStep { .. } => {
                "a running machine's memory changes in steps of 128 MiB from what it started with"
            }
            Self::OtherRegistry { .. } => "the credential is for another registry than the image's",
            Self::NotWorker { .. } => "the node is not a worker",
            Self::NotInRange { .. } => "the address is not one of the range's",
            Self::NotForPorts { .. } => {
                "the range's addresses are for hosts, and none of their ports is given out"
            }
            Self::PortNotGiven { .. } => "the range never gives out this port",
            Self::NotAPort { .. } => "this is not a port, or not a span of ports",
            Self::NotAKey => "this is not a public key in OpenSSH's form",
            Self::NotAsGiven { .. } => "the field cannot carry this number as it was given",
            Self::Unneeded { .. } => "a host that passes TLS through has no certificate",
            Self::NotInZone { .. } => "the name is not in the zone",
            Self::NoIssuer => {
                "no certificate and no issuer were given, and the configuration names no default issuer"
            }
            Self::OutsideZones { .. } => {
                "an issuer that proves over DNS can only get names in the cluster's zones"
            }
            Self::NotCovered { .. } => "the certificate does not cover the host's name in DNS",
            Self::CannotProveWildcard { .. } => {
                "an ACME issuer proving over HTTP cannot get a certificate for a wildcard"
            }
            Self::NotACertificate { .. } => {
                "the secrets do not hold a certificate and the key that goes with it"
            }
            Self::NotIssued { .. } => "only a certificate from an issuer can be got anew",
            Self::NotASpan { .. } => "the longest a machine may be held still is more than nothing",
            Self::NotAVni { .. } => "this is not a number a fabric knows a routed network by",
            Self::NotATarget { .. } => "this is not a route target",
            Self::NoTargets { .. } => {
                "a connected network imports at least one route target and exports at least one"
            }
            Self::NoRangeGiven => "a connected network needs a range of its own",
            Self::InOwnAddresses { .. } => {
                "the range of a connected network shares addresses with the addresses the cluster gives its own machines"
            }
            Self::NotInAddresses { .. } => {
                "the range is not within the addresses the cluster gives machines, or holds the gateway's address"
            }
            Self::NotABlock { .. } => "this is not a block of addresses",
            Self::NotOfTheNetwork { .. } => "the address is not one of the network's range",
            Self::NoApi { .. } => "no API was given, and the variable that names it is not set",
            Self::NotReadable { .. } => "the variable does not hold what it stands for",
            Self::Loop { .. } => "symlinks on the path lead in a circle",
            Self::TooLong { .. } => "a name on the path is too long",
            Self::BadPath { .. } => "this is not a path: it is empty or has a zero byte in it",
            Self::SizeMismatch { .. } => {
                "fewer or more bytes arrived than the write said it would send"
            }
            Self::NoSuchUser { .. } => "the machine has no such user",
            Self::Refused { .. } => "the provider's answer does not vouch for anyone",
            Self::Other { reason, .. } => reason,
        }
    }
}

/// A number a caller gave that its field cannot carry: [`Invalid::NotAsGiven`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Given {
    /// A length of time.
    Span(Duration),
    /// A number worked out from what was given, such as a machine's processors and the ones added.
    Total(u128),
}

impl fmt::Display for Given {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Span(span) => write!(f, "{span:?}"),
            Self::Total(total) => write!(f, "{total}"),
        }
    }
}

/// What was asked for where a port goes, and is not one: [`Invalid::NotAPort`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskedPort {
    /// A number above 65535.
    Port(u32),
    /// A span from the first to the last, one of which is above 65535, or that ends before it begins.
    Ports(u32, u32),
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NameTwice { name } => Said::new(self.reason()).field("name", name),
            Self::NothingToRun { disk } => Said::new(self.reason()).field("disk", disk),
            Self::NotSmaller { size } => Said::new(self.reason()).field("size", size),
            Self::NotASignal { signal } => Said::new(self.reason()).field("signal", signal),
            Self::NotTaken { why } => Said::new(self.reason()).field("why", why),
            Self::OverLimit { what, .. } => Said::new(self.reason()).field("what", what),
            Self::RuleNotRead { rule, what } => Said::new(self.reason())
                .field("rule", rule)
                .field("what", what),
            Self::NotGiven { field } => Said::new(format!("the request leaves out {field}")),
            Self::NotAName { name } => Said::new(self.reason()).field("name", name),
            Self::OverMost { most } => Said::new(self.reason()).field("most", most),
            Self::NotAStep { below, above } => Said::new(self.reason())
                .field("below", below)
                .maybe("above", above.as_ref()),
            Self::OtherRegistry {
                credential,
                registry,
                image,
            } => Said::new(self.reason())
                .field("credential", credential)
                .field("registry", registry)
                .field("image", image),
            Self::NotWorker { node } => Said::new(self.reason()).field("node", node),
            Self::NotInRange { address } => Said::new(self.reason()).field("address", address),
            Self::NotForPorts { range } => Said::new(self.reason()).field("range", range),
            Self::PortNotGiven { range, port } => Said::new(self.reason())
                .field("range", range)
                .field("port", port),
            Self::NotAKey => Said::new(self.reason()),
            Self::NotAsGiven { field, given } => Said::new(self.reason())
                .field("field", field)
                .field("given", given),
            Self::NotAPort {
                asked: AskedPort::Port(port),
            } => Said::new(self.reason()).field("port", port),
            Self::NotAPort {
                asked: AskedPort::Ports(from, to),
            } => Said::new(self.reason()).field("ports", format!("{from}-{to}")),
            Self::Unneeded { host } => Said::new(self.reason()).maybe("host", host.as_ref()),
            Self::NotInZone { name, zone } => Said::new(self.reason())
                .field("name", name)
                .field("zone", zone),
            Self::NoIssuer => Said::new(self.reason()),
            Self::OutsideZones { hostname } | Self::CannotProveWildcard { hostname } => {
                Said::new(self.reason()).field("hostname", hostname)
            }
            Self::NotCovered {
                certificate,
                hostname,
            } => Said::new(self.reason())
                .field("certificate", certificate)
                .field("hostname", hostname),
            Self::NotACertificate { certificate, key } => Said::new(self.reason())
                .field("certificate", certificate)
                .field("key", key),
            Self::NotIssued { certificate } => {
                Said::new(self.reason()).field("certificate", certificate)
            }
            Self::NotASpan { held_still_at_most } => Said::new(self.reason()).field(
                "held still at most",
                format_args!("{held_still_at_most} ms"),
            ),
            Self::NotAVni { vni } => Said::new(self.reason()).field("vni", vni),
            Self::NotATarget { target } => Said::new(self.reason()).field("target", target),
            Self::NoTargets { missing } => Said::new(self.reason()).field("missing", missing),
            Self::NoRangeGiven => Said::new(self.reason()),
            Self::InOwnAddresses { range, addresses }
            | Self::NotInAddresses { range, addresses } => Said::new(self.reason())
                .field("range", range)
                .field("addresses", addresses),
            Self::NotABlock { block } => Said::new(self.reason()).field("block", block),
            Self::NotOfTheNetwork { address, range } => Said::new(self.reason())
                .field("address", address)
                .field("range", range),
            Self::NoApi { variable } | Self::NotReadable { variable } => {
                Said::new(self.reason()).field("variable", variable)
            }
            Self::Loop { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::TooLong { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::BadPath => Said::new(self.reason()),
            Self::SizeMismatch { said, arrived } => Said::new(self.reason())
                .field("said", said)
                .field("arrived", arrived),
            Self::NoSuchUser { user } => Said::new(self.reason()).field("user", user),
            Self::Refused => Said::new(self.reason()),
            Self::Other { .. } => Said::new(self.reason()),
        }
        .fmt(f)
    }
}

/// Something the request names does not exist.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Missing {
    /// No such machine: it was never made, or it was removed.
    NoSuchMachine {
        /// The id given.
        machine: MachineId,
    },
    /// No such disk.
    NoSuchDisk {
        /// The id given.
        disk: DiskId,
    },
    /// No such network.
    NoSuchNetwork {
        /// The id given.
        network: NetworkId,
    },
    /// No such point.
    NoSuchPoint {
        /// The id given.
        point: PointId,
    },
    /// The machine has no block or net of this name.
    NoSuchDevice {
        /// The name given.
        name: String,
    },
    /// No such secret store.
    NoSuchStore {
        /// The id given.
        store: StoreId,
    },
    /// No such secret.
    NoSuchSecret {
        /// The secret named.
        secret: SecretRef,
    },
    /// No such registry credential.
    NoSuchCredential {
        /// The id given.
        credential: CredentialId,
    },
    /// The cluster has no license.
    NoLicense,
    /// No such node.
    NoSuchNode {
        /// The name given.
        node: NodeName,
    },
    /// No such range.
    NoSuchRange {
        /// The name given.
        range: RangeName,
    },
    /// No such public port.
    NoSuchPort {
        /// The id given.
        port: PortId,
    },
    /// No such SSH gateway.
    NoSuchGateway {
        /// The id given.
        gateway: GatewayId,
    },
    /// The SSH gateway has no such key.
    NoSuchSshKey {
        /// The id given.
        key: SshKeyId,
    },
    /// No such host.
    NoSuchHost {
        /// The id given.
        host: HostId,
    },
    /// No such zone.
    NoSuchZone {
        /// The id given.
        zone: ZoneId,
    },
    /// The zone has no such record.
    NoSuchRecord {
        /// The record's name.
        name: String,
        /// Its kind.
        kind: RecordKind,
    },
    /// The configuration has no such issuer.
    NoSuchIssuer {
        /// The name given.
        issuer: IssuerName,
    },
    /// No such certificate.
    NoSuchCertificate {
        /// The id given.
        certificate: CertificateId,
    },
    /// Nothing listens there inside the machine.
    NothingListens,
    /// No command of that name is kept in the machine.
    NoSuchExec {
        /// The name given.
        exec: String,
    },
    /// The machine has no such guest service.
    NoSuchService {
        /// The service named.
        service: String,
    },
    /// The configuration has no such guest service.
    NoSuchGuestService {
        /// The name given.
        service: String,
    },
    /// The configuration has no such host service.
    NoSuchHostService {
        /// The name given.
        service: String,
    },
    /// Nothing is at this path inside the machine.
    NotFound {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// No such sign-in is under way; it may have taken too long.
    NoSuchAttempt,
    /// No program is waiting with this code; it may have taken too long.
    NoSuchPairing,
    /// No such API key.
    NoSuchKey {
        /// The id given.
        key: KeyId,
    },
    /// A failure of this class that this SDK does not know by name, with the API's own words.
    Other {
        /// The API's name for the failure; empty when it sent none.
        name: String,
        /// The API's sentence.
        reason: String,
    },
}

impl Missing {
    /// The API's own sentence for the failure, without its fields.
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::NoSuchMachine { .. } => "no such machine",
            Self::NoSuchDisk { .. } => "no such disk",
            Self::NoSuchNetwork { .. } => "no such network",
            Self::NoSuchPoint { .. } => "no such point",
            Self::NoSuchDevice { .. } => "the machine has no block or net of this name",
            Self::NoSuchStore { .. } => "no such secret store",
            Self::NoSuchSecret { .. } => "no such secret",
            Self::NoSuchCredential { .. } => "no such registry credential",
            Self::NoLicense => "the cluster has no license",
            Self::NoSuchNode { .. } => "no such node",
            Self::NoSuchRange { .. } => "no such range",
            Self::NoSuchPort { .. } => "no such public port",
            Self::NoSuchGateway { .. } => "no such gateway",
            Self::NoSuchSshKey { .. } => "the gateway has no such key",
            Self::NoSuchHost { .. } => "no such host",
            Self::NoSuchZone { .. } => "no such zone",
            Self::NoSuchRecord { .. } => "the zone has no such record",
            Self::NoSuchIssuer { .. } => "the configuration has no such issuer",
            Self::NoSuchCertificate { .. } => "no such certificate",
            Self::NothingListens => "nothing listens there inside the machine",
            Self::NoSuchExec { .. } => "no command of that name is kept in the machine",
            Self::NoSuchService { .. } => "the machine has no such guest service",
            Self::NoSuchGuestService { .. } => "the configuration has no such guest service",
            Self::NoSuchHostService { .. } => "the configuration has no such host service",
            Self::NotFound { .. } => "nothing is at this path",
            Self::NoSuchAttempt { .. } => {
                "no such sign-in is under way; it may have taken too long"
            }
            Self::NoSuchPairing { .. } => {
                "no program is waiting with this code; it may have taken too long"
            }
            Self::NoSuchKey { .. } => "no such API key",
            Self::Other { reason, .. } => reason,
        }
    }
}

impl fmt::Display for Missing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSuchMachine { machine } => Said::new(self.reason()).field("machine", machine),
            Self::NoSuchDisk { disk } => Said::new(self.reason()).field("disk", disk),
            Self::NoSuchNetwork { network } => Said::new(self.reason()).field("network", network),
            Self::NoSuchPoint { point } => Said::new(self.reason()).field("point", point),
            Self::NoSuchDevice { name } => Said::new(self.reason()).field("name", name),
            Self::NoSuchStore { store } => Said::new(self.reason()).field("store", store),
            Self::NoSuchSecret { secret } => Said::new(self.reason()).field("secret", secret),
            Self::NoSuchCredential { credential } => {
                Said::new(self.reason()).field("credential", credential)
            }
            Self::NoLicense => Said::new(self.reason()),
            Self::NoSuchNode { node } => Said::new(self.reason()).field("node", node),
            Self::NoSuchRange { range } => Said::new(self.reason()).field("range", range),
            Self::NoSuchPort { port } => Said::new(self.reason()).field("port", port),
            Self::NoSuchGateway { gateway } => Said::new(self.reason()).field("gateway", gateway),
            Self::NoSuchSshKey { key } => Said::new(self.reason()).field("key", key),
            Self::NoSuchHost { host } => Said::new(self.reason()).field("host", host),
            Self::NoSuchZone { zone } => Said::new(self.reason()).field("zone", zone),
            Self::NoSuchRecord { name, kind } => Said::new(self.reason())
                .field("name", name)
                .field("kind", kind),
            Self::NoSuchIssuer { issuer } => Said::new(self.reason()).field("issuer", issuer),
            Self::NoSuchCertificate { certificate } => {
                Said::new(self.reason()).field("certificate", certificate)
            }
            Self::NothingListens => Said::new(self.reason()),
            Self::NoSuchExec { exec } => Said::new(self.reason()).field("exec", exec),
            Self::NoSuchGuestService { service }
            | Self::NoSuchHostService { service }
            | Self::NoSuchService { service } => Said::new(self.reason()).field("service", service),
            Self::NotFound { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::NoSuchAttempt => Said::new(self.reason()),
            Self::NoSuchPairing => Said::new(self.reason()),
            Self::NoSuchKey { key } => Said::new(self.reason()).field("key", key),
            Self::Other { .. } => Said::new(self.reason()),
        }
        .fmt(f)
    }
}

/// What the request asks for and what it names is in a state that does not allow it now.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Conflict {
    /// The machine cannot do this in the phase it is in. When it is between phases, ask again once it has arrived:
    /// a `wait()` on the call that moved it there does that.
    WrongPhase {
        /// The phase it is in.
        phase: Phase,
        /// The phase it is on its way to, when it is between phases.
        toward: Option<Phase>,
    },
    /// The machine has a block or a net of this name already.
    NameInUse {
        /// The name given.
        name: String,
    },
    /// A machine has the disk as a block.
    DiskInUse {
        /// The disk.
        disk: DiskId,
        /// The machine that has it.
        machine: MachineId,
    },
    /// A frozen disk can be copied, and no machine can have it as a block: copy it and use the copy.
    DiskFrozen {
        /// The disk.
        disk: DiskId,
    },
    /// A point still has the disk: remove the point first.
    DiskHeld {
        /// The disk.
        disk: DiskId,
        /// The point that has it.
        point: PointId,
    },
    /// Another worker has not let the disk go yet: ask again once it has.
    DiskNotLetGo {
        /// The disk.
        disk: DiskId,
        /// The worker that still has it open.
        worker: NodeName,
    },
    /// What the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer
    /// holds. It is not copied, and no machine is started from it. From rules 5.
    DiskInDoubt {
        /// The disk.
        disk: DiskId,
    },
    /// The disk was let go by a move that did not finish, and its newest
    /// writes were never made whole in the pool: start its machine and stop it
    /// once, then ask again.
    DiskNotWhole {
        /// The disk.
        disk: DiskId,
        /// The one worker that can still make the disk whole, when only one
        /// can: its machine has to run there for it.
        worker: Option<NodeName>,
    },
    /// It is still being made: wait with `ready()` on it, then ask again.
    NotReady {
        /// The disk or the point that is not ready yet.
        what: Unready,
    },
    /// The disk could not be made, and never becomes ready.
    NeverReady {
        /// The disk.
        disk: DiskId,
        /// Why, in words.
        why: String,
    },
    /// The point could not be kept, and never becomes ready: remove it.
    PointFailed {
        /// The point.
        point: PointId,
        /// Why, in words.
        why: String,
    },
    /// The devices do not line up with the point the machine is to start from: give a device of the same name for
    /// each of the point's.
    Mismatch {
        /// The device that does not line up.
        device: String,
    },
    /// Another net in the cluster has the address.
    AddressTaken {
        /// The address.
        address: String,
    },
    /// Machines still have nets on the network.
    NetworkInUse {
        /// The network.
        network: NetworkId,
    },
    /// The network is not connected to anything outside the cluster: a network is connected when it is made, or
    /// never.
    NotConnected {
        /// The network.
        network: NetworkId,
    },
    /// The net is on a connected network, which the outside reaches through the fabric it is connected to: a public
    /// port, a host or an SSH gateway points at a net of a connected network.
    NetConnected {
        /// The machine.
        machine: MachineId,
        /// Its net.
        net: String,
    },
    /// The worker the machine is on has no endpoint in the fabric with a session up.
    NoEndpointThere {
        /// The worker.
        node: NodeName,
    },
    /// Nothing of virtax runs inside an efi machine.
    NoInit {
        /// The machine.
        machine: MachineId,
    },
    /// A machine cannot lose the block it starts from.
    BootBlockStays {
        /// The block.
        block: String,
    },
    /// The worker still has machines on it.
    NotDrained {
        /// The worker.
        node: NodeName,
    },
    /// The machine is not between two workers: it runs, or is paused, where the cluster has it, or it was never
    /// moved, so there is nothing to bring back.
    NotArriving {
        /// The machine.
        machine: MachineId,
    },
    /// The worker the machine moved to runs it: it is that worker's now and is not brought back.
    RunsThere {
        /// The machine.
        machine: MachineId,
        /// The worker it moved to.
        on: NodeName,
    },
    /// The worker the machine moved to is silent: nobody can know that it does not run the machine. Make sure it does
    /// not (look at that worker, or see it powered off), then ask again saying so.
    NotHeard {
        /// The machine.
        machine: MachineId,
        /// The worker it moved to.
        on: NodeName,
    },
    /// The port is taken.
    PortTaken {
        /// The port.
        port: u16,
        /// The address it is taken on, when one was asked for.
        address: Option<String>,
    },
    /// Another host has this name in DNS.
    HostNameTaken {
        /// The name.
        hostname: String,
    },
    /// Another zone already covers this name, or a name under it.
    ZoneTaken {
        /// The zone that covers it.
        zone: ZoneId,
    },
    /// The cluster made this record, and only the cluster changes it.
    MadeByCluster {
        /// The record's name.
        name: String,
        /// Its kind.
        kind: RecordKind,
    },
    /// Hosts or certificates still use names in the zone.
    ZoneInUse {
        /// The zone.
        zone: ZoneId,
    },
    /// Hosts still show the certificate.
    CertificateInUse {
        /// The certificate.
        certificate: CertificateId,
    },
    /// Something still refers to the secret: `secrets().get(…)` says what.
    SecretInUse {
        /// The secret.
        secret: SecretRef,
    },
    /// Something still refers to a secret in the store.
    StoreInUse {
        /// The store.
        store: StoreId,
    },
    /// The range shares addresses with another network's range, or holds an address a net already has.
    RangeTaken {
        /// The range given.
        range: String,
        /// The network whose range it shares addresses with, when that is why.
        network: Option<NetworkId>,
        /// The address a net already has in it, when that is why.
        address: Option<String>,
    },
    /// The SSH gateway has this key already.
    KeyTwice {
        /// The key it has.
        key: SshKeyId,
    },
    /// A command of that name runs in the machine already.
    ExecNameTaken {
        /// The name given.
        exec: String,
    },
    /// The machine is not moving.
    NotMoving {
        /// The machine.
        machine: MachineId,
    },
    /// The node's build cannot apply the rules the cluster has agreed to: it is not let in, and asks again once it
    /// runs a build that can.
    CannotFollow {
        /// The rules its build can apply.
        applies: crate::Applies,
        /// The rules the cluster has agreed to.
        agreed: u32,
    },
    /// Something is at this path already.
    Exists {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// This is a directory.
    IsDirectory {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// A part of the path is not a directory.
    NotDirectory {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// The directory is not empty.
    NotEmpty {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// Only a regular file can be read or written this way.
    NotRegular {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// The path is in use, as a mount point is.
    Busy {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// The two paths are on different file systems.
    CrossDevice {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// The file system cannot be written.
    ReadOnly {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// A failure of this class that this SDK does not know by name, with the API's own words.
    Other {
        /// The API's name for the failure; empty when it sent none.
        name: String,
        /// The API's sentence.
        reason: String,
    },
}

/// A disk or a point that is still being made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unready {
    /// A disk.
    Disk(DiskId),
    /// A point.
    Point(PointId),
}

impl Conflict {
    /// The API's own sentence for the failure, without its fields.
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::WrongPhase { .. } => "the machine cannot do this in the phase it is in",
            Self::NameInUse { .. } => "the machine has a block or a net of this name already",
            Self::DiskInUse { .. } => "a machine has the disk as a block",
            Self::DiskFrozen { .. } => {
                "a frozen disk can be copied, and no machine can have it as a block"
            }
            Self::DiskHeld { .. } => "a point still has the disk",
            Self::DiskNotLetGo { .. } => "another worker has not let the disk go yet",
            Self::DiskInDoubt { .. } => {
                "what the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer holds"
            }
            Self::DiskNotWhole { .. } => {
                "the disk was let go by a move that did not finish, and its newest writes were never made whole in the pool"
            }
            Self::NotReady { .. } => "it is still being made",
            Self::NeverReady { .. } => "the disk could not be made, and never becomes ready",
            Self::PointFailed { .. } => "the point could not be kept, and never becomes ready",
            Self::Mismatch { .. } => {
                "the devices do not line up with the point the machine is to start from"
            }
            Self::AddressTaken { .. } => "another net in the cluster has the address",
            Self::NetworkInUse { .. } => "machines still have nets on the network",
            Self::NotConnected { .. } => {
                "the network is not connected to anything outside the cluster"
            }
            Self::NetConnected { .. } => {
                "the net is on a connected network, which the outside reaches through the fabric it is connected to"
            }
            Self::NoEndpointThere { .. } => {
                "the worker the machine is on has no endpoint in the fabric with a session up"
            }
            Self::NoInit { .. } => "nothing of virtax runs inside an efi machine",
            Self::BootBlockStays { .. } => "a machine cannot lose the block it starts from",
            Self::NotDrained { .. } => "the worker still has machines on it",
            Self::NotArriving { .. } => "the machine is not between two workers",
            Self::RunsThere { .. } => "the worker the machine moved to runs it",
            Self::NotHeard { .. } => {
                "the worker the machine moved to has not said whether it runs the machine"
            }
            Self::PortTaken { .. } => "the port is taken",
            Self::HostNameTaken { .. } => "another host has this name in DNS",
            Self::ZoneTaken { .. } => "another zone already covers this name, or a name under it",
            Self::MadeByCluster { .. } => {
                "the cluster made this record, and only the cluster changes it"
            }
            Self::ZoneInUse { .. } => "hosts or certificates still use names in the zone",
            Self::CertificateInUse { .. } => "hosts still show the certificate",
            Self::SecretInUse { .. } => "something still refers to the secret",
            Self::StoreInUse { .. } => "something still refers to a secret in the store",
            Self::RangeTaken { .. } => {
                "the range shares addresses with another network's range, or holds an address a net already has"
            }
            Self::KeyTwice { .. } => "the gateway has this key already",
            Self::ExecNameTaken { .. } => "a command of that name runs in the machine already",
            Self::NotMoving { .. } => "the machine is not moving",
            Self::CannotFollow { .. } => {
                "the node's build cannot apply the rules the cluster has agreed to"
            }
            Self::Exists { .. } => "something is at this path already",
            Self::IsDirectory { .. } => "this is a directory",
            Self::NotDirectory { .. } => "a part of the path is not a directory",
            Self::NotEmpty { .. } => "the directory is not empty",
            Self::NotRegular { .. } => "only a regular file can be read or written this way",
            Self::Busy { .. } => "the path is in use, as a mount point is",
            Self::CrossDevice { .. } => "the two paths are on different file systems",
            Self::ReadOnly { .. } => "the file system cannot be written",
            Self::Other { reason, .. } => reason,
        }
    }
}

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongPhase { phase, toward } => Said::new(self.reason())
                .field("phase", phase)
                .maybe("toward", toward.as_ref()),
            Self::NameInUse { name } => Said::new(self.reason()).field("name", name),
            Self::DiskInUse { disk, machine } => Said::new(self.reason())
                .field("disk", disk)
                .field("machine", machine),
            Self::DiskFrozen { disk } => Said::new(self.reason()).field("disk", disk),
            Self::DiskHeld { disk, point } => Said::new(self.reason())
                .field("disk", disk)
                .field("point", point),
            Self::DiskNotLetGo { disk, worker } => Said::new(self.reason())
                .field("disk", disk)
                .field("worker", worker),
            Self::DiskInDoubt { disk } => Said::new(self.reason()).field("disk", disk),
            Self::DiskNotWhole { disk, worker } => {
                let said = Said::new(self.reason()).field("disk", disk);
                match worker {
                    Some(worker) => said.field("worker", worker),
                    None => said,
                }
            }
            Self::NotReady { what } => match what {
                Unready::Disk(disk) => Said::new(self.reason()).field("disk", disk),
                Unready::Point(point) => Said::new(self.reason()).field("point", point),
            },
            Self::NeverReady { disk, why } => Said::new(self.reason())
                .field("disk", disk)
                .field("why", why),
            Self::PointFailed { point, why } => Said::new(self.reason())
                .field("point", point)
                .field("why", why),
            Self::Mismatch { device } => Said::new(self.reason()).field("device", device),
            Self::AddressTaken { address } => Said::new(self.reason()).field("address", address),
            Self::NetworkInUse { network } | Self::NotConnected { network } => {
                Said::new(self.reason()).field("network", network)
            }
            Self::NetConnected { machine, net } => Said::new(self.reason())
                .field("machine", machine)
                .field("net", net),
            Self::NoEndpointThere { node } => Said::new(self.reason()).field("node", node),
            Self::NoInit { machine } => Said::new(self.reason()).field("machine", machine),
            Self::BootBlockStays { block } => Said::new(self.reason()).field("block", block),
            Self::NotDrained { node } => Said::new(self.reason()).field("node", node),
            Self::NotArriving { machine } => Said::new(self.reason()).field("machine", machine),
            Self::RunsThere { machine, on } | Self::NotHeard { machine, on } => {
                Said::new(self.reason())
                    .field("machine", machine)
                    .field("on", on)
            }
            Self::PortTaken { port, address } => Said::new(self.reason())
                .field("port", port)
                .maybe("address", address.as_ref()),
            Self::HostNameTaken { hostname } => {
                Said::new(self.reason()).field("hostname", hostname)
            }
            Self::ZoneTaken { zone } | Self::ZoneInUse { zone } => {
                Said::new(self.reason()).field("zone", zone)
            }
            Self::MadeByCluster { name, kind } => Said::new(self.reason())
                .field("name", name)
                .field("kind", kind),
            Self::CertificateInUse { certificate } => {
                Said::new(self.reason()).field("certificate", certificate)
            }
            Self::SecretInUse { secret } => Said::new(self.reason()).field("secret", secret),
            Self::StoreInUse { store } => Said::new(self.reason()).field("store", store),
            Self::RangeTaken {
                range,
                network,
                address,
            } => Said::new(self.reason())
                .field("range", range)
                .maybe("network", network.as_ref())
                .maybe("address", address.as_ref()),
            Self::KeyTwice { key } => Said::new(self.reason()).field("key", key),
            Self::ExecNameTaken { exec } => Said::new(self.reason()).field("exec", exec),
            Self::NotMoving { machine } => Said::new(self.reason()).field("machine", machine),
            Self::CannotFollow { applies, agreed } => Said::new(self.reason())
                .field("applies", format!("{}-{}", applies.from, applies.to))
                .field("agreed", agreed),
            Self::Exists { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::IsDirectory { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::NotDirectory { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::NotEmpty { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::NotRegular { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::Busy { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::CrossDevice { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::ReadOnly { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::Other { .. } => Said::new(self.reason()),
        }
        .fmt(f)
    }
}

/// The cluster has no room, or nothing free, for what was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Exhausted {
    /// No worker has room for the machine: the machine's `waiting` says what every worker lacks.
    NoRoom {
        /// In words, when it says more than the reason does: that the only workers with room take no new machines
        /// just now, or what every worker lacks. For a machine with a net on a connected network it says that no
        /// worker that could take it has an endpoint in the fabric with a session up, or runs a build that knows
        /// connected networks; of one named worker, that its host has no such endpoint, or that its build does not
        /// know connected networks.
        why: Option<String>,
    },
    /// No address of the machines' block is free.
    NoAddressFree {
        /// The block that is full: the network's range, or the range every net's address is picked from when the network has none.
        block: String,
    },
    /// The pool has no room left to hand out.
    PoolFull,
    /// No port is free.
    NoFreePort {
        /// The address on which none is, when one was asked for.
        address: Option<String>,
    },
    /// The file system is full.
    NoSpace {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// A failure of this class that this SDK does not know by name, with the API's own words.
    Other {
        /// The API's name for the failure; empty when it sent none.
        name: String,
        /// The API's sentence.
        reason: String,
    },
}

impl Exhausted {
    /// The API's own sentence for the failure, without its fields.
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::NoRoom { .. } => "no worker has room for the machine",
            Self::NoAddressFree { .. } => "no address of the machines' block is free",
            Self::PoolFull { .. } => "the pool has no room left to hand out",
            Self::NoFreePort { .. } => "no port is free",
            Self::NoSpace { .. } => "the file system is full",
            Self::Other { reason, .. } => reason,
        }
    }
}

impl fmt::Display for Exhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoRoom { why } => Said::new(self.reason()).maybe("why", why.as_ref()),
            Self::NoAddressFree { block } => Said::new(self.reason()).field("block", block),
            Self::PoolFull => Said::new(self.reason()),
            Self::NoFreePort { address } => {
                Said::new(self.reason()).maybe("address", address.as_ref())
            }
            Self::NoSpace { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::Other { .. } => Said::new(self.reason()),
        }
        .fmt(f)
    }
}

/// The caller may not do this.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Forbidden {
    /// The call does not prove who is calling: connect with an API key, or sign in.
    Unproven,
    /// Only a person who is signed in can do this, not an API key.
    NeedsPerson,
    /// The machine's user may not do this here.
    Denied {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// The provider vouches for this person, and the configuration does not let them in.
    NotAdmitted {
        /// Their address.
        email: String,
    },
    /// The routed network or one of the route targets is reserved in the cluster's configuration, and no network may
    /// name it.
    ReservedInTheFabric {
        /// The routed network's number, when it is the reserved thing.
        vni: Option<u32>,
        /// Each reserved target the request names, importing or exporting; none when it is the number alone.
        targets: Vec<String>,
    },
    /// A failure of this class that this SDK does not know by name, with the API's own words.
    Other {
        /// The API's name for the failure; empty when it sent none.
        name: String,
        /// The API's sentence.
        reason: String,
    },
}

impl Forbidden {
    /// The API's own sentence for the failure, without its fields.
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::Unproven { .. } => "the call does not prove who is calling",
            Self::NeedsPerson { .. } => {
                "only a person who is signed in can do this, not an API key"
            }
            Self::Denied { .. } => "the machine's user may not do this here",
            Self::NotAdmitted { .. } => {
                "the provider vouches for this person, and the configuration does not let them in"
            }
            Self::ReservedInTheFabric { .. } => {
                "the routed network or one of the route targets is reserved in the cluster's configuration, and no network may name it"
            }
            Self::Other { reason, .. } => reason,
        }
    }
}

impl fmt::Display for Forbidden {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unproven => Said::new(self.reason()),
            Self::NeedsPerson => Said::new(self.reason()),
            Self::Denied { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::NotAdmitted { email } => Said::new(self.reason()).field("email", email),
            Self::ReservedInTheFabric { vni, targets } => {
                Said::new(self.reason()).maybe("vni", vni.as_ref()).maybe(
                    "targets",
                    (!targets.is_empty()).then(|| targets.join(", ")).as_ref(),
                )
            }
            Self::Other { .. } => Said::new(self.reason()),
        }
        .fmt(f)
    }
}

/// The control API could not do it now; asking again later may work.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Unavailable {
    /// No control node is leading right now. The SDK has already waited up to ten seconds for a new leader before
    /// giving this.
    NoLeader,
    /// The change may or may not have been made: read the thing before asking for it again.
    OutcomeUnknown {
        /// Why it is not known, in words.
        why: String,
    },
    /// The machine's worker, or init in the machine, does not answer.
    Unreachable {
        /// The machine.
        machine: MachineId,
    },
    /// The control API this SDK talks to does not do this yet: its build is older than the SDK's.
    NotInApi,
    /// The control API has this operation but does not do this part of it yet.
    NotBuilt {
        /// What is not built yet, in the API's own words.
        what: String,
    },
    /// The worker the machine moved to answers, but can neither say yet whether it runs the machine nor keep from
    /// running it: ask again a little later.
    NotSettled {
        /// The machine.
        machine: MachineId,
        /// The worker it moved to.
        on: NodeName,
    },
    /// The cluster's nodes do not all run a build that can do this yet: the change needs rules the cluster has not
    /// agreed to.
    RulesNotAgreed {
        /// The rules the change needs.
        needs: u32,
        /// The rules the cluster has agreed to.
        agreed: u32,
        /// The nodes that hold the raise back.
        waits_for: Vec<NodeName>,
    },
    /// A machine was removed with its disks, and the control node did not say which disks it had: one of a build
    /// before it named them, or one that could not tell which disks the machine had at the change that removed it.
    /// None of them was removed; the machine is, and its disks are still there to be removed one by one.
    DisksNotSaid {
        /// The machine.
        machine: MachineId,
    },
    /// The disk under the file system failed.
    IoError {
        /// The path, as bytes.
        path: Vec<u8>,
    },
    /// The configuration names no provider to sign in with.
    NoProvider,
    /// A failure of this class that this SDK does not know by name, with the API's own words.
    Other {
        /// The API's name for the failure; empty when it sent none.
        name: String,
        /// The API's sentence.
        reason: String,
    },
}

impl Unavailable {
    /// The API's own sentence for the failure, without its fields.
    #[must_use]
    pub fn reason(&self) -> &str {
        match self {
            Self::NoLeader { .. } => "no control node is leading right now",
            Self::OutcomeUnknown { .. } => {
                "the change may or may not have been made: ask again before trying again"
            }
            Self::Unreachable { .. } => {
                "the machine's worker, or init in the machine, does not answer"
            }
            Self::NotInApi { .. } => "the API does not do this yet",
            Self::NotBuilt { what } => what,
            Self::NotSettled { .. } => {
                "the worker the machine moved to answers and cannot say yet whether it runs the machine"
            }
            Self::DisksNotSaid { .. } => {
                "the control node did not say which disks the machine had, so none of them was removed"
            }
            Self::RulesNotAgreed { .. } => {
                "the cluster's nodes do not all run a build that can do this yet"
            }
            Self::IoError { .. } => "the disk under the file system failed",
            Self::NoProvider { .. } => "the configuration names no provider to sign in with",
            Self::Other { reason, .. } => reason,
        }
    }
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoLeader => Said::new(self.reason()),
            Self::OutcomeUnknown { why } => Said::new(self.reason()).field("why", why),
            Self::Unreachable { machine } => Said::new(self.reason()).field("machine", machine),
            Self::NotInApi => Said::new(self.reason()),
            Self::NotBuilt { .. } => Said::new(self.reason()),
            Self::NotSettled { machine, on } => Said::new(self.reason())
                .field("machine", machine)
                .field("on", on),
            Self::DisksNotSaid { machine } => Said::new(self.reason()).field("machine", machine),
            Self::RulesNotAgreed {
                needs,
                agreed,
                waits_for,
            } => Said::new(self.reason())
                .field("needs", needs)
                .field("agreed", agreed)
                .field(
                    "waits for",
                    waits_for
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
            Self::IoError { path } => {
                Said::new(self.reason()).field("path", String::from_utf8_lossy(path))
            }
            Self::NoProvider => Said::new(self.reason()),
            Self::Other { .. } => Said::new(self.reason()),
        }
        .fmt(f)
    }
}

/// No answer came from the control API.
#[derive(Debug)]
#[non_exhaustive]
pub enum Transport {
    /// The API cannot be reached: its name is not in DNS, or TLS to it cannot be set up.
    Unreachable {
        /// The API as it was given.
        api: String,
        /// What went wrong underneath.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// No control node answered, the connection broke before the answer came, or the answer held what the API
    /// never sends, such as a port past 65535. Whether a change was made is not known: read the thing before asking
    /// for it again.
    Broken {
        /// What went wrong underneath.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl Transport {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unreachable { source, .. } | Self::Broken { source } => Some(source.as_ref()),
        }
    }
}

impl fmt::Display for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable { api, source } => {
                write!(f, "the control API at {api} cannot be reached: {source}")
            }
            Self::Broken { source } => {
                write!(f, "no answer came from the control API: {source}")
            }
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

fn decoded<M: Message + Default>(bytes: &[u8]) -> Option<M> {
    M::decode(bytes).ok()
}

fn phase(value: i32) -> Phase {
    model::Phase::try_from(value)
        .map(Phase::from_wire)
        .unwrap_or(Phase::Stopped)
}

fn secret(secret: Option<model::SecretRef>) -> SecretRef {
    let secret = secret.unwrap_or_default();
    SecretRef::new(secret.store, secret.name)
}

fn limited(value: i32) -> Option<Limited> {
    Some(match model::over_limit::What::try_from(value).ok()? {
        model::over_limit::What::Name => Limited::Name,
        model::over_limit::What::Labels => Limited::Labels,
        model::over_limit::What::Key => Limited::Key,
        model::over_limit::What::Value => Limited::Value,
        model::over_limit::What::Tags => Limited::Tags,
        model::over_limit::What::Tag => Limited::Tag,
        model::over_limit::What::Rules => Limited::Rules,
        model::over_limit::What::From => Limited::From,
        model::over_limit::What::Names => Limited::Names,
        model::over_limit::What::Targets => Limited::Targets,
    })
}

fn known(name: &str, bytes: &[u8], sentence: &str) -> Option<Error> {
    let failure = match name {
        "virtax.control.access.NotAdmitted" => {
            let it: api::access::NotAdmitted = decoded(bytes)?;
            Error::Forbidden(Forbidden::NotAdmitted { email: it.email })
        }
        "virtax.control.access.NoSuchKey" => {
            let it: api::access::NoSuchKey = decoded(bytes)?;
            Error::Missing(Missing::NoSuchKey { key: it.key.into() })
        }
        "virtax.control.access.NoSuchPairing" => {
            let _: api::access::NoSuchPairing = decoded(bytes)?;
            Error::Missing(Missing::NoSuchPairing)
        }
        "virtax.control.access.NoSuchAttempt" => {
            let _: api::access::NoSuchAttempt = decoded(bytes)?;
            Error::Missing(Missing::NoSuchAttempt)
        }
        "virtax.control.access.NoProvider" => {
            let _: api::access::NoProvider = decoded(bytes)?;
            Error::Unavailable(Unavailable::NoProvider)
        }
        "virtax.control.access.Refused" => {
            let _: api::access::Refused = decoded(bytes)?;
            Error::Invalid(Invalid::Refused)
        }
        "virtax.control.fs.IoError" => {
            let it: api::fs::IoError = decoded(bytes)?;
            Error::Unavailable(Unavailable::IoError { path: it.path })
        }
        "virtax.control.fs.NoSpace" => {
            let it: api::fs::NoSpace = decoded(bytes)?;
            Error::Exhausted(Exhausted::NoSpace { path: it.path })
        }
        "virtax.control.fs.NoSuchUser" | "virtax.init.NoSuchUser" => {
            let it: api::fs::NoSuchUser = decoded(bytes)?;
            Error::Invalid(Invalid::NoSuchUser { user: it.user })
        }
        "virtax.control.fs.SizeMismatch" => {
            let it: api::fs::SizeMismatch = decoded(bytes)?;
            Error::Invalid(Invalid::SizeMismatch {
                said: Bytes::new(it.said),
                arrived: Bytes::new(it.arrived),
            })
        }
        "virtax.control.fs.BadPath" => {
            let _: api::fs::BadPath = decoded(bytes)?;
            Error::Invalid(Invalid::BadPath)
        }
        "virtax.control.fs.TooLong" => {
            let it: api::fs::TooLong = decoded(bytes)?;
            Error::Invalid(Invalid::TooLong { path: it.path })
        }
        "virtax.control.fs.Loop" => {
            let it: api::fs::Loop = decoded(bytes)?;
            Error::Invalid(Invalid::Loop { path: it.path })
        }
        "virtax.control.fs.ReadOnly" => {
            let it: api::fs::ReadOnly = decoded(bytes)?;
            Error::Conflict(Conflict::ReadOnly { path: it.path })
        }
        "virtax.control.fs.CrossDevice" => {
            let it: api::fs::CrossDevice = decoded(bytes)?;
            Error::Conflict(Conflict::CrossDevice { path: it.path })
        }
        "virtax.control.fs.Busy" => {
            let it: api::fs::Busy = decoded(bytes)?;
            Error::Conflict(Conflict::Busy { path: it.path })
        }
        "virtax.control.fs.NotRegular" => {
            let it: api::fs::NotRegular = decoded(bytes)?;
            Error::Conflict(Conflict::NotRegular { path: it.path })
        }
        "virtax.control.fs.NotEmpty" => {
            let it: api::fs::NotEmpty = decoded(bytes)?;
            Error::Conflict(Conflict::NotEmpty { path: it.path })
        }
        "virtax.control.fs.NotDirectory" => {
            let it: api::fs::NotDirectory = decoded(bytes)?;
            Error::Conflict(Conflict::NotDirectory { path: it.path })
        }
        "virtax.control.fs.IsDirectory" => {
            let it: api::fs::IsDirectory = decoded(bytes)?;
            Error::Conflict(Conflict::IsDirectory { path: it.path })
        }
        "virtax.control.fs.Exists" => {
            let it: api::fs::Exists = decoded(bytes)?;
            Error::Conflict(Conflict::Exists { path: it.path })
        }
        "virtax.control.fs.Denied" => {
            let it: api::fs::Denied = decoded(bytes)?;
            Error::Forbidden(Forbidden::Denied { path: it.path })
        }
        "virtax.control.fs.NotFound" => {
            let it: api::fs::NotFound = decoded(bytes)?;
            Error::Missing(Missing::NotFound { path: it.path })
        }
        "virtax.machine.NameTwice" => {
            let it: model::NameTwice = decoded(bytes)?;
            Error::Invalid(Invalid::NameTwice { name: it.name })
        }
        "virtax.machine.NothingToRun" => {
            let it: model::NothingToRun = decoded(bytes)?;
            Error::Invalid(Invalid::NothingToRun {
                disk: it.disk.into(),
            })
        }
        "virtax.machine.NotSmaller" => {
            let it: model::NotSmaller = decoded(bytes)?;
            Error::Invalid(Invalid::NotSmaller {
                size: Bytes::new(it.size),
            })
        }
        "virtax.control.license.NotTaken" => {
            let it: api::license::NotTaken = decoded(bytes)?;
            Error::Invalid(Invalid::NotTaken {
                why: crate::license::Rejection::from_wire(it.why),
            })
        }
        "virtax.control.license.NoLicense" => Error::Missing(Missing::NoLicense),
        "virtax.machine.NotASignal" => {
            let it: model::NotASignal = decoded(bytes)?;
            Error::Invalid(Invalid::NotASignal { signal: it.signal })
        }
        "virtax.machine.OverLimit" => {
            let it: model::OverLimit = decoded(bytes)?;
            Error::Invalid(Invalid::OverLimit {
                what: limited(it.what)?,
                sentence: sentence.to_owned(),
            })
        }
        "virtax.machine.RuleNotRead" => {
            let it: model::RuleNotRead = decoded(bytes)?;
            Error::Invalid(Invalid::RuleNotRead {
                rule: it.rule,
                what: match model::rule_not_read::What::try_from(it.what) {
                    Ok(model::rule_not_read::What::Action) => RulePart::Action,
                    Err(_) => RulePart::Unknown,
                    Ok(model::rule_not_read::What::To) => RulePart::To,
                    Ok(model::rule_not_read::What::Protocol) => RulePart::Protocol,
                    Ok(model::rule_not_read::What::Ports) => RulePart::Ports,
                },
            })
        }
        "virtax.NotGiven" => {
            let it: virtax_machine::refused::NotGiven = decoded(bytes)?;
            Error::Invalid(Invalid::NotGiven { field: it.field })
        }
        "virtax.machine.NotAName" => {
            let it: model::NotAName = decoded(bytes)?;
            Error::Invalid(Invalid::NotAName { name: it.name })
        }
        "virtax.machine.OverMost" => {
            let it: model::OverMost = decoded(bytes)?;
            Error::Invalid(Invalid::OverMost {
                most: Most::from_wire(it.most.unwrap_or_default()),
            })
        }
        "virtax.machine.NotAStep" => {
            let it: model::NotAStep = decoded(bytes)?;
            Error::Invalid(Invalid::NotAStep {
                below: Bytes::new(it.below),
                above: it.above.map(Bytes::new),
            })
        }
        "virtax.machine.OtherRegistry" => {
            let it: model::OtherRegistry = decoded(bytes)?;
            Error::Invalid(Invalid::OtherRegistry {
                credential: it.credential.into(),
                registry: it.registry,
                image: it.image,
            })
        }
        "virtax.cluster.NotWorker" => {
            let it: cluster::NotWorker = decoded(bytes)?;
            Error::Invalid(Invalid::NotWorker {
                node: it.node.into(),
            })
        }
        "virtax.control.cluster.NotWorker" => {
            let it: api::cluster::NotWorker = decoded(bytes)?;
            Error::Invalid(Invalid::NotWorker {
                node: it.node.into(),
            })
        }
        "virtax.machine.NoSuchMachine" => {
            let it: model::NoSuchMachine = decoded(bytes)?;
            Error::Missing(Missing::NoSuchMachine {
                machine: it.machine.into(),
            })
        }
        "virtax.machine.NoSuchDisk" => {
            let it: model::NoSuchDisk = decoded(bytes)?;
            Error::Missing(Missing::NoSuchDisk {
                disk: it.disk.into(),
            })
        }
        "virtax.machine.NoSuchNetwork" => {
            let it: model::NoSuchNetwork = decoded(bytes)?;
            Error::Missing(Missing::NoSuchNetwork {
                network: it.network.into(),
            })
        }
        "virtax.machine.NoSuchPoint" => {
            let it: model::NoSuchPoint = decoded(bytes)?;
            Error::Missing(Missing::NoSuchPoint {
                point: it.point.into(),
            })
        }
        "virtax.machine.NoSuchDevice" => {
            let it: model::NoSuchDevice = decoded(bytes)?;
            Error::Missing(Missing::NoSuchDevice { name: it.name })
        }
        "virtax.machine.NoSuchStore" => {
            let it: model::NoSuchStore = decoded(bytes)?;
            Error::Missing(Missing::NoSuchStore {
                store: it.store.into(),
            })
        }
        "virtax.machine.NoSuchSecret" => {
            let it: model::NoSuchSecret = decoded(bytes)?;
            Error::Missing(Missing::NoSuchSecret {
                secret: secret(it.secret),
            })
        }
        "virtax.machine.NoSuchCredential" => {
            let it: model::NoSuchCredential = decoded(bytes)?;
            Error::Missing(Missing::NoSuchCredential {
                credential: it.credential.into(),
            })
        }
        "virtax.cluster.NoSuchNode" => {
            let it: cluster::NoSuchNode = decoded(bytes)?;
            Error::Missing(Missing::NoSuchNode {
                node: it.node.into(),
            })
        }
        "virtax.control.cluster.NoSuchNode" => {
            let it: api::cluster::NoSuchNode = decoded(bytes)?;
            Error::Missing(Missing::NoSuchNode {
                node: it.node.into(),
            })
        }
        "virtax.machine.WrongPhase" => {
            let it: model::WrongPhase = decoded(bytes)?;
            Error::Conflict(Conflict::WrongPhase {
                phase: phase(it.phase),
                toward: it.toward.map(phase),
            })
        }
        "virtax.machine.NameInUse" => {
            let it: model::NameInUse = decoded(bytes)?;
            Error::Conflict(Conflict::NameInUse { name: it.name })
        }
        "virtax.machine.DiskInUse" => {
            let it: model::DiskInUse = decoded(bytes)?;
            Error::Conflict(Conflict::DiskInUse {
                disk: it.disk.into(),
                machine: it.machine.into(),
            })
        }
        "virtax.machine.DiskFrozen" => {
            let it: model::DiskFrozen = decoded(bytes)?;
            Error::Conflict(Conflict::DiskFrozen {
                disk: it.disk.into(),
            })
        }
        "virtax.machine.DiskHeld" => {
            let it: model::DiskHeld = decoded(bytes)?;
            Error::Conflict(Conflict::DiskHeld {
                disk: it.disk.into(),
                point: it.point.into(),
            })
        }
        "virtax.machine.DiskNotLetGo" => {
            let it: model::DiskNotLetGo = decoded(bytes)?;
            Error::Conflict(Conflict::DiskNotLetGo {
                disk: it.disk.into(),
                worker: it.worker.into(),
            })
        }
        "virtax.cluster.DiskInDoubt" => {
            let it: cluster::DiskInDoubt = decoded(bytes)?;
            Error::Conflict(Conflict::DiskInDoubt {
                disk: it.disk.into(),
            })
        }
        "virtax.machine.DiskNotWhole" => {
            let it: model::DiskNotWhole = decoded(bytes)?;
            Error::Conflict(Conflict::DiskNotWhole {
                disk: it.disk.into(),
                worker: it.worker.map(Into::into),
            })
        }
        "virtax.machine.NotReady" => {
            let it: model::NotReady = decoded(bytes)?;
            let what = match it.what? {
                model::not_ready::What::Disk(disk) => Unready::Disk(disk.into()),
                model::not_ready::What::Point(point) => Unready::Point(point.into()),
            };
            Error::Conflict(Conflict::NotReady { what })
        }
        "virtax.machine.NeverReady" => {
            let it: model::NeverReady = decoded(bytes)?;
            Error::Conflict(Conflict::NeverReady {
                disk: it.disk.into(),
                why: it.why,
            })
        }
        "virtax.machine.PointFailed" => {
            let it: model::PointFailed = decoded(bytes)?;
            Error::Conflict(Conflict::PointFailed {
                point: it.point.into(),
                why: it.why,
            })
        }
        "virtax.machine.Mismatch" => {
            let it: model::Mismatch = decoded(bytes)?;
            Error::Conflict(Conflict::Mismatch { device: it.device })
        }
        "virtax.machine.AddressTaken" => {
            let it: model::AddressTaken = decoded(bytes)?;
            Error::Conflict(Conflict::AddressTaken {
                address: it.address,
            })
        }
        "virtax.machine.NetworkInUse" => {
            let it: model::NetworkInUse = decoded(bytes)?;
            Error::Conflict(Conflict::NetworkInUse {
                network: it.network.into(),
            })
        }
        "virtax.machine.NoInit" => {
            let it: model::NoInit = decoded(bytes)?;
            Error::Conflict(Conflict::NoInit {
                machine: it.machine.into(),
            })
        }
        "virtax.machine.BootBlockStays" => {
            let it: model::BootBlockStays = decoded(bytes)?;
            Error::Conflict(Conflict::BootBlockStays { block: it.block })
        }
        "virtax.cluster.NotDrained" => {
            let it: cluster::NotDrained = decoded(bytes)?;
            Error::Conflict(Conflict::NotDrained {
                node: it.node.into(),
            })
        }
        "virtax.control.cluster.NotDrained" => {
            let it: api::cluster::NotDrained = decoded(bytes)?;
            Error::Conflict(Conflict::NotDrained {
                node: it.node.into(),
            })
        }
        "virtax.machine.NoRoom" => {
            let it: model::NoRoom = decoded(bytes)?;
            Error::Exhausted(Exhausted::NoRoom { why: it.why })
        }
        "virtax.cluster.NoAddressFree" => {
            let it: cluster::NoAddressFree = decoded(bytes)?;
            Error::Exhausted(Exhausted::NoAddressFree { block: it.block })
        }
        "virtax.cluster.PoolFull" => Error::Exhausted(Exhausted::PoolFull),
        "virtax.control.access.Unproven" => Error::Forbidden(Forbidden::Unproven),
        "virtax.control.access.NeedsPerson" => Error::Forbidden(Forbidden::NeedsPerson),
        "virtax.cluster.NoLeader" => Error::Unavailable(Unavailable::NoLeader),
        "virtax.cluster.OutcomeUnknown" => {
            let it: cluster::OutcomeUnknown = decoded(bytes)?;
            Error::Unavailable(Unavailable::OutcomeUnknown { why: it.why })
        }
        "virtax.control.machine.RulesNotAgreed" => {
            let it: api::machine::RulesNotAgreed = decoded(bytes)?;
            Error::Unavailable(Unavailable::RulesNotAgreed {
                needs: it.needs,
                agreed: it.agreed,
                waits_for: it.waits_for.into_iter().map(NodeName::from).collect(),
            })
        }
        "virtax.cluster.NotAKey" => Error::Invalid(Invalid::NotAKey),
        "virtax.control.machine.NotSettled" => {
            let it: api::machine::NotSettled = decoded(bytes)?;
            Error::Unavailable(Unavailable::NotSettled {
                machine: it.machine.into(),
                on: it.on.into(),
            })
        }
        "virtax.control.machine.NotHeard" => {
            let it: api::machine::NotHeard = decoded(bytes)?;
            Error::Conflict(Conflict::NotHeard {
                machine: it.machine.into(),
                on: it.on.into(),
            })
        }
        "virtax.cluster.RunsThere" => {
            let it: cluster::RunsThere = decoded(bytes)?;
            Error::Conflict(Conflict::RunsThere {
                machine: it.machine.into(),
                on: it.on.into(),
            })
        }
        "virtax.cluster.NotArriving" => {
            let it: cluster::NotArriving = decoded(bytes)?;
            Error::Conflict(Conflict::NotArriving {
                machine: it.machine.into(),
            })
        }
        "virtax.control.machine.NotArriving" => {
            let it: api::machine::NotArriving = decoded(bytes)?;
            Error::Conflict(Conflict::NotArriving {
                machine: it.machine.into(),
            })
        }
        "virtax.control.machine.NotBuilt" => {
            let it: api::machine::NotBuilt = decoded(bytes)?;
            Error::Unavailable(Unavailable::NotBuilt { what: it.what })
        }
        "virtax.control.inside.Unreachable" => {
            let it: api::inside::Unreachable = decoded(bytes)?;
            Error::Unavailable(Unavailable::Unreachable {
                machine: it.machine.into(),
            })
        }
        "virtax.cluster.NotInRange" => {
            let it: cluster::NotInRange = decoded(bytes)?;
            Error::Invalid(Invalid::NotInRange {
                address: it.address,
            })
        }
        "virtax.cluster.NotForPorts" => {
            let it: cluster::NotForPorts = decoded(bytes)?;
            Error::Invalid(Invalid::NotForPorts {
                range: it.range.into(),
            })
        }
        "virtax.cluster.PortNotGiven" => {
            let it: cluster::PortNotGiven = decoded(bytes)?;
            Error::Invalid(Invalid::PortNotGiven {
                range: it.range.into(),
                port: u16::try_from(it.port).ok()?,
            })
        }
        "virtax.control.port.NotAPort" => {
            let it: api::port::NotAPort = decoded(bytes)?;
            Error::Invalid(Invalid::NotAPort {
                asked: match (it.port, it.ports) {
                    (Some(port), _) => AskedPort::Port(port),
                    (None, Some(span)) => AskedPort::Ports(span.from, span.to),
                    (None, None) => return None,
                },
            })
        }
        "virtax.cluster.Unneeded" => {
            let it: cluster::Unneeded = decoded(bytes)?;
            Error::Invalid(Invalid::Unneeded {
                host: it.host.map(HostId::from),
            })
        }
        "virtax.cluster.NotInZone" => {
            let it: cluster::NotInZone = decoded(bytes)?;
            Error::Invalid(Invalid::NotInZone {
                name: it.name,
                zone: it.zone.into(),
            })
        }
        "virtax.cluster.NoIssuer" => Error::Invalid(Invalid::NoIssuer),
        "virtax.cluster.OutsideZones" => {
            let it: cluster::OutsideZones = decoded(bytes)?;
            Error::Invalid(Invalid::OutsideZones {
                hostname: it.hostname,
            })
        }
        "virtax.cluster.NotCovered" => {
            let it: cluster::NotCovered = decoded(bytes)?;
            Error::Invalid(Invalid::NotCovered {
                certificate: it.certificate.into(),
                hostname: it.hostname,
            })
        }
        "virtax.cluster.CannotProveWildcard" => {
            let it: cluster::CannotProveWildcard = decoded(bytes)?;
            Error::Invalid(Invalid::CannotProveWildcard {
                hostname: it.hostname,
            })
        }
        "virtax.cluster.NotACertificate" => {
            let it: cluster::NotACertificate = decoded(bytes)?;
            Error::Invalid(Invalid::NotACertificate {
                certificate: secret(it.certificate),
                key: secret(it.key),
            })
        }
        "virtax.cluster.NotIssued" => {
            let it: cluster::NotIssued = decoded(bytes)?;
            Error::Invalid(Invalid::NotIssued {
                certificate: it.certificate.into(),
            })
        }
        "virtax.cluster.NoSuchRange" => {
            let it: cluster::NoSuchRange = decoded(bytes)?;
            Error::Missing(Missing::NoSuchRange {
                range: it.range.into(),
            })
        }
        "virtax.cluster.NoSuchPort" => {
            let it: cluster::NoSuchPort = decoded(bytes)?;
            Error::Missing(Missing::NoSuchPort {
                port: it.port.into(),
            })
        }
        "virtax.cluster.NoSuchGateway" => {
            let it: cluster::NoSuchGateway = decoded(bytes)?;
            Error::Missing(Missing::NoSuchGateway {
                gateway: it.gateway.into(),
            })
        }
        "virtax.cluster.NoSuchSshKey" => {
            let it: cluster::NoSuchSshKey = decoded(bytes)?;
            Error::Missing(Missing::NoSuchSshKey { key: it.key.into() })
        }
        "virtax.machine.NotMoving" => {
            let it: model::NotMoving = decoded(bytes)?;
            Error::Conflict(Conflict::NotMoving {
                machine: it.machine.into(),
            })
        }
        "virtax.cluster.CannotFollow" => {
            let it: cluster::CannotFollow = decoded(bytes)?;
            Error::Conflict(Conflict::CannotFollow {
                applies: crate::cluster::applies(it.applies?),
                agreed: it.agreed,
            })
        }
        "virtax.cluster.KeyTwice" => {
            let it: cluster::KeyTwice = decoded(bytes)?;
            Error::Conflict(Conflict::KeyTwice { key: it.key.into() })
        }
        "virtax.cluster.NoSuchHost" => {
            let it: cluster::NoSuchHost = decoded(bytes)?;
            Error::Missing(Missing::NoSuchHost {
                host: it.host.into(),
            })
        }
        "virtax.cluster.NoSuchZone" => {
            let it: cluster::NoSuchZone = decoded(bytes)?;
            Error::Missing(Missing::NoSuchZone {
                zone: it.zone.into(),
            })
        }
        "virtax.cluster.NoSuchRecord" => {
            let it: cluster::NoSuchRecord = decoded(bytes)?;
            Error::Missing(Missing::NoSuchRecord {
                kind: RecordKind::from_wire(it.kind()),
                name: it.name,
            })
        }
        "virtax.cluster.NoSuchIssuer" => {
            let it: cluster::NoSuchIssuer = decoded(bytes)?;
            Error::Missing(Missing::NoSuchIssuer {
                issuer: it.issuer.into(),
            })
        }
        "virtax.cluster.NoSuchCertificate" => {
            let it: cluster::NoSuchCertificate = decoded(bytes)?;
            Error::Missing(Missing::NoSuchCertificate {
                certificate: it.certificate.into(),
            })
        }
        "virtax.init.NoSuchExec" => {
            let it: api::inside::NoSuchExec = decoded(bytes)?;
            Error::Missing(Missing::NoSuchExec { exec: it.exec })
        }
        "virtax.init.ExecNameTaken" => {
            let it: api::inside::ExecNameTaken = decoded(bytes)?;
            Error::Conflict(Conflict::ExecNameTaken { exec: it.exec })
        }
        "virtax.init.NothingListens" => {
            let _: api::inside::NothingListens = decoded(bytes)?;
            Error::Missing(Missing::NothingListens)
        }
        "virtax.init.NoSuchService" => {
            let it: api::inside::NoSuchService = decoded(bytes)?;
            Error::Missing(Missing::NoSuchService {
                service: it.service,
            })
        }
        "virtax.cluster.NoSuchGuestService" => {
            let it: cluster::NoSuchGuestService = decoded(bytes)?;
            Error::Missing(Missing::NoSuchGuestService {
                service: it.service,
            })
        }
        "virtax.cluster.NoSuchHostService" => {
            let it: cluster::NoSuchHostService = decoded(bytes)?;
            Error::Missing(Missing::NoSuchHostService {
                service: it.service,
            })
        }
        "virtax.cluster.PortTaken" => {
            let it: cluster::PortTaken = decoded(bytes)?;
            Error::Conflict(Conflict::PortTaken {
                port: u16::try_from(it.port).ok()?,
                address: it.address,
            })
        }
        "virtax.cluster.HostNameTaken" => {
            let it: cluster::HostNameTaken = decoded(bytes)?;
            Error::Conflict(Conflict::HostNameTaken {
                hostname: it.hostname,
            })
        }
        "virtax.cluster.ZoneTaken" => {
            let it: cluster::ZoneTaken = decoded(bytes)?;
            Error::Conflict(Conflict::ZoneTaken {
                zone: it.zone.into(),
            })
        }
        "virtax.cluster.MadeByCluster" => {
            let it: cluster::MadeByCluster = decoded(bytes)?;
            Error::Conflict(Conflict::MadeByCluster {
                kind: RecordKind::from_wire(it.kind()),
                name: it.name,
            })
        }
        "virtax.cluster.ZoneInUse" => {
            let it: cluster::ZoneInUse = decoded(bytes)?;
            Error::Conflict(Conflict::ZoneInUse {
                zone: it.zone.into(),
            })
        }
        "virtax.cluster.CertificateInUse" => {
            let it: cluster::CertificateInUse = decoded(bytes)?;
            Error::Conflict(Conflict::CertificateInUse {
                certificate: it.certificate.into(),
            })
        }
        "virtax.machine.SecretInUse" => {
            let it: model::SecretInUse = decoded(bytes)?;
            Error::Conflict(Conflict::SecretInUse {
                secret: secret(it.secret),
            })
        }
        "virtax.machine.StoreInUse" => {
            let it: model::StoreInUse = decoded(bytes)?;
            Error::Conflict(Conflict::StoreInUse {
                store: it.store.into(),
            })
        }
        "virtax.cluster.NoFreePort" => {
            let it: cluster::NoFreePort = decoded(bytes)?;
            Error::Exhausted(Exhausted::NoFreePort {
                address: it.address,
            })
        }
        "virtax.control.machine.NotASpan" => {
            let it: api::machine::NotASpan = decoded(bytes)?;
            Error::Invalid(Invalid::NotASpan {
                held_still_at_most: it.held_still_at_most,
            })
        }
        "virtax.machine.NotAVni" => {
            let it: model::NotAVni = decoded(bytes)?;
            Error::Invalid(Invalid::NotAVni { vni: it.vni })
        }
        "virtax.machine.NotATarget" => {
            let it: model::NotATarget = decoded(bytes)?;
            Error::Invalid(Invalid::NotATarget { target: it.target })
        }
        "virtax.machine.NoTargets" => {
            let it: model::NoTargets = decoded(bytes)?;
            let missing = match model::no_targets::Missing::try_from(it.missing).ok()? {
                model::no_targets::Missing::Import => TargetList::Import,
                model::no_targets::Missing::Export => TargetList::Export,
                model::no_targets::Missing::Unspecified => return None,
            };
            Error::Invalid(Invalid::NoTargets { missing })
        }
        "virtax.machine.NoRangeGiven" => Error::Invalid(Invalid::NoRangeGiven),
        "virtax.machine.InOwnAddresses" => {
            let it: model::InOwnAddresses = decoded(bytes)?;
            Error::Invalid(Invalid::InOwnAddresses {
                range: it.range,
                addresses: it.addresses,
            })
        }
        "virtax.machine.NotConnected" => {
            let it: model::NotConnected = decoded(bytes)?;
            Error::Conflict(Conflict::NotConnected {
                network: NetworkId::from(it.network),
            })
        }
        "virtax.machine.NetConnected" => {
            let it: model::NetConnected = decoded(bytes)?;
            Error::Conflict(Conflict::NetConnected {
                machine: MachineId::from(it.machine),
                net: it.net,
            })
        }
        "virtax.machine.NoEndpointThere" => {
            let it: model::NoEndpointThere = decoded(bytes)?;
            Error::Conflict(Conflict::NoEndpointThere {
                node: it.node.into(),
            })
        }
        "virtax.machine.ReservedInTheFabric" => {
            let it: model::ReservedInTheFabric = decoded(bytes)?;
            Error::Forbidden(Forbidden::ReservedInTheFabric {
                vni: it.vni,
                targets: it.targets,
            })
        }
        "virtax.machine.NotInAddresses" => {
            let it: model::NotInAddresses = decoded(bytes)?;
            Error::Invalid(Invalid::NotInAddresses {
                range: it.range,
                addresses: it.addresses,
            })
        }
        "virtax.cluster.NotABlock" => {
            let it: cluster::NotABlock = decoded(bytes)?;
            Error::Invalid(Invalid::NotABlock { block: it.block })
        }
        "virtax.machine.NotOfTheNetwork" => {
            let it: model::NotOfTheNetwork = decoded(bytes)?;
            Error::Invalid(Invalid::NotOfTheNetwork {
                address: it.address,
                range: it.range,
            })
        }
        "virtax.machine.RangeTaken" => {
            let it: model::RangeTaken = decoded(bytes)?;
            Error::Conflict(Conflict::RangeTaken {
                range: it.range,
                network: it.network.map(NetworkId::from),
                address: it.address,
            })
        }
        _ => return None,
    };
    Some(failure)
}

fn other(class: Class, name: String, reason: String) -> Error {
    match class {
        Class::Invalid => Error::Invalid(Invalid::Other { name, reason }),
        Class::Missing => Error::Missing(Missing::Other { name, reason }),
        Class::Conflict => Error::Conflict(Conflict::Other { name, reason }),
        Class::Exhausted => Error::Exhausted(Exhausted::Other { name, reason }),
        Class::Forbidden => Error::Forbidden(Forbidden::Other { name, reason }),
        Class::Unavailable => Error::Unavailable(Unavailable::Other { name, reason }),
    }
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        let class = match status.code() {
            Code::InvalidArgument | Code::OutOfRange => Class::Invalid,
            Code::NotFound => Class::Missing,
            Code::FailedPrecondition | Code::AlreadyExists | Code::Aborted => Class::Conflict,
            Code::ResourceExhausted => Class::Exhausted,
            Code::PermissionDenied | Code::Unauthenticated => Class::Forbidden,
            Code::Unimplemented => return Self::Unavailable(Unavailable::NotInApi),
            Code::Ok
            | Code::Cancelled
            | Code::Unknown
            | Code::DeadlineExceeded
            | Code::Internal
            | Code::Unavailable
            | Code::DataLoss => Class::Unavailable,
        };
        let detail = RpcStatus::decode(status.details())
            .ok()
            .and_then(|status| status.details.into_iter().next());
        let Some(detail) = detail else {
            return match class {
                Class::Unavailable => Self::Transport(Transport::Broken {
                    source: Box::new(status),
                }),
                _ => other(class, String::new(), status.message().to_owned()),
            };
        };
        let name = detail
            .type_url
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_owned();
        known(&name, &detail.value, status.message())
            .unwrap_or_else(|| other(class, name, status.message().to_owned()))
    }
}

impl From<virtax_client::Unreachable> for Error {
    fn from(unreachable: virtax_client::Unreachable) -> Self {
        let api = match &unreachable {
            virtax_client::Unreachable::Lookup { api, .. }
            | virtax_client::Unreachable::NoAddresses { api }
            | virtax_client::Unreachable::Tls { api, .. } => api.to_string(),
        };
        Self::Transport(Transport::Unreachable {
            api,
            source: Box::new(unreachable),
        })
    }
}
