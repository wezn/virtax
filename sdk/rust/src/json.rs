//! What every answer is as JSON: the spec's own shape, which vx's `--json` prints and the API's JSON gives.

use std::time::{Duration, SystemTime};

use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};

use crate::certificates::{Certificate, CertificateSource, Issuer, IssuerFound, IssuerList};
use crate::disk::{Disk, DiskState, ImageSays};
use crate::error::{
    AskedPort, Conflict, Error, Exhausted, Forbidden, Given, Invalid, Missing, Unavailable, Unready,
};
use crate::gateways::{Gateway, HostKey, SshKey};
use crate::hosts::{Host, HostDns, HostTarget};
use crate::machine::{
    Block, CalledOff, Device, Egress, Ended, EnvValue, Inside, Machine, Most, Net, Ports, Rule,
    SecretFile, SecretRef, Shape, UsesService, Wanted,
};
use crate::network::{EvpnSeen, ExternSeen, Network};
use crate::point::{Point, PointDisk, PointState};
use crate::ports::{Held, PublicPort, Range, Target};
use crate::registry::RegistryCredential;
use crate::secrets::{Secret, SecretStore};
use crate::services::{GuestService, HostService};
use crate::units::Bytes;
use crate::zones::{DnsRecord, Zone};

/// Bytes as JSON writes them: a string in base64.
struct Base64<'a>(&'a [u8]);

impl Serialize for Base64<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use base64::Engine;
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(self.0))
    }
}

struct Time(SystemTime);

impl Serialize for Time {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&prost_types::Timestamp::from(self.0))
    }
}

struct Seconds(Duration);

impl Serialize for Seconds {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.0.as_secs())
    }
}

/// Writes an object's fields; one that has no value is left out.
struct Object<M>(M);

impl<M: SerializeMap> Object<M> {
    fn field<V: Serialize + ?Sized>(&mut self, name: &str, value: &V) -> Result<(), M::Error> {
        self.0.serialize_entry(name, value)
    }

    fn maybe<V: Serialize>(&mut self, name: &str, value: Option<V>) -> Result<(), M::Error> {
        match value {
            Some(value) => self.0.serialize_entry(name, &value),
            None => Ok(()),
        }
    }

    fn end(self) -> Result<M::Ok, M::Error> {
        self.0.end()
    }
}

fn object<S: Serializer>(serializer: S) -> Result<Object<S::SerializeMap>, S::Error> {
    serializer.serialize_map(None).map(Object)
}

impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u128(self.whole())
    }
}

impl Serialize for Most {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("cpus", &self.cpus.unwrap_or_default())?;
        out.field("memory", &self.memory.map(Bytes::whole).unwrap_or_default())?;
        out.end()
    }
}

impl Serialize for Ports {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::One(port) => serializer.serialize_u16(*port),
            Self::Span(from, to) => {
                let mut out = object(serializer)?;
                out.field("from", from)?;
                out.field("to", to)?;
                out.end()
            }
        }
    }
}

struct Span(u32, u32);

impl Serialize for Span {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("from", &self.0)?;
        out.field("to", &self.1)?;
        out.end()
    }
}

impl Serialize for Rule {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("action", &self.action)?;
        out.field("to", &self.to)?;
        out.maybe("protocol", self.protocol)?;
        out.field("ports", &self.ports)?;
        out.end()
    }
}

impl Serialize for Egress {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Everything => serializer.serialize_bool(true),
            Self::Nothing => serializer.serialize_bool(false),
            Self::Rules(rules) => {
                let mut out = serializer.serialize_seq(Some(rules.len()))?;
                for rule in rules {
                    out.serialize_element(rule)?;
                }
                out.end()
            }
        }
    }
}

impl Serialize for Block {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("kind", "block")?;
        out.field("name", &self.name)?;
        out.field("disk", &self.disk)?;
        out.maybe("mountAt", self.mount_at.as_ref())?;
        out.end()
    }
}

impl Serialize for Net {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("kind", "net")?;
        out.field("name", &self.name)?;
        out.field("network", &self.network)?;
        out.maybe("address", self.address.as_ref())?;
        out.field("egress", &self.egress)?;
        out.field("names", &self.names)?;
        out.end()
    }
}

impl Serialize for Device {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Block(block) => block.serialize(serializer),
            Self::Net(net) => net.serialize(serializer),
        }
    }
}

impl Serialize for Shape {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("cpus", &self.cpus)?;
        out.field("memory", &self.memory)?;
        out.maybe("most", self.most)?;
        out.field("kind", &self.kind)?;
        out.field("devices", &self.devices)?;
        out.end()
    }
}

impl Serialize for SecretRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("store", &self.store)?;
        out.field("name", &self.name)?;
        out.end()
    }
}

impl Serialize for EnvValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Text(text) => serializer.serialize_str(text),
            Self::Secret(secret) => secret.serialize(serializer),
        }
    }
}

impl Serialize for SecretFile {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("path", &self.path)?;
        out.field("secret", &self.secret)?;
        out.maybe("mode", self.mode)?;
        out.maybe("user", self.user.as_ref())?;
        out.end()
    }
}

impl Serialize for UsesService {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("service", &self.service)?;
        out.maybe("config", self.config.as_ref())?;
        out.end()
    }
}

impl Serialize for Inside {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("command", &self.run.command)?;
        out.field("args", &self.run.args)?;
        out.maybe("workdir", self.run.workdir.as_ref())?;
        out.maybe("user", self.run.user.as_ref())?;
        out.maybe("whenItEnds", self.run.when_it_ends)?;
        out.maybe("stopSignal", self.run.stop_signal.as_ref())?;
        out.field("env", &self.environment.env)?;
        out.field("envFrom", &self.environment.env_from)?;
        out.field("files", &self.environment.files)?;
        out.field("services", &self.services)?;
        out.end()
    }
}

impl Serialize for Ended {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        match self {
            Self::Code(code) => out.field("code", code)?,
            Self::Signal(signal) => out.field("signal", signal)?,
        }
        out.end()
    }
}

impl Serialize for CalledOff {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("doing", &self.doing)?;
        out.field("why", &self.why)?;
        out.maybe("at", self.at.map(Time))?;
        out.end()
    }
}

impl Serialize for Machine {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("name", &self.name)?;
        out.field("labels", &self.labels)?;
        out.field("tags", &self.tags)?;
        out.maybe("made", self.made.map(Time))?;
        out.field("shape", &self.shape)?;
        out.maybe("inside", self.inside.as_ref())?;
        out.maybe("ended", self.ended.as_ref())?;
        out.maybe("on", self.on.as_ref())?;
        out.field("phase", &self.phase)?;
        out.field("wanted", &self.wanted)?;
        out.maybe("from", self.from.as_ref())?;
        out.maybe("waiting", self.waiting.as_ref())?;
        out.maybe("moving", self.moving.as_ref())?;
        out.maybe(
            "heldStillAtMost",
            self.held_still_at_most
                .map(|span| u64::try_from(span.as_millis()).unwrap_or(u64::MAX)),
        )?;
        out.maybe("gently", self.gently.map(Seconds))?;
        out.maybe("calledOff", self.called_off.as_ref())?;
        out.end()
    }
}

impl Serialize for Wanted {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("machine", &self.machine)?;
        out.field("wanted", &self.wanted)?;
        out.maybe("gently", self.gently.map(Seconds))?;
        out.end()
    }
}

impl Serialize for ImageSays {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("image", &self.image)?;
        out.field("command", &self.command)?;
        out.field("args", &self.args)?;
        out.field("env", &self.env)?;
        out.maybe("workdir", self.workdir.as_ref())?;
        out.maybe("user", self.user.as_ref())?;
        out.maybe("stopSignal", self.stop_signal.as_ref())?;
        out.end()
    }
}

impl Serialize for Disk {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("name", &self.name)?;
        out.field("labels", &self.labels)?;
        out.field("tags", &self.tags)?;
        out.maybe("made", self.made.map(Time))?;
        out.field("size", &self.size)?;
        out.field("ready", &matches!(self.state, DiskState::Ready))?;
        out.field("frozen", &self.frozen)?;
        out.maybe("says", self.says.as_ref())?;
        match &self.state {
            DiskState::Failed { why } => out.field("failed", why)?,
            DiskState::Making {
                waiting: Some(waiting),
            } => out.field("waiting", waiting)?,
            DiskState::Making { waiting: None } | DiskState::Ready => {}
        }
        out.maybe("doubtful", self.doubtful.as_ref())?;
        out.end()
    }
}

impl Serialize for Network {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("name", &self.name)?;
        out.field("labels", &self.labels)?;
        out.field("tags", &self.tags)?;
        out.maybe("made", self.made.map(Time))?;
        out.maybe("range", self.range.as_ref())?;
        out.maybe("extern", self.r#extern.as_ref())?;
        out.end()
    }
}

impl Serialize for ExternSeen {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        match self {
            Self::Evpn(evpn) => {
                out.field("kind", "evpn")?;
                out.field("evpn", evpn)?;
            }
            Self::Unknown => out.field("kind", "unknown")?,
        }
        out.end()
    }
}

impl Serialize for EvpnSeen {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        struct Routes(u64, u64);
        impl Serialize for Routes {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut out = object(serializer)?;
                out.field("learned", &self.0)?;
                out.field("announced", &self.1)?;
                out.end()
            }
        }
        struct Sessions(u32, u32);
        impl Serialize for Sessions {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut out = object(serializer)?;
                out.field("up", &self.0)?;
                out.field("of", &self.1)?;
                out.end()
            }
        }
        let mut out = object(serializer)?;
        out.field("vni", &self.vni)?;
        out.field("import", &self.import)?;
        out.field("export", &self.export)?;
        out.field(
            "routes",
            &Routes(self.routes.learned, self.routes.announced),
        )?;
        out.field("sessions", &Sessions(self.sessions.up, self.sessions.of))?;
        out.maybe("said", self.said.map(Time))?;
        out.end()
    }
}

impl Serialize for PointDisk {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("name", &self.name)?;
        out.field("disk", &self.disk)?;
        out.end()
    }
}

impl Serialize for Point {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("of", &self.of)?;
        out.field("name", &self.name)?;
        out.field("labels", &self.labels)?;
        out.field("tags", &self.tags)?;
        out.maybe("made", self.made.map(Time))?;
        out.field("shape", &self.shape)?;
        out.field("disks", &self.disks)?;
        out.maybe("inside", self.inside.as_ref())?;
        out.field("ready", &matches!(self.state, PointState::Ready))?;
        if let PointState::Failed { why } = &self.state {
            out.field("failed", why)?;
        }
        out.maybe("doubtful", self.doubtful.as_ref())?;
        out.end()
    }
}

/// A failure as JSON: its class, the API's sentence, and its fields.
impl Serialize for Error {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field(
            "failure",
            self.class().unwrap_or(crate::Class::Unavailable).as_str(),
        )?;
        out.field("reason", &self.reason())?;
        match self {
            Self::Exhausted(Exhausted::NoAddressFree { block }) => out.field("block", block)?,
            Self::Invalid(failure) => invalid(failure, &mut out)?,
            Self::Missing(failure) => missing(failure, &mut out)?,
            Self::Conflict(failure) => conflict(failure, &mut out)?,
            Self::Exhausted(Exhausted::NoRoom { why }) => out.maybe("why", why.as_ref())?,
            Self::Forbidden(Forbidden::ReservedInTheFabric { vni, targets }) => {
                out.maybe("vni", vni.as_ref())?;
                out.field("targets", targets)?
            }
            Self::Exhausted(Exhausted::PoolFull | Exhausted::Other { .. })
            | Self::Forbidden(
                Forbidden::Unproven | Forbidden::NeedsPerson | Forbidden::Other { .. },
            )
            | Self::Unavailable(Unavailable::NoProvider)
            | Self::Unavailable(
                Unavailable::NoLeader | Unavailable::NotInApi | Unavailable::Other { .. },
            )
            | Self::Transport(_) => {}
            Self::Forbidden(Forbidden::NotAdmitted { email }) => out.field("email", email)?,
            Self::Forbidden(Forbidden::Denied { path })
            | Self::Exhausted(Exhausted::NoSpace { path })
            | Self::Unavailable(Unavailable::IoError { path }) => {
                out.field("path", &Base64(path))?
            }
            Self::Exhausted(Exhausted::NoFreePort { address }) => {
                out.maybe("address", address.as_ref())?
            }
            Self::Unavailable(Unavailable::OutcomeUnknown { why }) => out.field("why", why)?,
            Self::Unavailable(Unavailable::NotBuilt { what }) => out.field("what", what)?,
            Self::Unavailable(
                Unavailable::Unreachable { machine } | Unavailable::DisksNotSaid { machine },
            ) => out.field("machine", machine)?,
            Self::Unavailable(Unavailable::NotSettled { machine, on }) => {
                out.field("machine", machine)?;
                out.field("on", on)?
            }
            Self::Unavailable(Unavailable::RulesNotAgreed {
                needs,
                agreed,
                waits_for,
            }) => {
                out.field("needs", needs)?;
                out.field("agreed", agreed)?;
                out.field("waitsFor", waits_for)?
            }
        }
        out.end()
    }
}

fn invalid<M: SerializeMap>(failure: &Invalid, out: &mut Object<M>) -> Result<(), M::Error> {
    match failure {
        Invalid::NameTwice { name } | Invalid::NotAName { name } => out.field("name", name),
        Invalid::NothingToRun { disk } => out.field("disk", disk),
        Invalid::NotSmaller { size } => out.field("size", size),
        Invalid::NotASignal { signal } => out.field("signal", signal),
        Invalid::NotTaken { why } => out.field("why", why),
        Invalid::OverLimit { what, .. } => out.field("what", what),
        Invalid::NotGiven { field } => out.field("field", field),
        Invalid::RuleNotRead { rule, what } => {
            out.field("rule", rule)?;
            out.field("what", what)
        }
        Invalid::OverMost { most } => out.field("most", most),
        Invalid::NotAStep { below, above } => {
            out.field("below", below)?;
            out.maybe("above", *above)
        }
        Invalid::OtherRegistry {
            credential,
            registry,
            image,
        } => {
            out.field("credential", credential)?;
            out.field("registry", registry)?;
            out.field("image", image)
        }
        Invalid::NotWorker { node } => out.field("node", node),
        Invalid::NotInRange { address } => out.field("address", address),
        Invalid::NotForPorts { range } => out.field("range", range),
        Invalid::PortNotGiven { range, port } => {
            out.field("range", range)?;
            out.field("port", port)
        }
        Invalid::NotAPort {
            asked: AskedPort::Port(port),
        } => out.field("port", port),
        Invalid::NotAPort {
            asked: AskedPort::Ports(from, to),
        } => out.field("ports", &Span(*from, *to)),
        Invalid::Unneeded { host } => out.maybe("host", host.as_ref()),
        Invalid::NotInZone { name, zone } => {
            out.field("name", name)?;
            out.field("zone", zone)
        }
        Invalid::NoIssuer | Invalid::NotAKey => Ok(()),
        Invalid::NotAsGiven { field, given } => {
            out.field("field", field)?;
            match given {
                Given::Span(span) => out.field("given", &format!("{span:?}")),
                Given::Total(total) => out.field("given", total),
            }
        }
        Invalid::OutsideZones { hostname } | Invalid::CannotProveWildcard { hostname } => {
            out.field("hostname", hostname)
        }
        Invalid::NotCovered {
            certificate,
            hostname,
        } => {
            out.field("certificate", certificate)?;
            out.field("hostname", hostname)
        }
        Invalid::NotACertificate { certificate, key } => {
            out.field("certificate", certificate)?;
            out.field("key", key)
        }
        Invalid::NotIssued { certificate } => out.field("certificate", certificate),
        Invalid::NotASpan { held_still_at_most } => {
            out.field("heldStillAtMost", held_still_at_most)
        }
        Invalid::NotAVni { vni } => out.field("vni", vni),
        Invalid::NotATarget { target } => out.field("target", target),
        Invalid::NoTargets { missing } => out.field("missing", missing),
        Invalid::NoRangeGiven => Ok(()),
        Invalid::InOwnAddresses { range, addresses }
        | Invalid::NotInAddresses { range, addresses } => {
            out.field("range", range)?;
            out.field("addresses", addresses)
        }
        Invalid::NotABlock { block } => out.field("block", block),
        Invalid::NotOfTheNetwork { address, range } => {
            out.field("address", address)?;
            out.field("range", range)
        }
        Invalid::NoApi { variable } | Invalid::NotReadable { variable } => {
            out.field("variable", variable)
        }
        Invalid::Loop { path } => out.field("path", &Base64(path)),
        Invalid::TooLong { path } => out.field("path", &Base64(path)),
        Invalid::BadPath => Ok(()),
        Invalid::SizeMismatch { said, arrived } => {
            out.field("said", said)?;
            out.field("arrived", arrived)
        }
        Invalid::NoSuchUser { user } => out.field("user", user),
        Invalid::Refused => Ok(()),
        Invalid::Other { .. } => Ok(()),
    }
}

fn missing<M: SerializeMap>(failure: &Missing, out: &mut Object<M>) -> Result<(), M::Error> {
    match failure {
        Missing::NoSuchMachine { machine } => out.field("machine", machine),
        Missing::NoSuchDisk { disk } => out.field("disk", disk),
        Missing::NoSuchNetwork { network } => out.field("network", network),
        Missing::NoSuchPoint { point } => out.field("point", point),
        Missing::NoSuchDevice { name } => out.field("name", name),
        Missing::NoSuchStore { store } => out.field("store", store),
        Missing::NoSuchSecret { secret } => out.field("secret", secret),
        Missing::NoSuchCredential { credential } => out.field("credential", credential),
        Missing::NoSuchNode { node } => out.field("node", node),
        Missing::NoSuchRange { range } => out.field("range", range),
        Missing::NoSuchPort { port } => out.field("port", port),
        Missing::NoSuchGateway { gateway } => out.field("gateway", gateway),
        Missing::NoSuchSshKey { key } => out.field("key", key),
        Missing::NoSuchHost { host } => out.field("host", host),
        Missing::NoSuchZone { zone } => out.field("zone", zone),
        Missing::NoSuchRecord { name, kind } => {
            out.field("name", name)?;
            out.field("kind", kind)
        }
        Missing::NoSuchIssuer { issuer } => out.field("issuer", issuer),
        Missing::NoSuchCertificate { certificate } => out.field("certificate", certificate),
        Missing::NothingListens | Missing::NoLicense => Ok(()),
        Missing::NoSuchExec { exec } => out.field("exec", exec),
        Missing::NoSuchGuestService { service }
        | Missing::NoSuchHostService { service }
        | Missing::NoSuchService { service } => out.field("service", service),
        Missing::NotFound { path } => out.field("path", &Base64(path)),
        Missing::NoSuchAttempt => Ok(()),
        Missing::NoSuchPairing => Ok(()),
        Missing::NoSuchKey { key } => out.field("key", key),
        Missing::Other { .. } => Ok(()),
    }
}

fn conflict<M: SerializeMap>(failure: &Conflict, out: &mut Object<M>) -> Result<(), M::Error> {
    match failure {
        Conflict::WrongPhase { phase, toward } => {
            out.field("phase", phase)?;
            out.maybe("toward", *toward)
        }
        Conflict::NameInUse { name } => out.field("name", name),
        Conflict::DiskInUse { disk, machine } => {
            out.field("disk", disk)?;
            out.field("machine", machine)
        }
        Conflict::DiskFrozen { disk } => out.field("disk", disk),
        Conflict::DiskHeld { disk, point } => {
            out.field("disk", disk)?;
            out.field("point", point)
        }
        Conflict::DiskNotLetGo { disk, worker } => {
            out.field("disk", disk)?;
            out.field("worker", worker)
        }
        Conflict::DiskInDoubt { disk } => out.field("disk", disk),
        Conflict::DiskNotWhole { disk, worker } => {
            out.field("disk", disk)?;
            match worker {
                Some(worker) => out.field("worker", worker),
                None => Ok(()),
            }
        }
        Conflict::NotReady { what } => match what {
            Unready::Disk(disk) => out.field("disk", disk),
            Unready::Point(point) => out.field("point", point),
        },
        Conflict::NeverReady { disk, why } => {
            out.field("disk", disk)?;
            out.field("why", why)
        }
        Conflict::PointFailed { point, why } => {
            out.field("point", point)?;
            out.field("why", why)
        }
        Conflict::Mismatch { device } => out.field("device", device),
        Conflict::AddressTaken { address } => out.field("address", address),
        Conflict::NetworkInUse { network } | Conflict::NotConnected { network } => {
            out.field("network", network)
        }
        Conflict::NetConnected { machine, net } => {
            out.field("machine", machine)?;
            out.field("net", net)
        }
        Conflict::NoEndpointThere { node } => out.field("node", node),
        Conflict::NoInit { machine } => out.field("machine", machine),
        Conflict::BootBlockStays { block } => out.field("block", block),
        Conflict::NotDrained { node } => out.field("node", node),
        Conflict::NotArriving { machine } => out.field("machine", machine),
        Conflict::RunsThere { machine, on } | Conflict::NotHeard { machine, on } => {
            out.field("machine", machine)?;
            out.field("on", on)
        }
        Conflict::PortTaken { port, address } => {
            out.field("port", port)?;
            out.maybe("address", address.as_ref())
        }
        Conflict::HostNameTaken { hostname } => out.field("hostname", hostname),
        Conflict::ZoneTaken { zone } | Conflict::ZoneInUse { zone } => out.field("zone", zone),
        Conflict::MadeByCluster { name, kind } => {
            out.field("name", name)?;
            out.field("kind", kind)
        }
        Conflict::CertificateInUse { certificate } => out.field("certificate", certificate),
        Conflict::SecretInUse { secret } => out.field("secret", secret),
        Conflict::StoreInUse { store } => out.field("store", store),
        Conflict::RangeTaken {
            range,
            network,
            address,
        } => {
            out.field("range", range)?;
            out.maybe("network", network.as_ref())?;
            out.maybe("address", address.as_ref())
        }
        Conflict::KeyTwice { key } => out.field("key", key),
        Conflict::NotMoving { machine } => out.field("machine", machine),
        Conflict::ExecNameTaken { exec } => out.field("exec", exec),
        Conflict::CannotFollow { applies, agreed } => {
            out.field("applies", applies)?;
            out.field("agreed", agreed)
        }
        Conflict::Exists { path } => out.field("path", &Base64(path)),
        Conflict::IsDirectory { path } => out.field("path", &Base64(path)),
        Conflict::NotDirectory { path } => out.field("path", &Base64(path)),
        Conflict::NotEmpty { path } => out.field("path", &Base64(path)),
        Conflict::NotRegular { path } => out.field("path", &Base64(path)),
        Conflict::Busy { path } => out.field("path", &Base64(path)),
        Conflict::CrossDevice { path } => out.field("path", &Base64(path)),
        Conflict::ReadOnly { path } => out.field("path", &Base64(path)),
        Conflict::Other { .. } => Ok(()),
    }
}

macro_rules! described_fields {
    ($out:ident, $thing:expr) => {
        $out.field("name", &$thing.name)?;
        $out.field("labels", &$thing.labels)?;
        $out.field("tags", &$thing.tags)?;
        $out.maybe("made", $thing.made.map(Time))?;
    };
}

impl Serialize for Held {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("address", &self.address)?;
        out.field("by", &self.by)?;
        out.end()
    }
}

impl Serialize for Range {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("name", &self.name)?;
        out.field("use", &self.used_for)?;
        out.field("blocks", &self.blocks)?;
        out.field("held", &self.held)?;
        out.field("only", &self.only)?;
        out.end()
    }
}

impl Serialize for Target {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("machine", &self.machine)?;
        out.field("net", &self.net)?;
        out.field("port", &self.port)?;
        out.end()
    }
}

impl Serialize for PublicPort {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("range", &self.range)?;
        out.field("address", &self.address)?;
        out.field("port", &self.port)?;
        out.field("protocol", &self.protocol)?;
        out.maybe("to", self.to.as_ref())?;
        out.field("from", &self.from)?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for GuestService {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("name", &self.name)?;
        out.field("image", &self.image)?;
        out.field("command", &self.command)?;
        out.field("hooks", &self.hooks)?;
        out.maybe("keeps", self.keeps.as_ref())?;
        out.end()
    }
}

impl Serialize for HostService {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("name", &self.name)?;
        out.field("at", &self.at)?;
        out.field("image", &self.image)?;
        out.field("command", &self.command)?;
        out.field("args", &self.args)?;
        out.maybe("config", self.config.as_ref())?;
        out.field("variables", &self.variables)?;
        out.end()
    }
}

impl Serialize for crate::Applies {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("from", &self.from)?;
        out.field("to", &self.to)?;
        out.end()
    }
}

impl Serialize for HostKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("key", &self.key)?;
        out.field("fingerprint", &self.fingerprint)?;
        out.end()
    }
}

impl Serialize for SshKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("key", &self.key)?;
        out.field("fingerprint", &self.fingerprint)?;
        out.field("users", &self.users)?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for Gateway {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("range", &self.range)?;
        out.field("address", &self.address)?;
        out.field("port", &self.port)?;
        out.field("held", &self.held)?;
        out.maybe("to", self.to.as_ref())?;
        out.field("from", &self.from)?;
        out.field("hostKey", &self.host_key)?;
        out.field("keys", &self.keys)?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for HostTarget {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("machine", &self.machine)?;
        out.field("port", &self.port)?;
        out.end()
    }
}

impl Serialize for HostDns {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        match self {
            Self::Cluster { zone } => {
                out.field("by", "cluster")?;
                out.field("zone", zone)?;
            }
            Self::Owner { addresses } => {
                out.field("by", "owner")?;
                out.field("addresses", addresses)?;
            }
        }
        out.end()
    }
}

impl Serialize for Host {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("hostname", &self.hostname)?;
        out.field("mode", &self.mode)?;
        out.maybe("to", self.to.as_ref())?;
        out.maybe("certificate", self.certificate.as_ref())?;
        out.field("from", &self.from)?;
        out.maybe("proxyProtocol", self.proxy_protocol)?;
        out.field("wakes", &self.wakes)?;
        out.maybe("dns", self.dns.as_ref())?;
        out.field("resolves", &self.resolves)?;
        out.field("ready", &self.ready)?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for DnsRecord {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("name", &self.name)?;
        out.field("kind", &self.kind)?;
        out.field("values", &self.values)?;
        out.field("ttl", &Seconds(self.ttl))?;
        out.field("by", &self.by)?;
        out.end()
    }
}

impl Serialize for Zone {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("domain", &self.domain)?;
        out.field("nameServers", &self.name_servers)?;
        out.field("delegated", &self.delegated)?;
        out.field("records", &self.records)?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for Issuer {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        issuer_fields(self, &mut out)?;
        out.end()
    }
}

fn issuer_fields<M: SerializeMap>(issuer: &Issuer, out: &mut Object<M>) -> Result<(), M::Error> {
    match issuer {
        Issuer::Ca(ca) => {
            out.field("kind", "ca")?;
            out.field("name", &ca.name)?;
            out.field("certificate", &ca.certificate)?;
            out.maybe("days", ca.days)
        }
        Issuer::Acme(acme) => {
            out.field("kind", "acme")?;
            out.field("name", &acme.name)?;
            out.field("directory", &acme.directory)?;
            out.maybe("email", acme.email.as_ref())?;
            if let Some(key_id) = &acme.key_id {
                out.field("account", &KeyId(key_id))?;
            }
            out.field("challenges", &acme.challenges)
        }
    }
}

struct KeyId<'a>(&'a str);

impl Serialize for KeyId<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("keyId", self.0)?;
        out.end()
    }
}

impl Serialize for IssuerFound {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        issuer_fields(&self.issuer, &mut out)?;
        out.field("default", &self.default)?;
        out.end()
    }
}

impl Serialize for IssuerList {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("issuers", &self.issuers)?;
        out.maybe("default", self.default.as_ref())?;
        out.end()
    }
}

impl Serialize for CertificateSource {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        match self {
            Self::Secrets { certificate, key } => {
                out.field("kind", "secrets")?;
                out.field("certificate", certificate)?;
                out.field("key", key)?;
            }
            Self::Issuer { issuer } => {
                out.field("kind", "issuer")?;
                out.field("issuer", issuer)?;
            }
        }
        out.end()
    }
}

impl Serialize for Certificate {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("hostnames", &self.hostnames)?;
        out.maybe("source", self.source.as_ref())?;
        out.field("state", &self.state)?;
        out.maybe("why", self.why.as_ref())?;
        out.maybe("expires", self.expires.map(Time))?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for SecretStore {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("secrets", &self.secrets)?;
        described_fields!(out, self);
        out.end()
    }
}

impl Serialize for Secret {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("store", &self.store)?;
        out.field("name", &self.name)?;
        out.maybe("set", self.set.map(Time))?;
        out.field("usedBy", &self.used_by)?;
        out.end()
    }
}

impl Serialize for RegistryCredential {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("registry", &self.registry)?;
        out.field("username", &self.username)?;
        out.maybe("secret", self.secret.as_ref())?;
        described_fields!(out, self);
        out.end()
    }
}

macro_rules! named {
    ($($kind:ty),*) => {$(
        impl Serialize for $kind {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.name())
            }
        }
    )*};
}

named!(
    crate::license::Feature,
    crate::license::Terms,
    crate::license::Rejection,
    crate::license::Standing,
    crate::usage_reports::Because,
    crate::usage_reports::NodeKind
);

impl Serialize for crate::license::License {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("id", &self.id)?;
        out.field("licensee", &self.licensee)?;
        out.maybe("issued", self.issued.map(Time))?;
        out.maybe("expires", self.expires.map(Time))?;
        out.field("grace", &self.grace)?;
        out.maybe("cluster", self.cluster.as_ref())?;
        out.field("features", &self.features)?;
        out.maybe("terms", self.terms)?;
        out.end()
    }
}

impl Serialize for crate::license::LicenseSeen {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use crate::license::Licensed;
        let mut out = object(serializer)?;
        out.maybe("cluster", self.cluster.as_ref())?;
        out.field("state", self.licensed.name())?;
        match &self.licensed {
            Licensed::None => {}
            Licensed::Held { license, .. } => out.field("license", license)?,
            Licensed::Rejected { why } => out.field("why", why)?,
        }
        out.end()
    }
}

impl Serialize for crate::usage_reports::NodeSize {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("kind", &self.kind)?;
        out.maybe("cpus", self.cpus)?;
        out.maybe("memory", self.memory)?;
        out.end()
    }
}

impl Serialize for crate::usage_reports::ReportLicense {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use crate::usage_reports::ReportLicense;
        let mut out = object(serializer)?;
        out.field("state", self.name())?;
        if let ReportLicense::Held {
            id,
            licensee,
            features,
            ..
        } = self
        {
            out.field("id", id)?;
            out.field("licensee", licensee)?;
            out.field("features", features)?;
        }
        out.end()
    }
}

impl Serialize for crate::usage_reports::UsageReport {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("format", &self.format)?;
        out.field("cluster", &self.cluster)?;
        out.field("release", &self.release)?;
        out.field("commit", &self.commit)?;
        out.maybe("sent", self.sent.map(Time))?;
        out.field("license", &self.license)?;
        out.field("nodes", &self.nodes)?;
        out.field("controls", &self.controls)?;
        out.field("workers", &self.workers)?;
        out.field("ingress", &self.ingress)?;
        out.field("workerCpus", &self.worker_cpus)?;
        out.field("workerMemory", &self.worker_memory)?;
        out.field("machines", &self.machines)?;
        out.field("machineCpus", &self.machine_cpus)?;
        out.field("machineMemory", &self.machine_memory)?;
        out.field("disks", &self.disks)?;
        out.field("networks", &self.networks)?;
        out.field("points", &self.points)?;
        out.end()
    }
}

impl Serialize for crate::usage_reports::Reporting {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = object(serializer)?;
        out.field("sent", &self.sent)?;
        out.field("because", &self.because)?;
        out.maybe("last", self.last.map(Time))?;
        out.maybe("next", self.next.as_ref())?;
        out.end()
    }
}
