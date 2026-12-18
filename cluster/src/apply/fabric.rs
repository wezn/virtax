//! The seventh rules: networks connected to a fabric, a worker's endpoint,
//! and addresses that are one net's within a scope.

use super::{Applied, Refusal, malformed, model, noted, proto};
use crate::state::State;

/// Where an address is one net's: the cluster's own addresses, or those of
/// one routed network of a fabric, told by its number there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scope {
    Cluster,
    Evpn(u32),
}

impl Scope {
    /// The scope as a net carries it: none for the cluster's own.
    pub fn carried(self) -> Option<u32> {
        match self {
            Self::Cluster => None,
            Self::Evpn(vni) => Some(vni),
        }
    }

    pub fn of_carried(carried: Option<u32>) -> Self {
        carried.map_or(Self::Cluster, Self::Evpn)
    }
}

/// The routed network `network` is connected to, by its number; none for a
/// network of the cluster's own, which every network is below the seventh
/// rules.
pub fn evpn_of(state: &State, network: &proto::KeptNetwork) -> Option<u32> {
    if !crate::rules::seventh(state) {
        return None;
    }
    match network.extern_.as_ref()?.kind.as_ref()? {
        model::extern_::Kind::Evpn(evpn) => Some(evpn.vni),
    }
}

/// The scope the nets of `network` have their addresses in.
pub fn scope_of(state: &State, network: &proto::KeptNetwork) -> Scope {
    Scope::of_carried(evpn_of(state, network))
}

/// The scope `network`'s own row puts it in, whatever the rules: the
/// network's extern is set only from the seventh rules.
pub fn scope_of_row(network: &proto::KeptNetwork) -> Scope {
    match network
        .extern_
        .as_ref()
        .and_then(|extern_| extern_.kind.as_ref())
    {
        Some(model::extern_::Kind::Evpn(evpn)) => Scope::Evpn(evpn.vni),
        None => Scope::Cluster,
    }
}

const LARGEST_VNI: u32 = virtax_fabric_names::Vni::MOST;

/// A route target as written: the one rule, the fabric's names'.
pub use virtax_fabric_names::is_target;

/// A list of targets judged for its form, each target read once by the
/// fabric's names' one rule: none given; more than [`TARGETS`] by value (two
/// spellings of one target are one, as the fabric counts them, and what is
/// no target counts once for each way it is written); then the first that
/// is no target.
pub fn targets(given: &[String], missing: model::no_targets::Missing) -> Result<(), Refusal> {
    if given.is_empty() {
        return Err(model::NoTargets {
            missing: missing as i32,
        }
        .into());
    }
    let read: Vec<Result<(u32, u32), &String>> = given
        .iter()
        .map(|text| {
            text.parse::<virtax_fabric_names::RouteTarget>()
                .map(virtax_fabric_names::RouteTarget::value)
                .map_err(|_| text)
        })
        .collect();
    let distinct = read.iter().collect::<std::collections::BTreeSet<_>>().len();
    if distinct > TARGETS {
        return Err(model::OverLimit {
            what: model::over_limit::What::Targets as i32,
        }
        .into());
    }
    match read.into_iter().find_map(Result::err) {
        Some(target) => Err(model::NotATarget {
            target: target.clone(),
        }
        .into()),
        None => Ok(()),
    }
}

const TARGETS: usize = virtax_fabric_names::MOST_TARGETS;

/// What a caller says of a routed network, judged for its form alone.
pub fn evpn_form(evpn: &model::Evpn) -> Result<(), Refusal> {
    if !(1..=LARGEST_VNI).contains(&evpn.vni) {
        return Err(model::NotAVni {
            vni: u64::from(evpn.vni),
        }
        .into());
    }
    targets(&evpn.import, model::no_targets::Missing::Import)?;
    targets(&evpn.export, model::no_targets::Missing::Export)
}

/// The routed network a network is to be connected to, from the change
/// that makes it, judged for its form: none when the change connects it to
/// nothing.
pub fn connecting(extern_: Option<&model::Extern>) -> Result<Option<&model::Evpn>, Refusal> {
    let Some(extern_) = extern_ else {
        return Ok(None);
    };
    match extern_.kind.as_ref() {
        Some(model::extern_::Kind::Evpn(evpn)) => {
            evpn_form(evpn)?;
            Ok(Some(evpn))
        }
        None => Err(malformed("what the network is connected to")),
    }
}

/// A change of a connected network's targets judged for its form, by the
/// door and by apply alike: each list given holds at least one target,
/// every one a target. A change of no kind gives neither list.
pub fn change_form(change: &model::ExternChange) -> Result<(), Refusal> {
    let Some(model::extern_change::Kind::Evpn(change)) = change.kind.as_ref() else {
        return Ok(());
    };
    if let Some(import) = &change.import {
        targets(&import.targets, model::no_targets::Missing::Import)?;
    }
    if let Some(export) = &change.export {
        targets(&export.targets, model::no_targets::Missing::Export)?;
    }
    Ok(())
}

/// The targets a connected network takes from now on, `change` laid over
/// what it has: each list given replaces the one it had.
pub fn reconnected(
    network: &proto::KeptNetwork,
    change: &model::ExternChange,
) -> Result<model::Extern, Refusal> {
    let Some(model::extern_::Kind::Evpn(had)) = network
        .extern_
        .as_ref()
        .and_then(|extern_| extern_.kind.as_ref())
    else {
        return Err(model::NotConnected {
            network: network.id.clone(),
        }
        .into());
    };
    change_form(change)?;
    let mut evpn = had.clone();
    if let Some(model::extern_change::Kind::Evpn(change)) = change.kind.as_ref() {
        if let Some(import) = &change.import {
            evpn.import.clone_from(&import.targets);
        }
        if let Some(export) = &change.export {
            evpn.export.clone_from(&export.targets);
        }
    }
    Ok(model::Extern {
        kind: Some(model::extern_::Kind::Evpn(evpn)),
    })
}

/// Whether a member's endpoint in a fabric has a session up, as the state
/// has it.
pub fn session_up(member: &proto::Member) -> bool {
    member
        .endpoint
        .as_ref()
        .is_some_and(|endpoint| endpoint.links.iter().any(|link| link.up))
}

/// Whether a member's build, as it last said, applies the seventh rules and
/// the rules the cluster has agreed: a build before them reads the wrapping
/// a connected network's frames travel under as an ordinary one, and would
/// carry them across scopes. A member that has said nothing is no such
/// build.
pub fn follows_seventh(state: &State, member: &proto::Member) -> bool {
    member
        .applies
        .is_some_and(|applies| crate::rules::seventh_number(applies.to))
        && crate::rules::can(member.applies, crate::rules_of(state))
}

/// Whether a member may have a machine of a connected network: its host's
/// endpoint has a session up and its build follows the seventh rules.
pub fn carries(state: &State, member: &proto::Member) -> bool {
    session_up(member) && follows_seventh(state, member)
}

/// The endpoint a worker said it has, or that it has none: from the seventh
/// rules. A node that is not a worker of the cluster is refused.
pub fn endpoint_said(state: &mut State, said: proto::EndpointSaid) -> Applied {
    let member = super::worker_at(state, &said.node)?;
    if member.endpoint != said.endpoint {
        super::in_place(state, &said.node, |member| member.endpoint = said.endpoint);
    }
    noted()
}
