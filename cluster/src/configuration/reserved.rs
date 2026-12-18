//! What of a fabric the cluster's networks are kept out of, as a control
//! node's configuration gives it under `[common.reserved]`: the routed
//! networks by their numbers and the route targets no network may name.

use serde::Deserialize;
pub use virtax_fabric_names::{RouteTarget, Vni};

/// The routed networks and route targets no network of the cluster may name;
/// none when the configuration gives none.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reserved {
    #[serde(default)]
    vnis: Vec<ReservedVni>,
    #[serde(default)]
    targets: Vec<ReservedTarget>,
}

impl Reserved {
    /// The routed networks no network of the cluster may be connected to.
    pub fn vnis(&self) -> impl Iterator<Item = Vni> + '_ {
        self.vnis.iter().map(|vni| vni.0)
    }

    /// The route targets no network of the cluster may import or export.
    pub fn targets(&self) -> impl Iterator<Item = RouteTarget> + '_ {
        self.targets.iter().map(|target| target.0)
    }

    /// Whether `other` keeps the cluster's networks out of the same routed
    /// networks and targets, by value, whatever their order or repeats.
    pub fn same_as(&self, other: &Self) -> bool {
        use std::collections::BTreeSet;
        self.vnis().collect::<BTreeSet<_>>() == other.vnis().collect::<BTreeSet<_>>()
            && self.targets().collect::<BTreeSet<_>>() == other.targets().collect::<BTreeSet<_>>()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "u32")]
struct ReservedVni(Vni);

impl TryFrom<u32> for ReservedVni {
    type Error = virtax_fabric_names::NotAVni;

    fn try_from(number: u32) -> Result<Self, Self::Error> {
        Vni::new(number).map(Self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
struct ReservedTarget(RouteTarget);

impl TryFrom<String> for ReservedTarget {
    type Error = virtax_fabric_names::NotARouteTarget;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse().map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<Reserved, toml::de::Error> {
        toml::from_str(text)
    }

    #[test]
    fn reads_numbers_and_targets_and_none_when_not_given() {
        let reserved = read("vnis = [18]\ntargets = [\"65000:18\", \"4200000000:7\"]")
            .expect("the list reads");
        assert_eq!(reserved.vnis().map(Vni::get).collect::<Vec<_>>(), vec![18]);
        assert_eq!(
            reserved
                .targets()
                .map(|t| t.to_string())
                .collect::<Vec<_>>(),
            vec!["65000:18", "4200000000:7"]
        );
        assert_eq!(read("").expect("an empty list reads"), Reserved::default());
    }

    #[test]
    fn two_lists_are_the_same_by_value_whatever_their_order_or_repeats() {
        let one = read("vnis = [18, 19]\ntargets = [\"65000:18\", \"65000:19\"]").expect("reads");
        let other =
            read("vnis = [19, 18, 18]\ntargets = [\"65000:19\", \"65000:018\"]").expect("reads");
        assert!(one.same_as(&other));
        let fewer = read("vnis = [18]\ntargets = [\"65000:18\", \"65000:19\"]").expect("reads");
        assert!(!one.same_as(&fewer));
        let another = read("vnis = [18, 19]\ntargets = [\"65000:18\"]").expect("reads");
        assert!(!one.same_as(&another));
    }

    #[test]
    fn refuses_a_number_no_routed_network_has_and_a_target_that_is_none() {
        assert!(read("vnis = [0]").is_err());
        assert!(read("vnis = [16777216]").is_err());
        assert!(read("targets = [\"65000\"]").is_err());
        assert!(read("targets = [\"4200000000:70000\"]").is_err());
        assert!(read("names = [1]").is_err());
    }
}
