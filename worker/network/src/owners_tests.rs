use std::collections::HashMap;
use std::net::Ipv4Addr;

use super::no_longer_theirs;
use crate::{Egress, NetRoute, NetworkId, Place, Position};

fn net(address: [u8; 4], owner: &str) -> NetRoute {
    NetRoute {
        scope: crate::Scope::Cluster,
        owner: owner.to_owned(),
        name: String::new(),
        address: Ipv4Addr::from(address),
        network: NetworkId::new("n"),
        place: Place::On {
            worker: Ipv4Addr::new(10, 0, 0, 1),
        },
        egress: Egress::Everything,
        at: Position(1),
    }
}

/// An address that left the routes, or whose net now belongs to another
/// machine, has its connections forgotten; one still its machine's keeps
/// them, and an owner nobody named is never taken for a change.
#[test]
fn an_address_that_left_its_machine_has_its_connections_forgotten() {
    let before: HashMap<Ipv4Addr, String> = [
        ([10, 64, 0, 2], "mch_kept"),
        ([10, 64, 0, 3], "mch_gone"),
        ([10, 64, 0, 4], "mch_old"),
        ([10, 64, 0, 5], "mch_unnamed_now"),
    ]
    .into_iter()
    .map(|(address, owner)| (Ipv4Addr::from(address), owner.to_owned()))
    .collect();
    let routes = [
        net([10, 64, 0, 2], "mch_kept"),
        net([10, 64, 0, 4], "mch_new"),
        net([10, 64, 0, 5], ""),
        net([10, 64, 0, 6], "mch_fresh"),
    ];
    assert_eq!(
        no_longer_theirs(&before, &routes),
        vec![Ipv4Addr::new(10, 64, 0, 3), Ipv4Addr::new(10, 64, 0, 4)]
    );
}
