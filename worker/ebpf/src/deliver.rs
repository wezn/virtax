use virtax_network_maps::{Address, Config, Net, hardware, place, scope, wrapped};

use crate::decision::{Decision, Reason};
use crate::maps;
use crate::packet::Frame;

enum Place {
    Here { ifindex: u32 },
    There { worker: Address },
}

impl Place {
    fn of(net: &Net) -> Option<Self> {
        match net.kind {
            place::HERE => Some(Self::Here { ifindex: net.place }),
            place::THERE => Some(Self::There {
                worker: net.place.to_ne_bytes(),
            }),
            _ => None,
        }
    }
}

/// Delivers to the net of `destination` in the scope `vni`: straight when
/// it is here, wrapped to its worker otherwise, a net of a connected network
/// under a kind of its own with its scope in the inner destination.
// More arguments than a BPF call passes in registers: inlined it takes none.
#[inline(always)]
pub fn to_net(
    frame: Frame,
    config: &Config,
    net: &Net,
    vni: u32,
    destination: Address,
    wrapped: u32,
) -> Decision {
    match Place::of(net) {
        Some(Place::Here { ifindex }) => deliver(frame, config, ifindex, vni, destination),
        Some(Place::There { worker }) if vni == scope::CLUSTER => Decision::Wrap {
            remote: worker,
            wrapped,
        },
        Some(Place::There { worker }) => {
            let Some(ethernet) = frame.ethernet() else {
                return Decision::Drop(Reason::Short);
            };
            ethernet.destination = scope::hardware(vni);
            Decision::Wrap {
                remote: worker,
                wrapped: wrapped::in_scope(wrapped, vni),
            }
        }
        None => Decision::Drop(Reason::NoRoute),
    }
}

pub fn to_the_host(frame: Frame, config: &Config) -> Decision {
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short);
    };
    ethernet.destination = hardware(config.gateway);
    Decision::Host
}

/// The worker a net is on, when it is not here.
pub fn there(net: &Net) -> Option<Address> {
    match Place::of(net) {
        Some(Place::There { worker }) => Some(worker),
        Some(Place::Here { .. }) | None => None,
    }
}

pub fn here(net: &Net) -> Option<u32> {
    match Place::of(net) {
        Some(Place::Here { ifindex }) => Some(ifindex),
        Some(Place::There { .. }) | None => None,
    }
}

// More arguments than a BPF call passes in registers: inlined it takes none.
#[inline(always)]
fn deliver(
    frame: Frame,
    config: &Config,
    ifindex: u32,
    vni: u32,
    destination: Address,
) -> Decision {
    let Some(ethernet) = frame.ethernet() else {
        return Decision::Drop(Reason::Short);
    };
    ethernet.destination = hardware(destination);
    ethernet.source = hardware(config.gateway);
    maps::seen_in(vni, destination);
    Decision::Redirect { ifindex }
}
