use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, Ipv6Addr};

use ipnet::Ipv4Net;

use crate::config::{EndpointAddress, Link};
use crate::wire::{
    Change, Distinguisher, EvpnKey, Family, Heard, Reach, RouteTarget, RouterAddress, Vni, Way,
};

pub type Hops = BTreeSet<(u32, Ipv6Addr)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Reaching {
    pub endpoint: Ipv4Addr,
    pub router: RouterAddress,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Wanted {
    pub endpoints: BTreeMap<Ipv4Net, Hops>,
    pub learned: BTreeMap<(Vni, Ipv4Net), BTreeSet<Reaching>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Network {
    pub vni: Vni,
    pub import: BTreeSet<RouteTarget>,
    pub range: Ipv4Net,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Alive {
    pub session: bool,
    pub carrier: bool,
    pub checked: bool,
}

impl Alive {
    const fn carries(self) -> bool {
        self.session && self.carrier && self.checked
    }
}

#[derive(Clone, Debug)]
struct LinkRoutes {
    index: u32,
    alive: Alive,
    endpoints: BTreeMap<Ipv4Net, Way>,
    evpn: BTreeMap<EvpnKey, Reach>,
    said_all: BTreeSet<Family>,
    passed_over: BTreeSet<Ipv4Net>,
    warned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkSession {
    Down,
    Up,
}

impl LinkRoutes {
    fn new(index: u32, carrier: bool) -> Self {
        Self {
            index,
            alive: Alive {
                session: false,
                carrier,
                checked: true,
            },
            endpoints: BTreeMap::new(),
            evpn: BTreeMap::new(),
            said_all: BTreeSet::new(),
            passed_over: BTreeSet::new(),
            warned: false,
        }
    }

    /// Only its End-of-RIB for both families says a switch has told all: one that
    /// did not agree to restart support is waited for as one that did, up to the
    /// time the speaker asked the switches for, so that nothing kept is taken away
    /// before it is told again.
    fn has_said_all(&self) -> bool {
        self.said_all.contains(&Family::Ipv4) && self.said_all.contains(&Family::Evpn)
    }
}

#[derive(Clone, Debug)]
pub struct Rib {
    own: EndpointAddress,
    links: BTreeMap<Link, LinkRoutes>,
}

impl Rib {
    /// The links as configured, each with its index and whether it has carrier now.
    /// A link's check counts as passed until BFD says otherwise, so that a switch
    /// without BFD is spoken to on its session alone.
    #[must_use]
    pub fn new(own: EndpointAddress, links: impl IntoIterator<Item = (Link, u32, bool)>) -> Self {
        Self {
            own,
            links: links
                .into_iter()
                .map(|(link, index, carrier)| (link, LinkRoutes::new(index, carrier)))
                .collect(),
        }
    }

    fn link(&mut self, link: &Link, index: u32) -> &mut LinkRoutes {
        let routes = self
            .links
            .entry(link.clone())
            .or_insert_with(|| LinkRoutes::new(index, false));
        routes.index = index;
        routes
    }

    pub fn session(&mut self, link: &Link, index: u32, session: LinkSession) {
        let heard = self.link(link, index);
        match session {
            LinkSession::Up => {
                heard.alive.session = true;
            }
            LinkSession::Down => {
                heard.alive.session = false;
                heard.endpoints.clear();
                heard.evpn.clear();
                heard.said_all.clear();
                heard.passed_over.clear();
                heard.warned = false;
            }
        }
    }

    pub fn carrier(&mut self, link: &Link, index: u32, up: bool) {
        self.link(link, index).alive.carrier = up;
    }

    pub fn checked(&mut self, link: &Link, index: u32, up: bool) {
        self.link(link, index).alive.checked = up;
    }

    pub fn heard(&mut self, link: &Link, index: u32, heard: Heard) {
        let ours = self.own;
        let own = Ipv4Net::from(self.own.get());
        let routes = self.link(link, index);
        let changes = match heard {
            Heard::EndOfRib(family) => {
                routes.said_all.insert(family);
                if family == Family::Ipv4 && !routes.passed_over.is_empty() && !routes.warned {
                    routes.warned = true;
                    tracing::warn!(
                        %link,
                        blocks = routes.passed_over.len(),
                        ways = routes.endpoints.len(),
                        "the switch told blocks that are no endpoint's own address, and they were passed over: an endpoint known only by a summary has no way to it"
                    );
                }
                return;
            }
            Heard::Changes(changes) => changes,
        };
        let heard = routes;
        for change in changes {
            match change {
                Change::Endpoint {
                    block,
                    way: Some(way),
                } => {
                    if block.prefix_len() == 32 && block != own {
                        heard.endpoints.insert(block, way);
                    } else if block.prefix_len() != 32 {
                        heard.passed_over.insert(block);
                    }
                }
                Change::Endpoint { block, way: None } => {
                    heard.endpoints.remove(&block);
                    heard.passed_over.remove(&block);
                }
                Change::Evpn {
                    key,
                    reach: Some(reach),
                } => {
                    if !named_ours(&key, ours) {
                        heard.evpn.insert(key, reach);
                    }
                }
                Change::Evpn { key, reach: None } => {
                    heard.evpn.remove(&key);
                }
            }
        }
    }

    /// Every configured link's switch has said all it holds, in both families.
    #[must_use]
    pub fn all_said(&self) -> bool {
        !self.links.is_empty() && self.links.values().all(LinkRoutes::has_said_all)
    }

    /// How many blocks the link's switch told that are no endpoint's own address.
    #[must_use]
    pub fn passed_over(&self, link: &Link) -> usize {
        self.links
            .get(link)
            .map_or(0, |routes| routes.passed_over.len())
    }

    /// The indexes of the links that carry now: session, carrier and check.
    #[must_use]
    pub fn carrying(&self) -> BTreeSet<u32> {
        self.links
            .values()
            .filter(|routes| routes.alive.carries())
            .map(|routes| routes.index)
            .collect()
    }

    #[must_use]
    pub fn sessions_up(&self) -> usize {
        self.links
            .values()
            .filter(|heard| heard.alive.session)
            .count()
    }

    #[must_use]
    pub fn wanted(&self, networks: &[Network]) -> Wanted {
        let own = self.own.get();
        let carrying: Vec<&LinkRoutes> = self
            .links
            .values()
            .filter(|heard| heard.alive.carries())
            .collect();
        let mut ways: BTreeMap<Ipv4Net, Vec<(usize, u32, Ipv6Addr)>> = BTreeMap::new();
        for heard in &carrying {
            for (block, way) in &heard.endpoints {
                ways.entry(*block)
                    .or_default()
                    .push((way.path_length, heard.index, way.next_hop));
            }
        }
        let endpoints = ways
            .into_iter()
            .filter_map(|(block, ways)| {
                let shortest = ways.iter().map(|way| way.0).min()?;
                let hops = ways
                    .into_iter()
                    .filter(|way| way.0 == shortest)
                    .map(|way| (way.1, way.2))
                    .collect();
                Some((block, hops))
            })
            .collect();
        let mut learned: BTreeMap<(Vni, Ipv4Net), BTreeSet<Reaching>> = BTreeMap::new();
        for reach in carrying.iter().flat_map(|heard| heard.evpn.values()) {
            if reach.endpoint == own {
                continue;
            }
            for network in networks {
                let imported = reach
                    .targets
                    .iter()
                    .any(|target| network.import.contains(target));
                let ours = network.range.contains(&reach.block);
                if imported && !ours && reach.vni == network.vni {
                    learned
                        .entry((network.vni, reach.block))
                        .or_default()
                        .insert(Reaching {
                            endpoint: reach.endpoint,
                            router: reach.router,
                        });
                }
            }
        }
        Wanted { endpoints, learned }
    }
}

#[cfg(test)]
#[path = "rib_tests.rs"]
mod tests;

/// What is our own is told by our endpoint, never by our number: an EVPN route
/// under a distinguisher of our endpoint's address is ours coming back (as is one
/// whose next hop is our endpoint, and a route to our endpoint's address), and is
/// not learned.
fn named_ours(key: &EvpnKey, own: EndpointAddress) -> bool {
    let distinguisher = match key {
        EvpnKey::Prefix { distinguisher, .. } | EvpnKey::Host { distinguisher, .. } => {
            distinguisher
        }
    };
    matches!(distinguisher, Distinguisher::Ipv4 { address, .. } if *address == own.get())
}
