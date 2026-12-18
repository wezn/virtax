use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::net::Ipv4Addr;
use std::time::Duration;

use tokio::time::Instant;

use ipnet::Ipv4Net;
use virtax_fabric_maps::MOST_WAYS;

use crate::rib::{Hops, Reaching, Wanted};
use crate::session::RESTART_TIME;
use crate::wire::Vni;

pub trait Table {
    /// # Errors
    ///
    /// When the kernel's table cannot be read.
    fn read(&mut self) -> io::Result<BTreeMap<Ipv4Net, Hops>>;
    /// # Errors
    ///
    /// When the kernel refuses the route.
    fn put(&mut self, block: Ipv4Net, hops: &Hops) -> io::Result<()>;
    /// # Errors
    ///
    /// When the kernel refuses to remove the route.
    fn take(&mut self, block: Ipv4Net) -> io::Result<()>;
}

pub trait Learned {
    /// # Errors
    ///
    /// When the map cannot be read.
    fn read(&mut self) -> io::Result<BTreeMap<(Vni, Ipv4Net), BTreeSet<Reaching>>>;
    /// # Errors
    ///
    /// When the map refuses the entry.
    fn put(&mut self, key: (Vni, Ipv4Net), ways: &BTreeSet<Reaching>) -> io::Result<()>;
    /// # Errors
    ///
    /// When the map refuses to remove the entry.
    fn take(&mut self, key: (Vni, Ipv4Net)) -> io::Result<()>;
    /// Whether the map written to is no longer the one pinned, and another is now
    /// written to: what it holds must then be read again and written whole.
    ///
    /// # Errors
    ///
    /// When the pinned map cannot be opened, made, or written by this build.
    fn renewed(&mut self) -> io::Result<bool>;
}

pub trait FarEndpoints {
    /// # Errors
    ///
    /// When the map cannot be read.
    fn read(&mut self) -> io::Result<BTreeSet<Ipv4Addr>>;
    /// # Errors
    ///
    /// When the map refuses the endpoint: a full map's error is of kind `StorageFull`.
    fn put(&mut self, endpoint: Ipv4Addr) -> io::Result<()>;
    /// # Errors
    ///
    /// When the map refuses to remove the endpoint.
    fn take(&mut self, endpoint: Ipv4Addr) -> io::Result<()>;
    /// As [`Learned::renewed`].
    ///
    /// # Errors
    ///
    /// When the pinned map cannot be opened, made, or written by this build.
    fn renewed(&mut self) -> io::Result<bool>;
}

const SAY_AGAIN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    Table,
    Map,
    Far,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Table => "the kernel's table",
            Self::Map => "the learned map",
            Self::Far => "the far endpoints' map",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Pinned {
    Learned,
    Far,
}

impl Pinned {
    const fn place(self) -> Place {
        match self {
            Self::Learned => Place::Map,
            Self::Far => Place::Far,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removing {
    Allowed,
    Held,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    Open,
    Restarting { until: Instant },
}

impl Gate {
    #[must_use]
    pub fn new(found_from_before: bool, now: Instant) -> Self {
        if found_from_before {
            Self::Restarting {
                until: now + Duration::from_secs(u64::from(RESTART_TIME)),
            }
        } else {
            Self::Open
        }
    }

    pub fn removing(&mut self, now: Instant, all_said: bool) -> Removing {
        if let Self::Restarting { until } = *self
            && (all_said || now >= until)
        {
            *self = Self::Open;
        }
        match self {
            Self::Open => Removing::Allowed,
            Self::Restarting { .. } => Removing::Held,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Applied {
    pub put: usize,
    pub taken: usize,
    pub failed: usize,
    pub crowded: usize,
}

pub struct Reconciler<T, L, F> {
    table: T,
    learned: L,
    far: F,
    holds: Wanted,
    far_holds: BTreeSet<Ipv4Addr>,
    said: BTreeSet<(Place, String)>,
    map_said_at: BTreeMap<Pinned, Instant>,
    map_said: u32,
}

fn far_of(endpoints: &BTreeMap<Ipv4Net, Hops>) -> BTreeSet<Ipv4Addr> {
    endpoints
        .keys()
        .filter(|block| block.prefix_len() == 32)
        .map(Ipv4Net::network)
        .collect()
}

impl<T: Table, L: Learned, F: FarEndpoints> Reconciler<T, L, F> {
    /// # Errors
    ///
    /// When what the last run left cannot be read back.
    pub fn new(mut table: T, mut learned: L, mut far: F) -> io::Result<Self> {
        let holds = Wanted {
            endpoints: table.read()?,
            learned: learned.read()?,
        };
        let far_holds = far.read().unwrap_or_default();
        let mut reconciler = Self {
            table,
            learned,
            far,
            holds,
            far_holds,
            said: BTreeSet::new(),
            map_said_at: BTreeMap::new(),
            map_said: 0,
        };
        let mut failed = BTreeSet::new();
        reconciler.follow(&mut Applied::default(), &mut failed);
        Ok(reconciler)
    }

    fn fault(&mut self, place: Place, error: &io::Error) {
        if self.said.insert((place, error.to_string())) {
            if error.kind() == io::ErrorKind::StorageFull {
                tracing::error!(%place, %error, "a map is full: what it cannot hold is not reached, said once for each cause, while it lasts");
            } else {
                tracing::warn!(%place, %error, "a route was refused: said once for each cause, while it lasts");
            }
        }
    }

    /// Makes the far endpoints' map hold exactly the single addresses the host
    /// holds routes to, so that it follows them through the gate of a restart.
    /// The far endpoints map holds only what has a route: an endpoint is taken from
    /// it before its route, and put into it after.
    fn follow(&mut self, applied: &mut Applied, failed: &mut BTreeSet<Place>) {
        let wanted = far_of(&self.holds.endpoints);
        self.take_far(&wanted, applied, failed);
        let missing: Vec<Ipv4Addr> = wanted.difference(&self.far_holds).copied().collect();
        for endpoint in missing {
            match self.far.put(endpoint) {
                Ok(()) => {
                    self.far_holds.insert(endpoint);
                }
                Err(error) => {
                    self.fault(Place::Far, &error);
                    failed.insert(Place::Far);
                    applied.failed += 1;
                }
            }
        }
    }

    fn take_far(
        &mut self,
        staying: &BTreeSet<Ipv4Addr>,
        applied: &mut Applied,
        failed: &mut BTreeSet<Place>,
    ) {
        let gone: Vec<Ipv4Addr> = self.far_holds.difference(staying).copied().collect();
        for endpoint in gone {
            match self.far.take(endpoint) {
                Ok(()) => {
                    self.far_holds.remove(&endpoint);
                }
                Err(error) => {
                    self.fault(Place::Far, &error);
                    failed.insert(Place::Far);
                    applied.failed += 1;
                }
            }
        }
    }

    fn renew_map(&mut self, pinned: Pinned) -> bool {
        let renewed = match pinned {
            Pinned::Far => self.far.renewed(),
            Pinned::Learned => self.learned.renewed(),
        };
        match renewed {
            Ok(false) => {}
            Ok(true) => {
                let read = match pinned {
                    Pinned::Far => self.far.read().map(|far| self.far_holds = far),
                    Pinned::Learned => self
                        .learned
                        .read()
                        .map(|learned| self.holds.learned = learned),
                };
                if let Err(error) = read {
                    match pinned {
                        Pinned::Far => self.far_holds.clear(),
                        Pinned::Learned => self.holds.learned.clear(),
                    }
                    self.fault(pinned.place(), &error);
                }
            }
            Err(error) => {
                let now = Instant::now();
                let again = self
                    .map_said_at
                    .get(&pinned)
                    .is_none_or(|said| now >= *said + SAY_AGAIN);
                if again {
                    self.map_said_at.insert(pinned, now);
                    self.map_said += 1;
                    match pinned {
                        Pinned::Far => {
                            tracing::error!(%error, "the far endpoints' map cannot be written: nothing wrapped by the fabric is taken until it can")
                        }
                        Pinned::Learned => {
                            tracing::error!(%error, "the learned map cannot be written: packets into the fabric go nowhere until it can")
                        }
                    }
                }
                return false;
            }
        }
        self.map_said_at.remove(&pinned);
        true
    }

    fn settled(&mut self, failed: BTreeSet<Place>) {
        self.said.retain(|(place, _)| failed.contains(place));
    }

    /// Opens each map again when its pin is gone or holds another map, and then
    /// reads what it holds, so that everything is written to it again.
    pub fn renew(&mut self) {
        self.renew_map(Pinned::Learned);
        if self.renew_map(Pinned::Far) {
            let mut failed = BTreeSet::new();
            self.follow(&mut Applied::default(), &mut failed);
        }
    }

    /// Reads the kernel's table and the map again, for what was lost behind the
    /// reconciler's back: the kernel deletes a route when every next hop's device
    /// goes down.
    ///
    /// # Errors
    ///
    /// When either cannot be read; what was held is then kept.
    pub fn refresh(&mut self) -> io::Result<()> {
        let endpoints = self.table.read()?;
        let learned = self.learned.read()?;
        let far = self.far.read()?;
        self.holds = Wanted { endpoints, learned };
        self.far_holds = far;
        Ok(())
    }

    #[must_use]
    pub fn found_from_before(&self) -> bool {
        !self.holds.endpoints.is_empty() || !self.holds.learned.is_empty()
    }

    #[must_use]
    pub const fn holds(&self) -> &Wanted {
        &self.holds
    }

    #[must_use]
    pub const fn far_holds(&self) -> &BTreeSet<Ipv4Addr> {
        &self.far_holds
    }

    /// Makes the host hold what is wanted. While removing is held, a route already
    /// held stays as it is, less the ways over links that no longer carry; only
    /// what is missing is added.
    pub fn apply(
        &mut self,
        wanted: &Wanted,
        removing: Removing,
        carrying: &BTreeSet<u32>,
    ) -> Applied {
        let mut applied = Applied::default();
        let mut failed = BTreeSet::new();
        let held = removing == Removing::Held;
        for (block, hops) in &wanted.endpoints {
            let kept: Option<Hops> = self.holds.endpoints.get(block).map(|kept| {
                kept.iter()
                    .filter(|(index, _)| carrying.contains(index))
                    .copied()
                    .collect()
            });
            let hops = match kept {
                Some(kept) if held && !kept.is_empty() => kept,
                _ => hops.clone(),
            };
            if self.holds.endpoints.get(block) == Some(&hops) {
                continue;
            }
            match self.table.put(*block, &hops) {
                Ok(()) => {
                    self.holds.endpoints.insert(*block, hops);
                    applied.put += 1;
                }
                Err(error) => {
                    self.fault(Place::Table, &error);
                    failed.insert(Place::Table);
                    applied.failed += 1;
                }
            }
        }
        if held {
            let narrowed: Vec<(Ipv4Net, Hops)> = self
                .holds
                .endpoints
                .iter()
                .filter(|(block, _)| !wanted.endpoints.contains_key(block))
                .filter_map(|(block, hops)| {
                    let carried: Hops = hops
                        .iter()
                        .filter(|(index, _)| carrying.contains(index))
                        .copied()
                        .collect();
                    (!carried.is_empty() && carried != *hops).then_some((*block, carried))
                })
                .collect();
            for (block, hops) in narrowed {
                match self.table.put(block, &hops) {
                    Ok(()) => {
                        self.holds.endpoints.insert(block, hops);
                        applied.put += 1;
                    }
                    Err(error) => {
                        self.fault(Place::Table, &error);
                        failed.insert(Place::Table);
                        applied.failed += 1;
                    }
                }
            }
        }
        for (key, ways) in &wanted.learned {
            let mut ways = match self.holds.learned.get(key) {
                Some(kept) if held => kept.clone(),
                _ => ways.clone(),
            };
            if ways.len() > MOST_WAYS {
                ways = ways.into_iter().take(MOST_WAYS).collect();
            }
            if self.holds.learned.get(key) == Some(&ways) {
                continue;
            }
            if wanted
                .learned
                .get(key)
                .is_some_and(|all| all.len() > MOST_WAYS)
            {
                tracing::warn!(vni = %key.0, block = %key.1, most = MOST_WAYS, "a learned route is reached by more endpoints than its map holds: the first are kept");
                applied.crowded += 1;
            }
            match self.learned.put(*key, &ways) {
                Ok(()) => {
                    self.holds.learned.insert(*key, ways);
                    applied.put += 1;
                }
                Err(error) => {
                    self.fault(Place::Map, &error);
                    failed.insert(Place::Map);
                    applied.failed += 1;
                }
            }
        }
        if removing == Removing::Held {
            self.follow(&mut applied, &mut failed);
            self.settled(failed);
            return applied;
        }
        let gone: Vec<Ipv4Net> = self
            .holds
            .endpoints
            .keys()
            .filter(|block| !wanted.endpoints.contains_key(block))
            .copied()
            .collect();
        let staying: BTreeMap<Ipv4Net, Hops> = self
            .holds
            .endpoints
            .iter()
            .filter(|(block, _)| wanted.endpoints.contains_key(block))
            .map(|(block, hops)| (*block, hops.clone()))
            .collect();
        self.take_far(&far_of(&staying), &mut applied, &mut failed);
        for block in gone {
            match self.table.take(block) {
                Ok(()) => {
                    self.holds.endpoints.remove(&block);
                    applied.taken += 1;
                }
                Err(error) => {
                    self.fault(Place::Table, &error);
                    failed.insert(Place::Table);
                    applied.failed += 1;
                }
            }
        }
        let gone: Vec<(Vni, Ipv4Net)> = self
            .holds
            .learned
            .keys()
            .filter(|key| !wanted.learned.contains_key(key))
            .copied()
            .collect();
        for key in gone {
            match self.learned.take(key) {
                Ok(()) => {
                    self.holds.learned.remove(&key);
                    applied.taken += 1;
                }
                Err(error) => {
                    self.fault(Place::Map, &error);
                    failed.insert(Place::Map);
                    applied.failed += 1;
                }
            }
        }
        self.follow(&mut applied, &mut failed);
        self.settled(failed);
        applied
    }
}

#[cfg(test)]
#[path = "reconcile_tests.rs"]
mod tests;
