//! A single node's host: the ingress node in a network namespace of its own
//! behind a veth, the host's public address its range. Two programs of the
//! host's hand across what arrives for a port the ingress node has, and send
//! out what it answers; the set of those ports is a pinned map the ingress
//! node keeps from inside its namespace.

use std::collections::BTreeSet;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use aya::maps::{Array, HashMap, MapData, MapError};
use aya::programs::tc::TcAttachType;
use aya::{Ebpf, EbpfError, EbpfLoader};
use tracing::{info, warn};
use virtax_network_maps::{
    Hardware, MOST_SPANS, PortSpan, SingleNodeConfig, names, protocol, single_node_port,
};

use crate::network::{Hook, Order, Program, attach, classifier};
use crate::{Error, Transport, system};

pub fn single_node_programs() -> &'static [u8] {
    aya::include_bytes_aligned!(concat!(env!("OUT_DIR"), "/virtax-single-node-ebpf"))
}

/// Where the host's side is: its pin directory, the public address, the
/// card it arrives on, the host's end of the veth and the hardware address
/// of the ingress node's end.
#[derive(Debug, Clone)]
pub struct SingleNodeSide {
    pub pins: PathBuf,
    pub address: Ipv4Addr,
    pub card: String,
    pub veth: String,
    pub peer: Hardware,
    /// The range's spans of ports.
    pub given: Vec<RangeInclusive<u16>>,
    /// What `single-node up` added to the host's reserved ports.
    pub added: Vec<RangeInclusive<u16>>,
}

type RangeInclusive<T> = std::ops::RangeInclusive<T>;

/// What the ingress node serves itself on the address: DNS, and HTTP and
/// HTTPS for hosts. Handed across whatever the range's spans, and so kept
/// free of the host's own listeners by `single-node up`.
pub const SERVED_HERE: [(Transport, u16); 4] = [
    (Transport::Tcp, 53),
    (Transport::Udp, 53),
    (Transport::Tcp, 80),
    (Transport::Tcp, 443),
];

fn spans_into(
    spans: &[RangeInclusive<u16>],
    what: &'static str,
) -> Result<(u32, [PortSpan; MOST_SPANS]), Error> {
    let mut written = [PortSpan::default(); MOST_SPANS];
    if spans.len() > MOST_SPANS {
        return Err(Error::TooManySpans {
            what,
            spans: spans.len(),
            most: MOST_SPANS,
        });
    }
    for (slot, span) in written.iter_mut().zip(spans) {
        *slot = PortSpan {
            low: *span.start(),
            high: *span.end(),
        };
    }
    Ok((u32::try_from(spans.len()).unwrap_or(0), written))
}

fn spans_from(spans: &[PortSpan], count: u32) -> Vec<RangeInclusive<u16>> {
    spans
        .iter()
        .take(usize::try_from(count).unwrap_or(0))
        .map(|span| span.low..=span.high)
        .collect()
}

fn config_pinned(pins: &Path) -> Result<Array<MapData, SingleNodeConfig>, Error> {
    let failed = |source| Error::Map {
        name: names::SINGLE_NODE_CONFIG,
        source,
    };
    let map = MapData::from_pin(pins.join(names::SINGLE_NODE_CONFIG)).map_err(failed)?;
    Array::try_from(aya::maps::Map::Array(map)).map_err(failed)
}

/// What `single-node up` added to the host's reserved ports, as its pins say;
/// nothing when there are none, or they are of another build's layout.
pub fn reserved_by_up(pins: &Path) -> Vec<RangeInclusive<u16>> {
    config_pinned(pins)
        .and_then(|config| {
            config.get(&0, 0).map_err(|source| Error::Map {
                name: names::SINGLE_NODE_CONFIG,
                source,
            })
        })
        .map(|config| spans_from(&config.added, config.added_spans))
        .unwrap_or_default()
}

const TO_THE_INGRESS: &str = "to_the_ingress";
const FROM_THE_INGRESS: &str = "from_the_ingress";

/// Loads the host's two programs over the maps pinned under the side's
/// directory, tells them the side, and attaches them, first, on the card's
/// ingress and on the veth's: a program already pinned on that device is
/// replaced in its link, so the set of ports and the hand-over stay through
/// a run again. A map of another layout, from another build, is made anew.
pub fn hand_across(side: &SingleNodeSide) -> Result<(), Error> {
    std::fs::create_dir_all(&side.pins).map_err(|source| Error::File {
        action: "making",
        path: side.pins.clone(),
        source,
    })?;
    if !system::is_bpf(&side.pins)? {
        return Err(Error::NotBpf(side.pins.clone()));
    }
    let card = system::index(&side.card).ok_or_else(|| Error::NoDevice(side.card.clone()))?;
    let veth = system::index(&side.veth).ok_or_else(|| Error::NoDevice(side.veth.clone()))?;
    let (given_count, given) = spans_into(&side.given, "the range's spans of ports")?;
    let (added_count, added) = spans_into(&side.added, "the spans added to the reserved ports")?;
    let mut ebpf = load(&side.pins)?;
    for program in [Program::ToTheIngress, Program::FromTheIngress] {
        classifier(&mut ebpf, program)?
            .load()
            .map_err(|source| Error::Program {
                name: program.name(),
                source,
            })?;
    }
    let config = SingleNodeConfig {
        address: side.address.octets(),
        veth,
        card,
        peer: side.peer,
        _pad: [0; 2],
        spans: given_count,
        added_spans: added_count,
        given,
        added,
    };
    let map = ebpf
        .map_mut(names::SINGLE_NODE_CONFIG)
        .ok_or(Error::NoMap(names::SINGLE_NODE_CONFIG))?;
    Array::<_, SingleNodeConfig>::try_from(map)
        .and_then(|mut array| array.set(0, &config, 0))
        .map_err(|source| Error::Map {
            name: names::SINGLE_NODE_CONFIG,
            source,
        })?;
    attach(
        &mut ebpf,
        Program::ToTheIngress,
        Hook::new(card, TcAttachType::Ingress, Order::First),
        &side.pins.join(TO_THE_INGRESS),
    )?;
    attach(
        &mut ebpf,
        Program::FromTheIngress,
        Hook::new(veth, TcAttachType::Ingress, Order::First),
        &side.pins.join(FROM_THE_INGRESS),
    )?;
    info!(
        address = %side.address,
        card = side.card,
        veth = side.veth,
        "the host hands the ingress node's ports across"
    );
    Ok(())
}

fn load(pins: &Path) -> Result<Ebpf, Error> {
    let mut replaced = Vec::new();
    loop {
        match EbpfLoader::new()
            .default_map_pin_directory(pins)
            .load(single_node_programs())
        {
            Ok(ebpf) => return Ok(ebpf),
            Err(EbpfError::MapError(MapError::IncompatiblePinnedMap { name, .. }))
                if !replaced.contains(&name) =>
            {
                warn!(
                    map = name,
                    "a pinned map of the host's of another layout: made anew"
                );
                let path = pins.join(&name);
                std::fs::remove_file(&path).map_err(|source| Error::File {
                    action: "unpinning",
                    path,
                    source,
                })?;
                replaced.push(name);
            }
            Err(source) => return Err(Error::Load(source)),
        }
    }
}

/// Takes the host's side away: its two programs off the card and the veth,
/// and its pins, the set of ports with them.
pub fn take_back(pins: &Path) -> Result<(), Error> {
    for name in [TO_THE_INGRESS, FROM_THE_INGRESS] {
        system::detach(&pins.join(name))?;
    }
    match std::fs::remove_dir_all(pins) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(Error::File {
                action: "removing",
                path: pins.to_owned(),
                source,
            });
        }
    }
    info!(pins = %pins.display(), "the host's side is taken away");
    Ok(())
}

/// The ports the host hands across, as the ingress node keeps them: only
/// those in the range's spans that `single-node up` pinned, and the node's
/// own 53, 80 and 443. A port given out anywhere else stays the host's, and
/// is said once: the host's sshd, or the answers to its own connections,
/// must never go to the ingress node because the cluster gave a port out.
pub struct SingleNodePorts {
    ports: HashMap<MapData, u32, u8>,
    config: Array<MapData, SingleNodeConfig>,
    said: BTreeSet<u32>,
}

fn key_of(transport: Transport, port: u16) -> u32 {
    single_node_port(
        match transport {
            Transport::Tcp => protocol::TCP,
            Transport::Udp => protocol::UDP,
        },
        port,
    )
}

impl SingleNodePorts {
    /// The set pinned under `pins` by the host's side.
    pub fn open(pins: &Path) -> Result<Self, Error> {
        let failed = |source| Error::Map {
            name: names::SINGLE_NODE_PORTS,
            source,
        };
        let map = MapData::from_pin(pins.join(names::SINGLE_NODE_PORTS)).map_err(failed)?;
        let ports = HashMap::try_from(aya::maps::Map::HashMap(map)).map_err(failed)?;
        Ok(Self {
            ports,
            config: config_pinned(pins)?,
            said: BTreeSet::new(),
        })
    }

    /// The keys of `wanted` the host may hand across, the range's spans read
    /// anew, as `single-node up` may have run again.
    fn handed(&mut self, wanted: &[(Transport, u16)]) -> Result<BTreeSet<u32>, Error> {
        let config = self.config.get(&0, 0).map_err(|source| Error::Map {
            name: names::SINGLE_NODE_CONFIG,
            source,
        })?;
        let given = spans_from(&config.given, config.spans);
        let mut handed = BTreeSet::new();
        for (transport, port) in wanted.iter().copied() {
            let key = key_of(transport, port);
            let served = SERVED_HERE
                .iter()
                .any(|(t, p)| *t == transport && *p == port);
            if served || given.iter().any(|span| span.contains(&port)) {
                handed.insert(key);
            } else if self.said.insert(key) {
                warn!(
                    port,
                    transport = ?transport,
                    "a port given out outside the single node's range stays the host's: the host never hands it across"
                );
            }
        }
        Ok(handed)
    }

    /// Takes out of the set what is no longer wanted: before the ingress
    /// node stops carrying it, so that no caller meets its reset.
    pub fn take_out(&mut self, wanted: &[(Transport, u16)]) -> Result<usize, Error> {
        let failed = |source| Error::Map {
            name: names::SINGLE_NODE_PORTS,
            source,
        };
        let wanted = self.handed(wanted)?;
        let held: BTreeSet<u32> = self
            .ports
            .keys()
            .collect::<Result<_, _>>()
            .map_err(failed)?;
        let mut removed = 0;
        for key in held.difference(&wanted) {
            match self.ports.remove(key) {
                Ok(()) | Err(MapError::KeyNotFound) => removed += 1,
                Err(source) => return Err(failed(source)),
            }
        }
        Ok(removed)
    }

    /// Puts into the set what is wanted and missing: once the ingress node
    /// carries it, so that no caller meets its reset.
    pub fn put_in(&mut self, wanted: &[(Transport, u16)]) -> Result<usize, Error> {
        let failed = |source| Error::Map {
            name: names::SINGLE_NODE_PORTS,
            source,
        };
        let wanted = self.handed(wanted)?;
        let held: BTreeSet<u32> = self
            .ports
            .keys()
            .collect::<Result<_, _>>()
            .map_err(failed)?;
        let mut added = 0;
        for key in wanted.difference(&held) {
            self.ports.insert(key, &1, 0).map_err(failed)?;
            added += 1;
        }
        Ok(added)
    }

    /// Makes the set exactly what of `wanted` the host may hand across. Says
    /// how many were added and how many taken out.
    pub fn keep(&mut self, wanted: &[(Transport, u16)]) -> Result<(usize, usize), Error> {
        let removed = self.take_out(wanted)?;
        let added = self.put_in(wanted)?;
        Ok((added, removed))
    }
}

/// A span of ports as a flag gives it: `30000-32767`, or one port.
pub fn port_span(text: &str) -> Option<std::ops::RangeInclusive<u16>> {
    let (low, high) = text.split_once('-').unwrap_or((text, text));
    let low: u16 = low.trim().parse().ok()?;
    let high: u16 = high.trim().parse().ok()?;
    (low != 0 && low <= high).then_some(low..=high)
}

/// Below this many source ports a masquerade's span limits how many flows
/// the machines behind it can open at once to any one destination.
pub const NARROW_SOURCE_SPAN: u32 = 4096;

/// The span a masquerade on an address whose ports `given` are a range's
/// takes its source ports from: the widest outside them, said when narrow.
pub fn masquerade_span(
    given: &[std::ops::RangeInclusive<u16>],
) -> Option<std::ops::RangeInclusive<u16>> {
    let span = widest_outside(given)?;
    let width = u32::from(*span.end()) - u32::from(*span.start()) + 1;
    if width < NARROW_SOURCE_SPAN {
        tracing::warn!(
            low = span.start(),
            high = span.end(),
            width,
            "the range leaves the masquerade few source ports: the machines can open no more than this many flows at once to any one destination"
        );
    }
    Some(span)
}

/// The widest span of ports from 1024 up that meets none of `given`: where a
/// masquerade on the public address takes its source ports, so that what it
/// opens is never answered on a port the range gives out. None when the
/// range leaves no port above 1023.
pub fn widest_outside(
    given: &[std::ops::RangeInclusive<u16>],
) -> Option<std::ops::RangeInclusive<u16>> {
    let mut taken: Vec<(u32, u32)> = given
        .iter()
        .map(|span| (u32::from(*span.start()), u32::from(*span.end())))
        .collect();
    taken.sort_unstable();
    let mut best: Option<(u32, u32)> = None;
    let mut from = 1024_u32;
    let mut consider = |start: u32, end: u32| {
        if start <= end && best.is_none_or(|(low, high)| end - start > high - low) {
            best = Some((start, end));
        }
    };
    for (start, end) in taken {
        if end < from {
            continue;
        }
        if start > from {
            consider(from, start - 1);
        }
        from = from.max(end + 1);
    }
    consider(from, 65_535);
    best.map(|(start, end)| {
        u16::try_from(start).unwrap_or(u16::MAX)..=u16::try_from(end).unwrap_or(u16::MAX)
    })
}

#[cfg(test)]
mod tests {
    use super::widest_outside;

    #[test]
    #[expect(
        clippy::single_range_in_vec_init,
        reason = "each list holds the range's spans, one span or more"
    )]
    fn the_widest_span_outside_the_ranges_ports_is_taken() {
        assert_eq!(widest_outside(&[]), Some(1024..=65_535));
        assert_eq!(widest_outside(&[30_000..=32_767]), Some(32_768..=65_535));
        assert_eq!(widest_outside(&[40_000..=65_535]), Some(1024..=39_999));
        assert_eq!(
            widest_outside(&[10_000..=20_000, 50_000..=60_000]),
            Some(20_001..=49_999)
        );
        assert_eq!(widest_outside(&[80..=80, 443..=443]), Some(1024..=65_535));
        assert_eq!(widest_outside(&[1..=65_535]), None);
    }
}
