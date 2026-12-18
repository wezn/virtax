//! The devices for names: one for each routed network with a net on this
//! worker, at which the names' sockets of that routed network alone listen,
//! so that a question and its answer stay in the scope they were asked in.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use tracing::{error, info, warn};

use crate::netlink::{Change, Netlink};
use crate::{Error, TapName, Vni, system};

const PREFIX: &str = "vxn-";
/// Every device for names, as nftables matches a device's name.
pub(crate) const ANY: &str = "vxn-*";

/// The name of the device for names of the routed network `vni`: at most
/// "vxn-" and eight digits, within the fifteen characters a device's name has.
pub fn device(vni: Vni) -> String {
    format!("{PREFIX}{vni}")
}

/// What a device of the worker's own for names of `vni` is called besides
/// its name: what tells it from a device of the same name that is not.
fn alias(vni: Vni) -> String {
    format!("virtax names of routed network {vni}")
}

/// The routed network whose device for names `name` would be, when it is a
/// name such a device has.
fn vni_of(name: &str) -> Option<Vni> {
    Vni::new(name.strip_prefix(PREFIX)?.parse().ok()?).ok()
}

/// The devices for names that are the worker's own on this host now, by
/// their routed networks: those of such a name that carry the alias of the
/// worker's own.
pub(crate) fn there(netlink: &mut Netlink) -> Result<BTreeMap<Vni, u32>, Error> {
    Ok(netlink
        .devices()?
        .into_iter()
        .filter_map(|device| {
            let vni = vni_of(&device.name)?;
            (device.alias.as_deref() == Some(alias(vni).as_str())).then_some((vni, device.index))
        })
        .collect())
}

/// The devices for names of the worker's own that are up: [`make`] brings
/// one up only once its program is attached, so up means ready to answer.
fn up(netlink: &mut Netlink) -> Result<BTreeMap<Vni, u32>, Error> {
    Ok(netlink
        .devices()?
        .into_iter()
        .filter_map(|device| {
            let vni = vni_of(&device.name)?;
            (device.up && device.alias.as_deref() == Some(alias(vni).as_str()))
                .then_some((vni, device.index))
        })
        .collect())
}

/// Whether the worker's own device for names of `vni` is on this host now,
/// up with its program: what the names' sockets of that routed network are
/// bound to.
pub fn ready(vni: Vni) -> bool {
    all_ready().contains_key(&vni)
}

/// The routed networks whose device for names of the worker's own is on
/// this host now, up with its program, with the device's index, from one
/// look at the host's devices: a device made anew has another.
pub fn all_ready() -> BTreeMap<Vni, u32> {
    Netlink::open()
        .and_then(|mut netlink| up(&mut netlink))
        .unwrap_or_default()
}

/// What became of one routed network's device for names.
pub(crate) enum Made {
    Ready(u32),
    NotOurs,
}

/// Makes the device for names of `vni`, or takes the one of the worker's
/// own that is there: a tap no machine opens, with no ARP, the gateway's
/// hardware address and `mtu`, brought up only once `attach` has given it
/// its program. One that is there is set so again, every setting and its
/// program, since a make cut short after the alias leaves one half made. A
/// device of that name that is not the worker's own is never taken over.
pub(crate) fn make(
    netlink: &mut Netlink,
    vni: Vni,
    gateway: [u8; 6],
    mtu: u16,
    attach: impl FnOnce(u32) -> Result<(), Error>,
) -> Result<Made, Error> {
    let name = device(vni);
    if let Some(index) = system::index(&name) {
        if there(netlink)?.get(&vni) != Some(&index) {
            error!(device = %name, %vni, "a device of the name of a device for names is not the worker's: the names of that routed network are not answered here");
            return Ok(Made::NotOurs);
        }
        set_up(netlink, &name, index, gateway, mtu, attach)?;
        return Ok(Made::Ready(index));
    }
    let tap: TapName = name.parse()?;
    system::make_tap(&tap)?;
    let index = system::index(&name).ok_or(Error::NoTap(tap))?;
    netlink.set(index, Change::Alias(alias(vni)))?;
    set_up(netlink, &name, index, gateway, mtu, attach)?;
    info!(device = %name, %vni, index, "a device for names of a routed network with a net here");
    Ok(Made::Ready(index))
}

/// Gives the device for names `index` every setting it has, then its
/// program, then brings it up: each again, if it has it already.
fn set_up(
    netlink: &mut Netlink,
    name: &str,
    index: u32,
    gateway: [u8; 6],
    mtu: u16,
    attach: impl FnOnce(u32) -> Result<(), Error>,
) -> Result<(), Error> {
    netlink.set(index, Change::NoArp)?;
    netlink.set(index, Change::Hardware(gateway))?;
    netlink.set(index, Change::Mtu(mtu))?;
    netlink.set(index, Change::NoIpv6)?;
    // A question comes in by this device while the way back to its machine
    // goes by the worker's own: the host's check of the way back is off for
    // it as for the taps, or a host whose check is strict drops it.
    system::unchecked(name);
    attach(index)?;
    netlink.set(index, Change::Up)
}

/// Takes the worker's own device for names of `vni` away, and its pin.
pub(crate) fn remove(
    netlink: &mut Netlink,
    vni: Vni,
    index: u32,
    pins: &Path,
) -> Result<(), Error> {
    if there(netlink)?.get(&vni) == Some(&index) {
        netlink.remove(index)?;
    } else {
        warn!(%vni, index, "the device for names is no longer the worker's: left as it is");
    }
    let pin = pins.join(device(vni));
    if pin.exists() {
        std::fs::remove_file(&pin).map_err(|source| Error::File {
            action: "removing",
            path: pin,
            source,
        })?;
    }
    info!(%vni, "the device for names of a routed network with no net here any more is gone");
    Ok(())
}

/// The routed networks of `wanted` that have no device of the worker's own
/// yet, and the devices of the worker's own `there` that are not wanted.
pub(crate) fn changes(
    wanted: &BTreeSet<Vni>,
    there: &BTreeMap<Vni, u32>,
) -> (Vec<Vni>, Vec<(Vni, u32)>) {
    let missing = wanted
        .iter()
        .filter(|vni| !there.contains_key(vni))
        .copied()
        .collect();
    let stale = there
        .iter()
        .filter(|(vni, _)| !wanted.contains(vni))
        .map(|(vni, index)| (*vni, *index))
        .collect();
    (missing, stale)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_device_for_names_has_a_name_a_device_can_have() {
        let widest = Vni::new(16_777_215).expect("the widest number");
        assert_eq!(device(widest), "vxn-16777215");
        assert!(device(widest).len() <= 15);
        assert!(device(widest).parse::<TapName>().is_ok());
        assert_eq!(vni_of(&device(widest)), Some(widest));
        assert_eq!(vni_of("vxn-0"), None);
        assert_eq!(vni_of("vxn-x"), None);
        assert_eq!(vni_of("virtax-net0"), None);
    }
}
