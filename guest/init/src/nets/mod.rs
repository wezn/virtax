mod interfaces;
mod netlink;

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::net::Ipv4Addr;
use std::path::Path;

use virtax_init_proto::init::NetSettings;

use interfaces::Net;
pub use interfaces::loopback;
use netlink::Netlink;

pub type Mac = [u8; 6];

pub fn mac(address: Ipv4Addr) -> Mac {
    let [a, b, c, d] = address.octets();
    [0x02, 0x00, a, b, c, d]
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted {
    pub net: String,
    pub address: Ipv4Addr,
    pub gateway: Ipv4Addr,
    pub largest: u32,
    pub servers: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum Unset {
    #[error("the net {net} has the address {address}, which is not an IPv4 address")]
    Address { net: String, address: String },
    #[error("the net {net} has the gateway {gateway}, which is not an IPv4 address")]
    Gateway { net: String, gateway: String },
    #[error("the machine has no interface for the net {0}")]
    NoInterface(String),
    #[error("cannot set the net {net}: {error}")]
    Io { net: String, error: io::Error },
    #[error(transparent)]
    Listing(io::Error),
}

impl TryFrom<&NetSettings> for Wanted {
    type Error = Unset;

    fn try_from(settings: &NetSettings) -> Result<Self, Unset> {
        Ok(Self {
            net: settings.net.clone(),
            address: settings.address.parse().map_err(|_| Unset::Address {
                net: settings.net.clone(),
                address: settings.address.clone(),
            })?,
            gateway: settings.gateway.parse().map_err(|_| Unset::Gateway {
                net: settings.net.clone(),
                gateway: settings.gateway.clone(),
            })?,
            largest: settings.largest,
            servers: settings.name_servers.clone(),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct Known {
    interfaces: BTreeMap<String, u32>,
    set: BTreeMap<String, Wanted>,
    managed_resolver: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Interface {
    index: u32,
    name: String,
    mac: Mac,
}

fn choose(
    known: &BTreeMap<String, u32>,
    wanted: &[Wanted],
    interfaces: &[Interface],
) -> Result<Vec<(Wanted, Interface)>, Unset> {
    let mut claimed: Vec<u32> = Vec::new();
    let mut chosen: Vec<(usize, Interface)> = Vec::new();
    for (at, net) in wanted.iter().enumerate() {
        let remembered = known.get(&net.net).and_then(|index| {
            interfaces
                .iter()
                .find(|interface| interface.index == *index)
        });
        let matching = interfaces.iter().find(|interface| {
            interface.mac == mac(net.address) && !claimed.contains(&interface.index)
        });
        if let Some(interface) = remembered.or(matching) {
            claimed.push(interface.index);
            chosen.push((at, interface.clone()));
        }
    }
    for (at, net) in wanted.iter().enumerate() {
        if chosen.iter().any(|(chosen, _)| *chosen == at) {
            continue;
        }
        let interface = interfaces
            .iter()
            .find(|interface| !claimed.contains(&interface.index))
            .ok_or_else(|| Unset::NoInterface(net.net.clone()))?;
        claimed.push(interface.index);
        chosen.push((at, interface.clone()));
    }
    chosen.sort_by_key(|(at, _)| *at);
    Ok(chosen
        .into_iter()
        .map(|(at, interface)| (wanted[at].clone(), interface))
        .collect())
}

fn interfaces() -> io::Result<Vec<Interface>> {
    let mut found: Vec<Interface> = interfaces::nets()?
        .into_iter()
        .map(|net: Net| {
            let mac = interfaces::hardware(&net)?;
            Ok(Interface {
                index: net.index,
                name: net.name,
                mac,
            })
        })
        .collect::<io::Result<_>>()?;
    found.sort_by_key(|interface| interface.index);
    Ok(found)
}

fn apply(
    netlink: &mut Netlink,
    net: &Wanted,
    interface: &Interface,
    was: Option<&Wanted>,
) -> io::Result<()> {
    let index = interface.index;
    let addresses = netlink.addresses(index)?;
    let changed = interface.mac != mac(net.address)
        || addresses != [(net.address, 32)]
        || was.is_some_and(|was| was != net);
    if changed {
        netlink.link(index, false)?;
        netlink.hardware(index, mac(net.address))?;
        if net.largest > 0 {
            netlink.largest(index, net.largest)?;
        }
        for (address, prefix) in addresses {
            netlink.forget(index, address, prefix)?;
        }
        netlink.alone(index, net.address)?;
    }
    netlink.link(index, true)?;
    netlink.on_link(index, net.gateway)?;
    netlink.through(index, net.gateway)?;
    Ok(())
}

impl Known {
    fn forget_gone(&mut self, settings: &[NetSettings]) -> Result<(), Unset> {
        let gone: Vec<String> = self
            .set
            .keys()
            .filter(|net| !settings.iter().any(|wanted| &wanted.net == *net))
            .cloned()
            .collect();
        if gone.is_empty() {
            return Ok(());
        }
        let mut netlink = Netlink::open().map_err(Unset::Listing)?;
        for net in gone {
            self.set.remove(&net);
            let Some(index) = self.interfaces.remove(&net) else {
                continue;
            };
            let forgotten = (|| {
                for (address, prefix) in netlink.addresses(index)? {
                    netlink.forget(index, address, prefix)?;
                }
                netlink.link(index, false)
            })();
            match forgotten {
                Ok(()) => tracing::info!(%net, "the net is gone and forgotten"),
                Err(error) if error.raw_os_error() == Some(libc::ENODEV) => {
                    tracing::info!(%net, "the net is gone with its interface");
                }
                Err(error) => return Err(Unset::Io { net, error }),
            }
        }
        Ok(())
    }

    pub fn set(&mut self, settings: &[NetSettings]) -> Result<(), Unset> {
        self.forget_gone(settings)?;
        if settings.is_empty() {
            return Ok(());
        }
        let wanted = settings
            .iter()
            .map(Wanted::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let found = interfaces().map_err(Unset::Listing)?;
        let chosen = choose(&self.interfaces, &wanted, &found)?;
        let mut netlink = Netlink::open().map_err(Unset::Listing)?;
        for (net, interface) in chosen {
            apply(&mut netlink, &net, &interface, self.set.get(&net.net)).map_err(|error| {
                Unset::Io {
                    net: net.net.clone(),
                    error,
                }
            })?;
            tracing::info!(net = %net.net, interface = %interface.name, address = %net.address, gateway = %net.gateway, "the net is set");
            self.interfaces.insert(net.net.clone(), interface.index);
            self.set.insert(net.net.clone(), net);
        }
        Ok(())
    }

    pub fn name_servers(&mut self, root: &Path) -> io::Result<()> {
        let mut servers: Vec<&str> = Vec::new();
        for server in self.set.values().flat_map(|net| net.servers.iter()) {
            if !servers.contains(&server.as_str()) {
                servers.push(server);
            }
        }
        let etc = root.join("etc");
        let path = etc.join("resolv.conf");
        if servers.is_empty() {
            // A live clone can move to a network with no DNS. Clear only
            // the file this agent installed, preserving any guest edits.
            let Some(previous) = self.managed_resolver.as_ref() else {
                return Ok(());
            };
            if !path
                .symlink_metadata()
                .is_ok_and(|m| m.is_file() && m.len() == previous.len() as u64)
                || std::fs::read(&path)? != *previous
            {
                self.managed_resolver = None;
                return Ok(());
            }
        }
        let mut text = Vec::new();
        for server in servers {
            writeln!(text, "nameserver {server}")?;
        }
        std::fs::create_dir_all(&etc)?;
        let staged = etc.join(".resolv.conf.virtax");
        std::fs::write(&staged, &text)?;
        std::fs::rename(staged, path)?;
        self.managed_resolver = (!text.is_empty()).then_some(text);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wanted(net: &str, address: &str) -> Wanted {
        Wanted {
            net: net.into(),
            address: address.parse().unwrap(),
            gateway: "10.64.0.1".parse().unwrap(),
            largest: 1500,
            servers: vec!["1.1.1.1".into()],
        }
    }

    fn interface(index: u32, name: &str, mac: Mac) -> Interface {
        Interface {
            index,
            name: name.into(),
            mac,
        }
    }

    fn passes_inside_a_namespace_of_its_own(test: &str) -> bool {
        let mut child = std::process::Command::new("unshare")
            .args(["--map-root-user", "--net"])
            .arg(std::env::current_exe().expect("the test's own program"))
            .args(["--exact", test, "--ignored"])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("unshare runs");
        let mut said = String::new();
        std::io::Read::read_to_string(
            child.stdout.as_mut().expect("the child's output"),
            &mut said,
        )
        .expect("the child's output is read");
        let _ = child.wait();
        said.contains("test result: ok. 1 passed")
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by the_loopback_comes_up_in_a_namespace_of_its_own"]
    fn inside_the_loopback_is_up() {
        loopback().expect("the loopback comes up");
        for at in ["127.0.0.1:0", "[::1]:0"] {
            let listener = std::net::TcpListener::bind(at).expect("the loopback has its address");
            std::net::TcpStream::connect(listener.local_addr().expect("an address"))
                .expect("the loopback answers");
        }
    }

    #[test]
    fn the_loopback_comes_up_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own("nets::tests::inside_the_loopback_is_up"),
            "the test failed inside a namespace of its own"
        );
    }

    #[test]
    fn the_hardware_address_follows_from_the_address() {
        assert_eq!(mac("10.1.2.3".parse().unwrap()), [2, 0, 10, 1, 2, 3]);
    }

    #[test]
    fn a_net_is_found_by_its_hardware_address_then_by_order() {
        let interfaces = [
            interface(2, "eth0", [2, 0, 1, 1, 1, 1]),
            interface(3, "eth1", mac("10.64.0.9".parse().unwrap())),
        ];
        let chosen = choose(
            &BTreeMap::new(),
            &[wanted("a", "10.64.0.2"), wanted("b", "10.64.0.9")],
            &interfaces,
        )
        .unwrap();
        assert_eq!(chosen[0].1.name, "eth0");
        assert_eq!(chosen[1].1.name, "eth1");
    }

    #[test]
    fn a_net_given_another_address_keeps_its_interface() {
        let interfaces = [
            interface(2, "eth0", mac("10.64.0.3".parse().unwrap())),
            interface(3, "eth1", [2, 0, 9, 9, 9, 9]),
        ];
        let known = BTreeMap::from([("a".to_owned(), 2)]);
        let chosen = choose(&known, &[wanted("a", "10.64.0.2")], &interfaces).unwrap();
        assert_eq!(chosen[0].1.name, "eth0");
    }

    #[test]
    fn a_net_without_an_interface_is_refused() {
        let interfaces = [interface(2, "eth0", [2, 0, 1, 1, 1, 1])];
        let refused = choose(
            &BTreeMap::new(),
            &[wanted("a", "10.64.0.2"), wanted("b", "10.64.0.3")],
            &interfaces,
        );
        assert!(matches!(refused, Err(Unset::NoInterface(net)) if net == "b"));
    }

    #[test]
    fn the_name_servers_of_every_net_are_written_once() {
        let root = tempfile::tempdir().unwrap();
        let mut known = Known::default();
        known.set.insert("a".into(), wanted("a", "10.64.0.2"));
        let mut b = wanted("b", "10.64.0.3");
        b.servers = vec!["1.1.1.1".into(), "9.9.9.9".into()];
        known.set.insert("b".into(), b);
        known.name_servers(root.path()).unwrap();
        let written = std::fs::read_to_string(root.path().join("etc/resolv.conf")).unwrap();
        assert_eq!(written, "nameserver 1.1.1.1\nnameserver 9.9.9.9\n");
    }

    #[test]
    fn losing_dns_after_a_clone_clears_only_an_unmodified_resolver() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("etc/resolv.conf");
        let mut known = Known::default();
        let net = wanted("a", "10.64.0.2");
        known.set.insert("a".into(), net.clone());
        known.name_servers(root.path()).unwrap();
        assert!(!std::fs::read(&path).unwrap().is_empty());
        known.set.clear();
        known.name_servers(root.path()).unwrap();
        assert!(std::fs::read(&path).unwrap().is_empty());

        known.set.insert("a".into(), net);
        known.name_servers(root.path()).unwrap();
        std::fs::write(&path, "nameserver 8.8.8.8\n").unwrap();
        known.set.clear();
        known.name_servers(root.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "nameserver 8.8.8.8\n"
        );
    }

    fn settings(address: &str) -> NetSettings {
        NetSettings {
            net: "eth".into(),
            address: address.into(),
            gateway: "10.64.0.1".into(),
            largest: 1400,
            name_servers: vec!["1.1.1.1".into()],
        }
    }

    fn shown(arguments: &[&str]) -> String {
        let output = std::process::Command::new("ip")
            .args(arguments)
            .output()
            .expect("ip runs");
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    #[test]
    #[ignore = "run inside a net namespace of its own by a_net_is_set_and_changed_in_place_in_a_namespace_of_its_own"]
    fn inside_a_net_is_set_and_changed_in_place() {
        let made = std::process::Command::new("ip")
            .args([
                "link", "add", "virtax0", "type", "veth", "peer", "name", "virtax1",
            ])
            .status()
            .expect("ip runs");
        assert!(made.success());
        let line = |mac: &str| {
            shown(&["-o", "link"])
                .lines()
                .find(|line| line.contains(mac))
                .map(str::to_owned)
                .unwrap_or_else(|| panic!("no interface has {mac}"))
        };
        let mut known = Known::default();
        known.set(&[settings("10.64.0.3")]).expect("the net is set");
        let first = line("02:00:0a:40:00:03");
        assert!(
            first.contains("mtu 1400") && first.contains(",UP"),
            "{first}"
        );
        let name = first
            .split(':')
            .nth(1)
            .unwrap()
            .trim()
            .split('@')
            .next()
            .unwrap()
            .to_owned();
        let addresses = shown(&["-o", "-4", "addr", "show", &name]);
        assert!(addresses.contains("10.64.0.3/32"), "{addresses}");
        let routes = shown(&["route"]);
        assert!(
            routes.contains(&format!(
                "default via 10.64.0.1 dev {name} proto static onlink"
            )),
            "{routes}"
        );
        assert!(
            routes.contains(&format!("10.64.0.1 dev {name}")),
            "{routes}"
        );

        known
            .set(&[settings("10.64.0.2")])
            .expect("the net is changed");
        let second = line("02:00:0a:40:00:02");
        assert!(
            second.contains(&format!(" {name}@")) && second.contains(",UP"),
            "{second}"
        );
        let addresses = shown(&["-o", "-4", "addr", "show", &name]);
        assert!(
            addresses.contains("10.64.0.2/32") && !addresses.contains("10.64.0.3"),
            "{addresses}"
        );
        let routes = shown(&["route"]);
        assert!(
            routes.contains(&format!(
                "default via 10.64.0.1 dev {name} proto static onlink"
            )),
            "{routes}"
        );

        known
            .set(&[settings("10.64.0.2")])
            .expect("the same net again is fine");

        known.set(&[]).expect("a net that went is forgotten");
        let addresses = shown(&["-o", "-4", "addr", "show", &name]);
        assert!(!addresses.contains("10.64.0.2"), "{addresses}");
        let gone = shown(&["-o", "link", "show", &name]);
        assert!(!gone.contains(",UP"), "{gone}");
    }

    #[test]
    fn a_net_is_set_and_changed_in_place_in_a_namespace_of_its_own() {
        assert!(
            passes_inside_a_namespace_of_its_own(
                "nets::tests::inside_a_net_is_set_and_changed_in_place"
            ),
            "the test failed inside a namespace of its own"
        );
    }
}
