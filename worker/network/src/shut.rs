//! The nets on this worker that let nothing out because their rules cannot
//! be carried out, and what the worker says of them.

use std::collections::HashSet;
use std::net::Ipv4Addr;

use tracing::{debug, warn};

use crate::Place;
use crate::entries::Closed;

/// The nets placed on this worker that the last apply left shut, by address
/// and machine, and how many times a net here was said to shut.
#[derive(Debug, Default)]
pub(crate) struct Shut {
    here: HashSet<(Ipv4Addr, String)>,
    pub(crate) said: u64,
}

impl Shut {
    /// Says each closed net: loudly, naming the machine and the net, when a
    /// net placed here shuts (it was not shut here at the last apply, as
    /// when its machine has just come from another worker); quietly while it
    /// stays shut, and for a net of a machine on another worker.
    pub(crate) fn say(&mut self, closed: &[Closed<'_>]) {
        let mut here = HashSet::new();
        for Closed { net, why } in closed {
            match net.place {
                Place::Here { .. } => {
                    let key = (net.address, net.owner.clone());
                    if self.here.contains(&key) {
                        debug!(
                            machine = %net.owner,
                            net = %net.name,
                            address = %net.address,
                            "{why}: the net still lets nothing out"
                        );
                    } else {
                        self.said += 1;
                        warn!(
                            machine = %net.owner,
                            net = %net.name,
                            address = %net.address,
                            network = %net.network,
                            "{why}: the net lets nothing out until it is given what it may send out in a way the worker can carry out; every other net is routed"
                        );
                    }
                    here.insert(key);
                }
                Place::On { worker } => debug!(
                    machine = %net.owner,
                    net = %net.name,
                    address = %net.address,
                    %worker,
                    "{why}: the net of a machine on another worker lets nothing out here"
                ),
            }
        }
        self.here = here;
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::Shut;
    use crate::entries::egresses;
    use crate::{Egress, NetRoute, NetworkId, Place, Position};

    fn net(last: u8, here: bool, egress: Egress) -> NetRoute {
        NetRoute {
            scope: crate::Scope::Cluster,
            address: Ipv4Addr::new(10, 0, 0, last),
            network: NetworkId::new("n"),
            place: match here {
                true => Place::Here {
                    tap: format!("vx-{last}").parse().expect("a tap name"),
                },
                false => Place::On {
                    worker: Ipv4Addr::new(10, 20, 0, 1),
                },
            },
            egress,
            at: Position(1),
            owner: format!("mch_{last}"),
            name: "eth0".to_owned(),
        }
    }

    fn unread() -> Egress {
        Egress::Unread {
            rule: 0,
            why: "70000 is not a port".to_owned(),
        }
    }

    #[test]
    fn a_net_here_is_said_to_shut_once_when_it_shuts_and_not_on_every_apply_after() {
        let mut shut = Shut::default();
        let mut say = |nets: &[NetRoute]| {
            let (_, closed) = egresses(nets);
            shut.say(&closed);
            shut.said
        };
        let mut nets = vec![net(2, true, Egress::Everything), net(3, true, unread())];
        assert_eq!(say(&nets), 1, "said when it shuts");
        assert_eq!(say(&nets), 1, "not again while it stays shut");
        nets.push(net(4, false, unread()));
        assert_eq!(
            say(&nets),
            1,
            "a net of a machine on another worker is not said"
        );
        nets[2].place = net(4, true, Egress::Nothing).place;
        assert_eq!(say(&nets), 2, "said when its machine comes here, shut");
        assert_eq!(say(&nets), 2);
        nets[1].egress = Egress::Nothing;
        assert_eq!(say(&nets), 2, "the corrected net is open");
        nets[1].egress = unread();
        assert_eq!(say(&nets), 3, "said when it shuts again");
        nets[1].owner = "mch_other".to_owned();
        assert_eq!(
            say(&nets),
            4,
            "said for another machine that takes the address"
        );
        nets[2].place = net(4, false, Egress::Nothing).place;
        assert_eq!(say(&nets), 4, "not when its machine leaves");
        nets[2].place = net(4, true, Egress::Nothing).place;
        assert_eq!(say(&nets), 5, "said when it comes back");
        nets.push(net(5, true, Egress::Unsaid));
        assert_eq!(say(&nets), 6, "an egress that says nothing is said as shut");
        assert_eq!(say(&nets), 6);
        nets[3].egress = Egress::Everything;
        assert_eq!(say(&nets), 6, "and opens when it is given one");
    }
}
