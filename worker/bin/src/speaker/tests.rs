use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use virtax_fabric::service::proto;
use virtax_fabric::service::proto::speaker_server::{Speaker, SpeakerServer};

use super::{
    Early, Evpn, HELD, Network, Said, Sessions, Step, Told, early_stays, held_already, holds,
    in_order, steps, unanswered, wanted,
};

fn network(vni: u32, nets: &[Ipv4Addr]) -> Network {
    Network {
        evpn: Evpn {
            vni,
            import: vec![String::from("65000:1")],
            export: vec![String::from("65000:1")],
        },
        range: String::from("172.16.0.0/24"),
        nets: nets.iter().copied().collect(),
    }
}

const A: Ipv4Addr = Ipv4Addr::new(172, 16, 0, 2);
const B: Ipv4Addr = Ipv4Addr::new(172, 16, 0, 3);

fn told(networks: &[(&str, Network)]) -> Told {
    networks
        .iter()
        .map(|(id, network)| (String::from(*id), network.clone()))
        .collect()
}

#[test]
fn a_new_network_is_connected_with_its_nets_and_a_gone_one_disconnected() {
    let before = told(&[("old", network(1, &[A]))]);
    let after = told(&[("new", network(2, &[B]))]);
    assert_eq!(
        steps(&before, &after),
        [
            Step::Connect(String::from("new"), network(2, &[B])),
            Step::Disconnect(String::from("old")),
        ]
    );
}

#[test]
fn nets_that_come_are_held_before_nets_that_go_are_released() {
    let before = told(&[("n", network(1, &[A]))]);
    let after = told(&[("n", network(1, &[B]))]);
    assert_eq!(
        steps(&before, &after),
        [
            Step::Hold(String::from("n"), B),
            Step::Release(String::from("n"), A),
        ]
    );
    assert_eq!(steps(&after, &after), []);
}

#[test]
fn a_network_given_other_targets_or_another_range_is_connected_again_as_it_is() {
    let before = told(&[("n", network(1, &[A]))]);
    let mut changed = network(1, &[A]);
    changed.evpn.export.push(String::from("65000:2"));
    let after = told(&[("n", changed.clone())]);
    assert_eq!(
        steps(&before, &after),
        [Step::Connect(String::from("n"), changed)]
    );
    let mut ranged = network(1, &[A]);
    ranged.range = String::from("172.16.1.0/24");
    assert_eq!(
        steps(&before, &told(&[("n", ranged.clone())])),
        [Step::Connect(String::from("n"), ranged)]
    );
}

#[test]
fn a_session_is_said_up_once_it_held_ten_seconds_and_down_at_once() {
    let mut sessions = Sessions::default();
    let start = Instant::now();
    let up = [(String::from("l1"), true)];
    let down = [(String::from("l1"), false)];
    assert_eq!(
        sessions.seen(&up, &BTreeMap::new(), start),
        [(String::from("l1"), false)],
        "first seen, not yet held"
    );
    assert_eq!(
        sessions.seen(
            &up,
            &BTreeMap::new(),
            start + HELD - Duration::from_millis(1)
        ),
        []
    );
    assert_eq!(
        sessions.seen(&up, &BTreeMap::new(), start + HELD),
        [(String::from("l1"), true)]
    );
    assert_eq!(
        sessions.seen(
            &down,
            &BTreeMap::new(),
            start + HELD + Duration::from_millis(1)
        ),
        [(String::from("l1"), false)]
    );
    let again = start + HELD * 2;
    assert_eq!(sessions.seen(&up, &BTreeMap::new(), again), []);
    assert_eq!(
        sessions.seen(&up, &BTreeMap::new(), again + HELD),
        [(String::from("l1"), true)],
        "a session that dropped is held ten seconds again"
    );
    assert_eq!(
        sessions.said(),
        &BTreeMap::from([(String::from("l1"), true)])
    );
    assert_eq!(sessions.seen(&[], &BTreeMap::new(), again + HELD), []);
    assert!(
        sessions.said().is_empty(),
        "a link no longer seen is not said"
    );
}

#[test]
fn the_nets_told_are_those_of_connected_networks_whose_tap_carries_them_here() {
    use virtax_network::{
        Egress, NetRoute, NetworkId, Place, Position, Routes, Scope, TapName, Vni,
    };
    let route = |address: Ipv4Addr, network: &str, scope: Scope, place: Place| NetRoute {
        scope,
        address,
        network: NetworkId::new(network),
        place,
        egress: Egress::Everything,
        at: Position(1),
        owner: String::new(),
        name: String::new(),
    };
    let tap = |name: &str| name.parse::<TapName>().expect("a tap name");
    let scope = Scope::Evpn(Vni::new(1).expect("a number"));
    let routes = Routes {
        nets: vec![
            route(A, "n", scope, Place::Here { tap: tap("vx-a") }),
            route(B, "n", scope, Place::Here { tap: tap("vx-b") }),
            route(
                Ipv4Addr::new(172, 16, 0, 4),
                "n",
                scope,
                Place::On {
                    worker: Ipv4Addr::new(192, 168, 0, 2),
                },
            ),
            route(
                Ipv4Addr::new(10, 64, 0, 9),
                "n",
                Scope::Cluster,
                Place::Here { tap: tap("vx-c") },
            ),
            route(
                Ipv4Addr::new(172, 16, 0, 5),
                "unknown",
                scope,
                Place::Here { tap: tap("vx-d") },
            ),
        ],
        ..Routes::default()
    };
    let carried = |name: &TapName| name.as_str() != "vx-b";
    assert_eq!(
        wanted(told(&[("n", network(1, &[]))]), &routes, &carried, &[]),
        told(&[("n", network(1, &[A]))])
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Heard {
    Know(Vec<(String, Vec<String>)>),
    Connect(String),
    Disconnect(String),
    Hold(String, String),
    Release(String, String),
}

#[derive(Clone, Default)]
struct StandIn {
    heard: Arc<Mutex<Vec<Heard>>>,
    known: Arc<Mutex<BTreeSet<String>>>,
    /// How many holds still to answer that nothing could be recorded.
    unrecorded: Arc<Mutex<usize>>,
    /// The addresses it refuses as outside their network's range.
    outside: Arc<Mutex<BTreeSet<String>>>,
    /// Every hold it was asked, refused or not, by address.
    asked: Arc<Mutex<Vec<String>>>,
}

impl StandIn {
    fn heard(&self) -> Vec<Heard> {
        self.heard.lock().unwrap().clone()
    }

    fn says(&self, heard: Heard) {
        self.heard.lock().unwrap().push(heard);
    }
}

#[tonic::async_trait]
impl Speaker for StandIn {
    async fn know(
        &self,
        request: Request<proto::KnowRequest>,
    ) -> Result<Response<proto::KnowAnswer>, Status> {
        let request = request.into_inner();
        *self.known.lock().unwrap() = request
            .connected
            .iter()
            .map(|connected| connected.network.clone())
            .collect();
        let count = u32::try_from(request.connected.len()).unwrap();
        self.says(Heard::Know(
            request
                .connected
                .into_iter()
                .map(|connected| (connected.network, connected.nets))
                .collect(),
        ));
        Ok(Response::new(proto::KnowAnswer { connected: count }))
    }

    async fn connect(
        &self,
        request: Request<proto::ConnectRequest>,
    ) -> Result<Response<proto::ConnectAnswer>, Status> {
        let network = request.into_inner().network;
        self.known.lock().unwrap().insert(network.clone());
        self.says(Heard::Connect(network.clone()));
        Ok(Response::new(proto::ConnectAnswer { connected: network }))
    }

    async fn disconnect(
        &self,
        request: Request<proto::DisconnectRequest>,
    ) -> Result<Response<proto::DisconnectAnswer>, Status> {
        let network = request.into_inner().network;
        self.known.lock().unwrap().remove(&network);
        self.says(Heard::Disconnect(network.clone()));
        Ok(Response::new(proto::DisconnectAnswer {
            disconnected: network,
        }))
    }

    async fn hold(
        &self,
        request: Request<proto::HoldRequest>,
    ) -> Result<Response<proto::HoldAnswer>, Status> {
        let request = request.into_inner();
        if !self.known.lock().unwrap().contains(&request.network) {
            return Err(Status::not_found(
                "the speaker was not told of this network",
            ));
        }
        self.asked.lock().unwrap().push(request.address.clone());
        {
            let mut unrecorded = self.unrecorded.lock().unwrap();
            if *unrecorded > 0 {
                *unrecorded -= 1;
                return Err(virtax_program::failure(
                    tonic::Code::Unavailable,
                    "what the speaker announces could not be recorded",
                    "virtax.fabric.NotRecorded",
                    &proto::NotRecorded {
                        why: String::from("the disk is full"),
                    },
                ));
            }
        }
        if self.outside.lock().unwrap().contains(&request.address) {
            return Err(virtax_program::failure(
                tonic::Code::InvalidArgument,
                "the address is outside the range of its network",
                "virtax.fabric.OutsideRange",
                &proto::OutsideRange {
                    network: request.network.clone(),
                    address: request.address.clone(),
                    range: String::from("172.16.0.0/24"),
                },
            ));
        }
        self.says(Heard::Hold(request.network, request.address.clone()));
        Ok(Response::new(proto::HoldAnswer {
            announced: request.address,
        }))
    }

    async fn release(
        &self,
        request: Request<proto::ReleaseRequest>,
    ) -> Result<Response<proto::ReleaseAnswer>, Status> {
        let request = request.into_inner();
        self.says(Heard::Release(request.network, request.address.clone()));
        Ok(Response::new(proto::ReleaseAnswer {
            withdrawn: request.address,
        }))
    }

    async fn seen(
        &self,
        _: Request<proto::SeenRequest>,
    ) -> Result<Response<proto::SpeakerSeen>, Status> {
        Ok(Response::new(proto::SpeakerSeen {
            endpoint: Some(proto::EndpointSeen {
                r#as: 65001,
                endpoint: String::from("192.0.2.50"),
                links: vec![proto::LinkSeen {
                    link: String::from("l1"),
                    up: true,
                }],
            }),
            connected: Vec::new(),
            held: Vec::new(),
            passed_over: vec![proto::PassedOver {
                link: String::from("l1"),
                blocks: 1,
            }],
        }))
    }
}

struct Serving {
    stop: CancellationToken,
    served: tokio::task::JoinHandle<()>,
}

impl Serving {
    async fn end(self) {
        self.stop.cancel();
        let _ = self.served.await;
    }
}

fn serve(stand_in: &StandIn, at: &Path) -> Serving {
    let stop = CancellationToken::new();
    let router = virtax_program::server().add_service(SpeakerServer::new(stand_in.clone()));
    let (at, stopping) = (at.to_owned(), stop.clone());
    let served = tokio::spawn(async move {
        let _ = virtax_program::serve_unix(router, &at, stopping).await;
    });
    Serving { stop, served }
}

async fn until(what: &str, mut holds: impl FnMut() -> bool) {
    let started = Instant::now();
    while !holds() {
        assert!(started.elapsed() < Duration::from_secs(10), "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn socket(directory: &tempfile::TempDir) -> PathBuf {
    directory.path().join("speaker.sock")
}

#[tokio::test]
async fn the_speaker_is_told_everything_at_its_start_then_what_changes_and_everything_again_when_started_anew()
 {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[A]))])));
    let stop = CancellationToken::new();
    let (answered, _announced) = watch::channel(Told::new());
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        answered,
        watch::channel(None).0,
        stop.clone(),
    ));

    tokio::time::sleep(Duration::from_millis(300)).await;
    let first = StandIn::default();
    let serving = serve(&first, &at);
    until("the speaker is told everything", || {
        first.heard().first() == Some(&Heard::Know(vec![(String::from("n"), vec![A.to_string()])]))
    })
    .await;

    wanted.send_replace(Some(told(&[
        ("n", network(1, &[B])),
        ("m", network(2, &[])),
    ])));
    until("what changed is told", || first.heard().len() == 4).await;
    assert_eq!(
        first.heard()[1..],
        [
            Heard::Connect(String::from("m")),
            Heard::Hold(String::from("n"), B.to_string()),
            Heard::Release(String::from("n"), A.to_string()),
        ]
    );

    serving.end().await;
    let again = StandIn::default();
    let serving = serve(&again, &at);
    until("a speaker started anew is told everything", || {
        again.heard().first().is_some_and(|heard| match heard {
            Heard::Know(connected) => connected.len() == 2,
            _ => false,
        })
    })
    .await;
    wanted.send_replace(Some(told(&[("n", network(1, &[B]))])));
    until("a network gone is disconnected", || {
        again.heard().last() == Some(&Heard::Disconnect(String::from("m")))
    })
    .await;

    stop.cancel();
    telling.await.unwrap();
    serving.end().await;
}

#[tokio::test]
async fn a_speaker_that_forgot_a_network_is_told_everything_again() {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let stand_in = StandIn::default();
    let serving = serve(&stand_in, &at);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[]))])));
    let stop = CancellationToken::new();
    let (answered, _announced) = watch::channel(Told::new());
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        answered,
        watch::channel(None).0,
        stop.clone(),
    ));
    until("told", || !stand_in.heard().is_empty()).await;
    stand_in.known.lock().unwrap().clear();
    wanted.send_replace(Some(told(&[("n", network(1, &[A]))])));
    until("told everything again", || {
        stand_in.heard().last()
            == Some(&Heard::Know(vec![(String::from("n"), vec![A.to_string()])]))
    })
    .await;
    stop.cancel();
    telling.await.unwrap();
    serving.end().await;
}

fn early(network: &str, address: Ipv4Addr, tap: &str) -> Early {
    Early {
        network: String::from(network),
        address,
        tap: tap.parse().expect("a tap name"),
    }
}

fn placed_here(address: Ipv4Addr, tap: &str) -> virtax_network::Routes {
    use virtax_network::{Egress, NetRoute, NetworkId, Place, Position, Routes, Scope, Vni};
    Routes {
        nets: vec![NetRoute {
            scope: Scope::Evpn(Vni::new(1).expect("a number")),
            address,
            network: NetworkId::new("n"),
            place: Place::Here {
                tap: tap.parse().expect("a tap name"),
            },
            egress: Egress::Everything,
            at: Position(1),
            owner: String::new(),
            name: String::new(),
        }],
        ..Routes::default()
    }
}

#[test]
fn a_machine_on_its_way_here_has_its_nets_told_while_its_tap_is_made_though_the_routes_place_it_elsewhere()
 {
    let coming = [early("n", A, "vx-a"), early("unknown", B, "vx-b")];
    let none = virtax_network::Routes::default();
    assert_eq!(
        wanted(told(&[("n", network(1, &[]))]), &none, &|_| true, &coming),
        told(&[("n", network(1, &[A]))]),
        "a net of a network that is not connected is not told"
    );
    assert_eq!(
        wanted(told(&[("n", network(1, &[]))]), &none, &|_| false, &coming),
        told(&[("n", network(1, &[]))]),
        "nor one whose tap is gone"
    );
}

#[test]
fn early_nets_stay_until_the_routes_place_them_here_or_their_taps_are_gone() {
    let coming = [early("n", A, "vx-a")];
    let none = virtax_network::Routes::default();
    assert!(early_stays(&coming, &none, &|_| true));
    assert!(
        !early_stays(&coming, &none, &|_| false),
        "the move was called off"
    );
    assert!(
        !early_stays(&coming, &placed_here(A, "vx-a"), &|_| true),
        "the routes tell it from now on"
    );
}

#[test]
fn a_machine_waits_only_for_the_nets_of_networks_connected_and_fit_to_be_told() {
    let coming = [early("n", A, "vx-a"), early("unknown", B, "vx-b")];
    let connected = told(&[("n", network(1, &[]))]);
    assert!(!holds(
        &told(&[("n", network(1, &[]))]),
        &connected,
        &coming
    ));
    assert!(holds(
        &told(&[("n", network(1, &[A]))]),
        &connected,
        &coming
    ));
    let mut unfit = network(1, &[]);
    unfit.evpn.export.clear();
    assert!(
        holds(&Told::new(), &told(&[("n", unfit)]), &coming),
        "a network the speaker would refuse is never told, so nothing waits for it"
    );
}

#[tokio::test]
async fn what_the_speaker_answered_for_is_published_as_announced() {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let stand_in = StandIn::default();
    let serving = serve(&stand_in, &at);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[]))])));
    let (answered, mut announced) = watch::channel(Told::new());
    let stop = CancellationToken::new();
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        answered,
        watch::channel(None).0,
        stop.clone(),
    ));
    wanted.send_replace(Some(told(&[("n", network(1, &[A]))])));
    tokio::time::timeout(Duration::from_secs(10), async {
        while !holds(
            &announced.borrow_and_update(),
            &told(&[("n", network(1, &[]))]),
            &[early("n", A, "vx-a")],
        ) {
            announced.changed().await.unwrap();
        }
    })
    .await
    .expect("announced once the speaker answered");
    assert!(stand_in.heard().iter().any(|heard| matches!(heard,
        Heard::Hold(network, address) if network == "n" && *address == A.to_string())
        || matches!(heard, Heard::Know(connected) if connected == &vec![(String::from("n"), vec![A.to_string()])])));
    stop.cancel();
    telling.await.unwrap();
    serving.end().await;
}

#[test]
fn while_the_speaker_does_not_answer_the_endpoint_is_reported_as_configured_with_no_session_up_and_no_numbers()
 {
    let endpoint = unanswered(
        65001,
        Ipv4Addr::new(192, 0, 2, 50),
        ["l1", "l2"].into_iter(),
    );
    assert_eq!(endpoint.r#as, 65001);
    assert_eq!(endpoint.endpoint, "192.0.2.50");
    assert_eq!(
        endpoint
            .links
            .iter()
            .map(|link| (link.link.as_str(), link.up))
            .collect::<Vec<_>>(),
        [("l1", false), ("l2", false)]
    );
}

#[tokio::test]
async fn what_the_speaker_sees_is_kept_for_the_report_with_sessions_as_the_worker_says_them_and_dropped_when_it_goes()
 {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let stand_in = StandIn::default();
    let serving = serve(&stand_in, &at);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[]))])));
    let (said, mut saying) = watch::channel(None::<Said>);
    let stop = CancellationToken::new();
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        watch::channel(Told::new()).0,
        said,
        stop.clone(),
    ));
    let seen = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let now = saying.borrow_and_update().clone();
            if let Some(seen) = now {
                return seen;
            }
            saying.changed().await.unwrap();
        }
    })
    .await
    .expect("seen once the speaker answers");
    let endpoint = seen.endpoint.expect("the speaker names its endpoint");
    assert_eq!(endpoint.r#as, 65001);
    assert_eq!(endpoint.endpoint, "192.0.2.50");
    assert_eq!(
        endpoint
            .links
            .iter()
            .map(|link| (link.link.as_str(), link.up))
            .collect::<Vec<_>>(),
        [("l1", false)],
        "a session up for less than ten seconds is said down"
    );
    serving.end().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while saying.borrow_and_update().is_some() {
            saying.changed().await.unwrap();
        }
    })
    .await
    .expect("nothing said once the speaker does not answer");
    stop.cancel();
    telling.await.unwrap();
}

#[test]
fn links_are_said_in_the_configurations_order_whoever_says_them() {
    let link = |name: &str, up: bool| virtax_cluster::proto::LinkSeen {
        link: String::from(name),
        up,
    };
    let mut seen = vec![link("a", true), link("z", false), link("m", true)];
    in_order(&mut seen, ["z", "a"].into_iter());
    assert_eq!(
        seen.iter()
            .map(|link| link.link.as_str())
            .collect::<Vec<_>>(),
        ["z", "a", "m"]
    );
    assert_eq!(
        unanswered(1, Ipv4Addr::new(192, 0, 2, 1), ["z", "a"].into_iter())
            .links
            .iter()
            .map(|link| link.link.as_str())
            .collect::<Vec<_>>(),
        ["z", "a"],
        "the same order as when the speaker answers"
    );
}

#[test]
fn a_session_the_speaker_says_has_held_ten_seconds_is_said_up_at_once_even_as_the_worker_starts() {
    let mut sessions = Sessions::default();
    let now = Instant::now() + HELD * 10;
    let up = [(String::from("l1"), true), (String::from("l2"), true)];
    let held = BTreeMap::from([
        (String::from("l1"), HELD * 6),
        (String::from("l2"), Duration::from_secs(3)),
    ]);
    assert_eq!(
        sessions.seen(&up, &held, now),
        [(String::from("l1"), true), (String::from("l2"), false)],
        "held an hour: up at once; held three seconds: not yet"
    );
    assert_eq!(
        sessions.seen(&up, &BTreeMap::new(), now + Duration::from_secs(7)),
        [(String::from("l2"), true)],
        "counted on from the speaker's figure"
    );
    let broke = BTreeMap::from([(String::from("l1"), Duration::from_secs(1))]);
    assert_eq!(
        sessions.seen(&up, &broke, now + Duration::from_secs(8)),
        [(String::from("l1"), false)],
        "a session the speaker says has held less than counted broke in between"
    );
}

#[test]
fn a_machine_switched_here_is_held_already_when_the_speaker_holds_each_of_its_routed_nets() {
    use virtax_network::{Scope, Vni};
    let routed = Scope::Evpn(Vni::new(1).expect("a number"));
    let other = Scope::Evpn(Vni::new(2).expect("a number"));
    let own = (Ipv4Addr::new(10, 64, 0, 9), Scope::Cluster);
    let answered = told(&[("n", network(1, &[A]))]);
    assert!(
        held_already(&[own], &answered),
        "nothing of a routed network to hold"
    );
    assert!(held_already(&[own, (A, routed)], &answered));
    assert!(
        !held_already(&[(B, routed)], &answered),
        "a net not held yet"
    );
    assert!(
        !held_already(&[(A, other)], &answered),
        "the address held in another scope"
    );
}

#[tokio::test]
async fn what_the_speaker_answered_for_stands_while_it_is_away() {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let stand_in = StandIn::default();
    let serving = serve(&stand_in, &at);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[A]))])));
    let (answered, mut announced) = watch::channel(Told::new());
    let (said, mut saying) = watch::channel(None::<Said>);
    let stop = CancellationToken::new();
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        answered,
        said,
        stop.clone(),
    ));
    let held = [early("n", A, "vx-a")];
    let connected = told(&[("n", network(1, &[]))]);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !holds(&announced.borrow_and_update(), &connected, &held) {
            announced.changed().await.unwrap();
        }
    })
    .await
    .expect("answered for");
    tokio::time::timeout(Duration::from_secs(10), async {
        while saying.borrow_and_update().is_none() {
            saying.changed().await.unwrap();
        }
    })
    .await
    .expect("seen");

    serving.end().await;
    wanted.send_replace(Some(told(&[("n", network(1, &[A, B]))])));
    tokio::time::timeout(Duration::from_secs(10), async {
        while saying.borrow_and_update().is_some() {
            saying.changed().await.unwrap();
        }
    })
    .await
    .expect("the speaker is found away");
    assert!(
        holds(&announced.borrow(), &connected, &held),
        "what it answered for before it went away stands"
    );
    assert!(
        !holds(&announced.borrow(), &connected, &[early("n", B, "vx-b")]),
        "and nothing it was not there to answer for is taken as held"
    );
    stop.cancel();
    telling.await.unwrap();
}

impl StandIn {
    fn asked_for(&self, address: Ipv4Addr) -> usize {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|asked| **asked == address.to_string())
            .count()
    }
}

#[tokio::test]
async fn a_speaker_that_cannot_record_is_told_again_until_it_does_and_is_never_taken_as_away() {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let stand_in = StandIn::default();
    *stand_in.unrecorded.lock().unwrap() = 2;
    let serving = serve(&stand_in, &at);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[]))])));
    let (said, mut saying) = watch::channel(None::<Said>);
    let stop = CancellationToken::new();
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        watch::channel(Told::new()).0,
        said,
        stop.clone(),
    ));
    until("told", || !stand_in.heard().is_empty()).await;
    wanted.send_replace(Some(told(&[("n", network(1, &[A]))])));
    until("held once it records", || {
        stand_in
            .heard()
            .contains(&Heard::Hold(String::from("n"), A.to_string()))
    })
    .await;
    assert_eq!(stand_in.asked_for(A), 3, "asked twice in vain, then held");
    assert!(
        saying.borrow_and_update().is_some(),
        "a speaker that answers is not taken as away"
    );
    stop.cancel();
    telling.await.unwrap();
    serving.end().await;
}

#[tokio::test]
async fn a_net_the_speaker_refuses_as_outside_its_range_is_left_out_until_the_range_changes() {
    let directory = tempfile::tempdir().unwrap();
    let at = socket(&directory);
    let stand_in = StandIn::default();
    stand_in.outside.lock().unwrap().insert(B.to_string());
    let serving = serve(&stand_in, &at);
    let (wanted, telling) = watch::channel(None);
    wanted.send_replace(Some(told(&[("n", network(1, &[]))])));
    let stop = CancellationToken::new();
    let telling = tokio::spawn(super::tell(
        at.clone(),
        telling,
        watch::channel(Told::new()).0,
        watch::channel(None).0,
        stop.clone(),
    ));
    until("told", || !stand_in.heard().is_empty()).await;
    wanted.send_replace(Some(told(&[("n", network(1, &[A, B]))])));
    until("the other net held", || {
        stand_in
            .heard()
            .contains(&Heard::Hold(String::from("n"), A.to_string()))
    })
    .await;
    until("the refused one asked", || stand_in.asked_for(B) >= 1).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(
        stand_in.asked_for(B),
        1,
        "the refused net is not told again every second"
    );

    stand_in.outside.lock().unwrap().clear();
    let mut wider = network(1, &[A, B]);
    wider.range = String::from("172.16.0.0/16");
    wanted.send_replace(Some(told(&[("n", wider)])));
    until("told again under the new range", || {
        stand_in.heard().iter().any(|heard| match heard {
            Heard::Connect(network) => network == "n",
            Heard::Hold(_, address) => *address == B.to_string(),
            _ => false,
        })
    })
    .await;
    stop.cancel();
    telling.await.unwrap();
    serving.end().await;
}
