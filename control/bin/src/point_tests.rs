use virtax_cluster::proto;
use virtax_cluster::state::{Points, State};
use virtax_control_api::point::ListRequest;
use virtax_machine::proto::Point;

use super::{got, listed, readied};

fn ids(points: &[Point]) -> Vec<&str> {
    points.iter().map(|point| point.id.as_str()).collect()
}

#[test]
fn points_are_listed_in_the_order_the_state_holds_them_whatever_their_ids() {
    let mut state = State::from(proto::State::default());
    for (id, of) in [("pnt_c", "mch_1"), ("pnt_a", "mch_2"), ("pnt_b", "mch_1")] {
        let Ok(_) = state.put::<Points>(Point {
            id: String::from(id),
            of: String::from(of),
            ..Default::default()
        });
    }
    let all = listed(&state, &ListRequest::default());
    assert_eq!(ids(&all.points), ["pnt_c", "pnt_a", "pnt_b"]);
    let of = listed(
        &state,
        &ListRequest {
            of: Some(String::from("mch_1")),
            ..Default::default()
        },
    );
    assert_eq!(ids(&of.points), ["pnt_c", "pnt_b"]);
}

fn held(points: &[(&str, bool)]) -> State {
    let mut state = State::from(proto::State::default());
    for (id, ready) in points {
        let Ok(_) = state.put::<Points>(Point {
            id: String::from(*id),
            ready: *ready,
            ..Default::default()
        });
    }
    state
}

#[test]
fn a_point_is_got_from_the_points_the_state_holds() {
    let state = held(&[("pnt_c", false), ("pnt_a", true)]);
    assert_eq!(
        got(&state, "pnt_a").map(|point| point.ready).ok(),
        Some(true)
    );
    assert_eq!(
        got(&state, "pnt_b").map_err(|status| status.code()).err(),
        Some(tonic::Code::NotFound)
    );
}

#[test]
fn waiting_for_a_point_ends_once_the_state_holds_it_ready_or_holds_it_not() {
    let state = held(&[("pnt_c", false), ("pnt_a", true)]);
    assert_eq!(
        readied(&state, "pnt_a")
            .and_then(Result::ok)
            .map(|point| point.id),
        Some(String::from("pnt_a"))
    );
    assert!(
        readied(&state, "pnt_c").is_none(),
        "not ready yet: it waits"
    );
    assert_eq!(
        readied(&state, "pnt_b").and_then(|got| got.err().map(|status| status.code())),
        Some(tonic::Code::NotFound)
    );
}

/// A control node of its own, alone in its cluster: it agrees what it is
/// asked to on its own.
async fn control_node(keep: &std::path::Path) -> std::sync::Arc<virtax_cluster::Cluster> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let [_, b, c, _] = virtax_program::testing::loopback().octets();
    let address = std::net::Ipv4Addr::new(127, b, c, 1);
    let common: virtax_cluster::Common = toml::from_str(&format!(
        "controls = [{{ name = \"ctl-0\", at = \"{address}\" }}]\nkek = \"kek\"\nnode_key = \"node\""
    ))
    .expect("the configuration reads");
    std::sync::Arc::new(
        virtax_cluster::Cluster::start(
            virtax_cluster::Node::Control(common.controls[0].clone()),
            common,
            &keep.join("ctl-0"),
        )
        .await
        .expect("the node starts"),
    )
}

/// A worker that never runs, and a machine on it captured at `pnt_b` and
/// then at `pnt_a`, which stops before either point's state is kept: two
/// points held out of the order of their ids, both failed.
fn two_points_failed() -> Vec<proto::change::Change> {
    use proto::change::Change;
    use proto::reported::Reported;
    use virtax_machine::proto as model;
    let reported = |reported: Reported| {
        Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })
    };
    let capture = |point: &str, disk: &str| {
        Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("mch_1"),
            point: String::from(point),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from(virtax_cluster::apply::BOOT_BLOCK),
                disk: String::from(disk),
                live: format!("{disk}_live"),
            }],
        })
    };
    let transition = |to: model::Phase| {
        reported(Reported::Transition(proto::Transition {
            machine: String::from("mch_1"),
            to: to as i32,
            on: String::new(),
        }))
    };
    vec![
        Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(virtax_cluster::APPLIES),
        }),
        Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("net_1"),
            made: None,
            described: None,
            range: None,
        }),
        Change::CreateDisk(proto::CreateDisk {
            id: String::from("dsk_1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("dsk_1_live"),
            base: String::from("dsk_1_base"),
        }),
        reported(Reported::Ready(proto::ReadyDisk {
            disk: String::from("dsk_1"),
            size: 0,
            says: None,
        })),
        Change::CreateMachine(proto::CreateMachine {
            id: String::from("mch_1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    disk: String::from("dsk_1"),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("net_1"),
                    address: String::from("10.1.0.2"),
                    egress: None,
                    names: Vec::new(),
                    pick_from: String::new(),
                    kept: Vec::new(),
                })),
            }],
            on: String::from("w1"),
        }),
        transition(model::Phase::Running),
        capture("pnt_b", "dsk_b"),
        capture("pnt_a", "dsk_a"),
        transition(model::Phase::Stopped),
    ]
}

/// The point service of a control node holding two points answers get, list
/// and ready from the points it holds, in the order it holds them.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_node_answers_get_list_and_ready_from_the_points_it_holds() {
    use virtax_control_api::point::point_server::Point as _;
    use virtax_control_api::point::{GetRequest, ReadyRequest};
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let keep = tempfile::tempdir().expect("a directory");
        let cluster = control_node(keep.path()).await;
        for change in two_points_failed() {
            let change = proto::Change {
                change: Some(change),
            };
            loop {
                match cluster.proposer().propose(change.clone()).await {
                    Ok((_, Some(virtax_cluster::apply::Outcome::Done(_)))) => break,
                    Ok((_, outcome)) => panic!("the change is applied: {outcome:?}"),
                    Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
                }
            }
        }
        let api = crate::api::Api::new(cluster);
        let got = api
            .get(tonic::Request::new(GetRequest {
                point: String::from("pnt_a"),
            }))
            .await
            .expect("the point is got")
            .into_inner();
        assert_eq!(got.id, "pnt_a");
        let listed = api
            .list(tonic::Request::new(ListRequest::default()))
            .await
            .expect("the points are listed")
            .into_inner();
        assert_eq!(ids(&listed.points), ["pnt_b", "pnt_a"]);
        let ready = api
            .ready(tonic::Request::new(ReadyRequest {
                point: String::from("pnt_a"),
            }))
            .await
            .expect("a failed point is answered at once")
            .into_inner();
        assert!(ready.failed.is_some(), "{ready:?}");
    })
    .await
    .expect("the test finishes within a minute");
}

#[test]
fn the_points_of_a_machine_are_listed_reading_its_points_alone_however_many_others_there_are() {
    let cost = |others: u64| {
        let mut state = State::from(proto::State {
            rules: 5,
            ..Default::default()
        });
        for at in 0..others {
            let Ok(_) = state.put::<Points>(Point {
                id: format!("pnt_{at:06}"),
                of: format!("mch_{}", at % 7),
                ..Default::default()
            });
        }
        for id in ["pnt_c", "pnt_a", "pnt_b"] {
            let Ok(_) = state.put::<Points>(Point {
                id: String::from(id),
                of: String::from("mch_asked"),
                ..Default::default()
            });
        }
        let request = ListRequest {
            of: Some(String::from("mch_asked")),
            ..Default::default()
        };
        let mut answer = None;
        let cost = virtax_cluster::state::cost_of(|| answer = Some(listed(&state, &request)));
        (cost, answer.map(|answer| ids(&answer.points).join(",")))
    };
    let ((few, listed_few), (many, listed_many)) = (cost(1_000), cost(100_000));
    assert_eq!(
        few, many,
        "the same reads with a hundred times the other points"
    );
    assert!(few.fits(6, 0), "{few:?}: no walk of the points");
    assert_eq!(
        listed_few.as_deref(),
        Some("pnt_c,pnt_a,pnt_b"),
        "in the order the state holds them"
    );
    assert_eq!(listed_few, listed_many);
}

#[test]
fn from_the_fifth_rules_points_are_listed_in_the_order_they_were_captured_in() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let put = |state: &mut State, id: &str| {
        let Ok(_) = state.put::<Points>(Point {
            id: String::from(id),
            of: String::from("mch_1"),
            ..Default::default()
        });
    };
    for id in ["pnt_c", "pnt_a", "pnt_b"] {
        put(&mut state, id);
    }
    state.delete::<Points>(&String::from("pnt_a"));
    put(&mut state, "pnt_a");
    let all = listed(&state, &ListRequest::default());
    assert_eq!(ids(&all.points), ["pnt_c", "pnt_b", "pnt_a"]);
    let of = listed(
        &state,
        &ListRequest {
            of: Some(String::from("mch_1")),
            ..Default::default()
        },
    );
    assert_eq!(ids(&of.points), ["pnt_c", "pnt_b", "pnt_a"]);
}
