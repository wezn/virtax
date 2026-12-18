use super::*;
use crate::state::{Members, State};

fn worker(name: &str, endpoint: Option<crate::proto::EndpointSeen>) -> crate::proto::Member {
    crate::proto::Member {
        node: Some(crate::proto::Learner {
            kind: Some(crate::proto::learner::Kind::Worker(crate::proto::Worker {
                name: String::from(name),
                at: String::from("10.0.0.9"),
            })),
        }),
        endpoint,
        ..Default::default()
    }
}

fn seen(up: bool) -> crate::proto::EndpointSeen {
    crate::proto::EndpointSeen {
        r#as: 65_001,
        endpoint: String::from("192.0.2.1"),
        links: vec![crate::proto::LinkSeen {
            link: String::from("eth0"),
            up,
        }],
    }
}

fn state(rules: u32, endpoint: Option<crate::proto::EndpointSeen>) -> State {
    let mut state = State::from(crate::proto::State {
        rules,
        ..Default::default()
    });
    let Ok(_) = state.put::<Members>(worker("w-1", endpoint));
    state
}

fn usage(endpoint: Option<crate::proto::EndpointSeen>) -> crate::proto::Usage {
    crate::proto::Usage {
        endpoint,
        ..Default::default()
    }
}

#[test]
fn an_endpoint_is_proposed_for_the_reporter_alone_and_only_when_it_differs() {
    let agreed = state(7, Some(seen(true)));
    assert_eq!(
        endpoint_told(&agreed, "w-1", &usage(Some(seen(true)))),
        None,
        "the same endpoint said again is not proposed"
    );
    assert_eq!(
        endpoint_told(&agreed, "w-1", &usage(Some(seen(false)))),
        Some(crate::proto::EndpointSaid {
            node: String::from("w-1"),
            endpoint: Some(seen(false)),
        }),
        "a session that went down is, naming the worker that said it"
    );
    assert_eq!(
        endpoint_told(&agreed, "w-1", &usage(None)).map(|said| said.endpoint),
        Some(None),
        "and an endpoint that is gone"
    );
    assert_eq!(
        endpoint_told(&agreed, "w-2", &usage(Some(seen(true)))),
        None,
        "nothing for a node that is no worker of the cluster"
    );
    assert_eq!(
        endpoint_told(&state(6, None), "w-1", &usage(Some(seen(true)))),
        None,
        "nothing below the seventh rules"
    );
}
