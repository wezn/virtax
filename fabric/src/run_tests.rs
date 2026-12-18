use super::*;

#[test]
fn the_node_is_given_by_its_address_and_never_by_a_name() {
    assert_eq!(
        node_address("192.0.2.12"),
        Some(Ipv4Addr::new(192, 0, 2, 12))
    );
    assert_eq!(
        node_address("localhost"),
        None,
        "a name, as the cluster's configuration refuses it"
    );
    assert_eq!(node_address("2001:db8::1"), None);
}

#[tokio::test]
async fn a_link_task_that_panics_is_said_by_its_link() {
    let mut links = Links::default();
    links.spawn(Link::new("up1"), std::future::pending());
    links.spawn(Link::new("up2"), async { panic!("a link's task fails") });
    assert_eq!(links.ended().await, Some(Link::new("up2")));
}

#[test]
fn the_speaker_begins_in_a_namespace_speaks_to_a_switch_and_serves_only_its_user() {
    use std::os::unix::fs::PermissionsExt;

    use crate::link::space::{
        cabled, is_up, namespaced_at, run_here, runtime, settings, speaker_elsewhere, until,
    };
    use crate::service::proto::{SeenRequest, speaker_client::SpeakerClient};

    if !namespaced_at(
        "run::tests::the_speaker_begins_in_a_namespace_speaks_to_a_switch_and_serves_only_its_user",
    ) {
        return;
    }
    let (tid, go, mut switch) = speaker_elsewhere("right", settings(12, 9));
    cabled(tid);
    run_here("ip", &["address", "add", "10.255.0.11/32", "dev", "lo"]);
    let _ = go.send(());
    let dir = tempfile::tempdir().expect("a directory");
    let configuration = dir.path().join("worker.toml");
    std::fs::write(
        &configuration,
        format!(
            "[common]\naddresses = \"10.64.0.0/10\"\n[own]\nname = \"n1\"\nat = \"192.0.2.11\"\nkeep = \"{}\"\n[own.evpn]\nas = 65021\nendpoint = \"10.255.0.11\"\nlinks = [\"left\"]\n",
            dir.path().display()
        ),
    )
    .expect("written");
    let socket = dir.path().join("speaker").join("speaker.sock");
    let pins = dir.path().join("pins");
    let refused = runtime().block_on(run(
        &configuration,
        &socket,
        &pins,
        CancellationToken::new(),
    ));
    assert!(
        matches!(
            &refused,
            Err(Begin::TakesAdvertised { link, taken })
                if link.as_str() == "left"
                    && taken == &[
                        Advertised::DefaultRoute,
                        Advertised::Address,
                        Advertised::OnLinkRoutes,
                        Advertised::Mtu,
                        Advertised::HopLimit,
                    ]
        ),
        "a fresh link takes from its switch's advertisements: {refused:?}"
    );
    for setting in ["accept_ra_defrtr", "accept_ra_pinfo", "accept_ra_mtu"] {
        std::fs::write(format!("/proc/sys/net/ipv6/conf/left/{setting}"), "0").expect("set");
    }
    runtime().block_on(async {
        let stop = CancellationToken::new();
        let speaking = tokio::spawn({
            let (configuration, socket, stop) =
                (configuration.clone(), socket.clone(), stop.clone());
            async move { run(&configuration, &socket, &pins, stop).await }
        });
        assert!(
            until(&mut switch, Duration::from_secs(30), is_up).await,
            "the switch's end of the session came up"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mode = std::fs::metadata(&socket)
            .expect("the socket")
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "only the worker's user reaches the speaker"
        );
        let mut client = SpeakerClient::new(virtax_program::unix_channel(socket.clone()));
        let seen = client
            .seen(SeenRequest {})
            .await
            .expect("seen")
            .into_inner();
        let links = seen.endpoint.expect("an endpoint").links;
        assert!(
            links.iter().any(|link| link.link == "left" && link.up),
            "{links:?}"
        );
        assert_eq!(seen.passed_over.len(), 1, "one entry for each link");
        stop.cancel();
        let _ = speaking.await;
    });
}
