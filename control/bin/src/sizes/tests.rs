use super::*;

/// A control node of its own, alone in its cluster.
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

#[tokio::test(flavor = "multi_thread")]
async fn the_line_is_made_of_the_node_s_own_figures() {
    let keep = tempfile::tempdir().expect("a directory");
    let cluster = control_node(keep.path()).await;
    let network = virtax_cluster::proto::Change {
        change: Some(virtax_cluster::proto::change::Change::CreateNetwork(
            virtax_cluster::proto::CreateNetwork {
                id: String::from("net_1"),
                ..Default::default()
            },
        )),
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while cluster.proposer().propose(network.clone()).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a network is made");
    let api = Api::new(cluster);
    let sizes = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let sizes = Sizes::now(&api);
            if sizes.figures.rows_store.is_some() && sizes.figures.rows > 0 {
                return sizes;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never kept: {:?}", Sizes::now(&api)));
    let state = api.cluster.repository().merged();
    assert_eq!(
        sizes.figures.rows,
        u64::try_from(state.rows()).expect("few")
    );
    assert_eq!(
        sizes.figures.bytes,
        u64::try_from(state.encode().len()).expect("small"),
        "the state's size is what it writes"
    );
    assert!(sizes.figures.versions > 0, "{sizes:?}");
    let log = sizes.figures.log.expect("the node keeps a log");
    assert!(
        log.journal > 0,
        "the log has journaled its entries: {log:?}"
    );
    assert_eq!(sizes.events, u64::try_from(api.events.kept()).expect("few"));
    let allocated = sizes.allocated.expect("a build on glibc");
    assert!(allocated.in_arenas > 0, "{allocated:?}");
    sizes.say();
}
