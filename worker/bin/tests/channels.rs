use std::net::SocketAddr;

use tonic::codegen::http::uri::PathAndQuery;
use virtax_cluster::ports;
use virtax_cluster::proto::replica_client::ReplicaClient;
use virtax_cluster::proto::{LearnRequest, RestoreRequest, VoteRequest};
use virtax_program::testing::{Running, loopback, tcp, unimplemented, unix};
use virtax_storage::DetachRequest;
use virtax_storage::storage_client::StorageClient;
use virtax_storage::storage_link_client::StorageLinkClient;

fn keyed<T>(message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        "Bearer a test node key".parse().expect("a header value"),
    );
    request
}

#[derive(Clone, PartialEq, prost::Message)]
struct Start {
    #[prost(string, tag = "1")]
    machine: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Chunked {
    #[prost(message, optional, tag = "1")]
    start: Option<Start>,
}

#[tokio::test]
async fn the_node_starts_answers_what_it_does_not_do_yet_unimplemented_reaches_no_machine_it_lacks_and_stops()
 {
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let config = directory.path().join("worker.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "127.0.0.1" }}]
            kek = "a test kek"
            node_key = "a test node key"

            [own]
            name = "worker-0"
            at = "{address}"
            listen = "{address}"
            spare = 0
            "#
        ),
    )
    .unwrap();
    let link = directory.path().join("link.sock");
    let vmms = directory.path().join("vmm");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-worker"),
        &[
            "--config",
            config.to_str().unwrap(),
            "--link",
            link.to_str().unwrap(),
            "--vmms",
            vmms.to_str().unwrap(),
            "--record",
            directory.path().join("record.json").to_str().unwrap(),
            "--control",
            directory.path().join("control.sock").to_str().unwrap(),
            "--held",
            directory.path().join("held.json").to_str().unwrap(),
        ],
    );

    let mut replica = ReplicaClient::new(
        tcp(
            &mut running,
            SocketAddr::new(address.into(), ports::REPLICA),
        )
        .await,
    );
    unimplemented(replica.learn(LearnRequest::default()).await);
    unimplemented(replica.restore(RestoreRequest::default()).await);
    unimplemented(replica.vote(VoteRequest::default()).await);

    let peers = tcp(
        &mut running,
        SocketAddr::new(address.into(), ports::WORKERS),
    )
    .await;
    let mut grpc = tonic::client::Grpc::new(peers);
    grpc.ready().await.unwrap();
    let answer: Result<tonic::Response<()>, _> = grpc
        .unary(
            keyed(()),
            PathAndQuery::from_static("/virtax.worker.Workers/Receive"),
            tonic_prost::ProstCodec::default(),
        )
        .await;
    unimplemented(answer);

    let peers = tcp(
        &mut running,
        SocketAddr::new(address.into(), ports::WORKERS),
    )
    .await;
    let mut grpc = tonic::client::Grpc::new(peers);
    grpc.ready().await.unwrap();
    let opening = Chunked {
        start: Some(Start {
            machine: "nothing".to_owned(),
        }),
    };
    let refused = grpc
        .streaming::<_, Chunked, Chunked, _>(
            keyed(tokio_stream::iter([opening.clone()])),
            PathAndQuery::from_static("/virtax.worker.Reach/Console"),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound);
    grpc.ready().await.unwrap();
    let unproven = grpc
        .streaming::<_, Chunked, Chunked, _>(
            tonic::Request::new(tokio_stream::iter([opening])),
            PathAndQuery::from_static("/virtax.worker.Reach/Console"),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(unproven.code(), tonic::Code::PermissionDenied);

    drop((replica, grpc));
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn the_storage_server_starts_with_its_configuration_answers_and_stops() {
    let directory = tempfile::tempdir().unwrap();
    // The storage server never makes its local store: the install does.
    std::fs::create_dir_all(directory.path().join("local")).unwrap();
    let blocks = directory.path().join("blocks.sock");
    let link = directory.path().join("link.sock");
    let config = directory.path().join("storage.toml");
    std::fs::write(
        &config,
        format!(
            "node = \"worker-0\"\nlocal = \"{}\"\n",
            directory.path().join("local").display()
        ),
    )
    .unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-worker"),
        &[
            "storage",
            "--config",
            config.to_str().unwrap(),
            "--blocks",
            blocks.to_str().unwrap(),
            "--link",
            link.to_str().unwrap(),
        ],
    );

    let mut storage = StorageClient::new(unix(&mut running, &blocks).await);
    let refused = storage
        .detach(DetachRequest {
            volume: "nothing".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound);

    let mut link_client = StorageLinkClient::new(unix(&mut running, &link).await);
    let talk = link_client.talk(tokio_stream::empty()).await.unwrap();

    drop((storage, link_client, talk));
    assert!(running.stop().await.success());
    assert!(!blocks.exists() && !link.exists());
}
