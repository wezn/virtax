//! Whether the storage server keeps logs is its word on the link it said it
//! on, and not on the next.

use std::sync::Arc;

use virtax_storage::storage_link_server::{StorageLink, StorageLinkServer};

use super::*;
use crate::cluster::Local;
use crate::state::State;

/// A storage server that says it keeps logs on its first conversation, ends
/// it when `end_first` is told, and on every one after says nothing, as one
/// rolled back to a build before KeepLog that has not said its sizes yet.
struct SaysOnce {
    conversations: Arc<std::sync::atomic::AtomicU64>,
    end_first: Arc<tokio::sync::Notify>,
    stop: tokio_util::sync::CancellationToken,
}

#[tonic::async_trait]
impl StorageLink for SaysOnce {
    async fn talk(
        &self,
        _request: tonic::Request<tonic::Streaming<wire::TalkRequest>>,
    ) -> Result<tonic::Response<tonic::codegen::BoxStream<wire::TalkAnswer>>, tonic::Status> {
        let (to_worker, for_worker) = mpsc::channel(8);
        let first = self
            .conversations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0;
        if first {
            to_worker
                .send(Ok(wire::TalkAnswer {
                    said: Some(wire::talk_answer::Said::Told(wire::Told {
                        told: Some(wire::told::Told::Sizes(wire::TellSizes {
                            pools: Vec::new(),
                            keeps_logs: true,
                            ..Default::default()
                        })),
                    })),
                }))
                .await
                .expect("the worker listens");
        }
        let (end_first, stop) = (self.end_first.clone(), self.stop.clone());
        tokio::spawn(async move {
            let _keep = to_worker;
            if first {
                tokio::select! {
                    () = end_first.notified() => {}
                    () = stop.cancelled() => {}
                }
            } else {
                stop.cancelled().await;
            }
        });
        Ok(tonic::Response::new(Box::pin(ReceiverStream::new(
            for_worker,
        ))))
    }
}

async fn comes_to(heard: &Hearing, keeps_logs: bool) {
    let mut changes = heard.changes();
    tokio::time::timeout(Duration::from_secs(10), async {
        while heard.read(|heard| heard.keeps_logs) != keeps_logs {
            changes.changed().await.expect("the link runs");
        }
    })
    .await
    .unwrap_or_else(|_| panic!("keeps_logs never came to {keeps_logs}"));
}

/// A storage server that said it keeps logs, then started again as a build
/// before KeepLog, is taken to keep none from the moment the new conversation
/// starts, before it says its sizes (last of all it says on a new link): a
/// KeepLog sent in that window would be refused as an order of no kind,
/// taken for a release it does not know.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_conversation_with_the_storage_server_forgets_that_it_keeps_logs() {
    let directory = tempfile::tempdir().unwrap();
    let at = directory.path().join("storage.sock");
    let conversations = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let end_first = Arc::new(tokio::sync::Notify::new());
    let stop = tokio_util::sync::CancellationToken::new();
    let server = SaysOnce {
        conversations: conversations.clone(),
        end_first: end_first.clone(),
        stop: stop.clone(),
    };
    let (serving_at, serving) = (at.clone(), stop.clone());
    tokio::spawn(async move {
        virtax_program::serve_unix(
            tonic::transport::Server::builder().add_service(StorageLinkServer::new(server)),
            &serving_at,
            serving,
        )
        .await
    });
    let local = Local::open(
        "worker-0".into(),
        directory.path().join("record.json"),
        || State::new(64 << 20, Vec::new()),
    )
    .unwrap();
    let link = Link::open(at, Arc::new(local));
    comes_to(&link.heard, true).await;
    end_first.notify_one();
    comes_to(&link.heard, false).await;
    assert!(
        conversations.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "forgotten as a new conversation started"
    );
    stop.cancel();
}
