use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::runtime::Handle;
use tonic::Code;
use tonic::transport::Channel;
use tracing::Instrument;
use virtax_machine::{BlockName, VolumeName};
use virtax_program::telemetry::grpc::{GrpcClientService, always_traced, traced_channel};
use virtax_storage::storage_client::StorageClient;
use virtax_storage::{AttachRequest, DetachRequest};

/// The longest a vmm waits for the storage server to answer that it let a
/// volume go: past it the vmm goes on, and its end closes the volume's link.
pub const DETACH_BOUND: Duration = Duration::from_secs(10);

/// The longest a vmm waits for the storage server to answer an attach: past
/// it the attach is unreachable. A pause never waits on an attach, so this
/// bounds only how long a block stays unjoined, and a resume, on a storage
/// server that is wedged.
pub const ATTACH_BOUND: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct Storage {
    client: StorageClient<GrpcClientService<Channel>>,
    vhost: PathBuf,
    runtime: Handle,
    detach_bound: Duration,
    attach_bound: Duration,
}

#[derive(Debug, thiserror::Error)]
pub enum Refused {
    #[error("the storage server has no volume {0}")]
    NoSuchVolume(VolumeName),
    #[error("the storage server cannot serve the volume {volume}: {reason}")]
    CannotServe { volume: VolumeName, reason: String },
    #[error("the storage server does not know this vmm as a caller: {0}")]
    UnknownCaller(String),
    #[error("the storage server cannot attach the volume {volume}: {status}")]
    Unreachable {
        volume: VolumeName,
        status: tonic::Status,
    },
}

pub struct Lease {
    storage: Storage,
    volume: VolumeName,
    socket: PathBuf,
    /// The number the storage server answered this attachment with, which its
    /// detach names; 0 from a storage server of the build before.
    attachment: u64,
}

impl Lease {
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    pub fn volume(&self) -> &VolumeName {
        &self.volume
    }

    /// The number the storage server answered this attachment with: 0 from
    /// one of the build before, whose detach then names no attachment.
    pub fn attachment(&self) -> u64 {
        self.attachment
    }
}

fn wait<F>(runtime: &Handle, future: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    let span = tracing::Span::current();
    std::thread::scope(|scope| {
        scope
            .spawn(|| runtime.block_on(future.instrument(span)))
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

impl Storage {
    pub fn new(blocks: &Path, runtime: Handle) -> Self {
        let vhost = blocks.parent().map_or_else(
            || PathBuf::from("vhost"),
            |directory| directory.join("vhost"),
        );
        let client = {
            let _entered = runtime.enter();
            StorageClient::new(traced_channel(
                virtax_program::unix_channel(blocks),
                virtax_storage::METHODS,
                always_traced,
            ))
        };
        Self {
            client,
            vhost,
            runtime,
            detach_bound: DETACH_BOUND,
            attach_bound: ATTACH_BOUND,
        }
    }

    /// The same storage server, waited on at most `bound` for a detach.
    #[must_use]
    pub fn with_detach_bound(mut self, bound: Duration) -> Self {
        self.detach_bound = bound;
        self
    }

    /// The same storage server, waited on at most `bound` for an attach.
    #[must_use]
    pub fn with_attach_bound(mut self, bound: Duration) -> Self {
        self.attach_bound = bound;
        self
    }

    pub fn attach(&self, volume: &VolumeName, block: &BlockName) -> Result<Lease, Refused> {
        let mut client = self.client.clone();
        let request = AttachRequest {
            volume: volume.to_string(),
            r#as: block.to_string(),
        };
        let bound = self.attach_bound;
        let answered = wait(&self.runtime, async move {
            tokio::time::timeout(bound, client.attach(request)).await
        })
        .unwrap_or_else(|_| {
            Err(tonic::Status::deadline_exceeded(format!(
                "the storage server did not answer within {} ms",
                bound.as_millis()
            )))
        });
        match answered {
            Ok(answer) => {
                let attachment = answer.into_inner().attachment;
                tracing::debug!(%volume, attachment, "attached");
                Ok(Lease {
                    storage: self.clone(),
                    volume: volume.clone(),
                    socket: socket(&self.vhost, volume),
                    attachment,
                })
            }
            Err(status) => Err(match status.code() {
                Code::NotFound => Refused::NoSuchVolume(volume.clone()),
                Code::Unavailable => Refused::CannotServe {
                    volume: volume.clone(),
                    reason: status.message().to_owned(),
                },
                Code::PermissionDenied => Refused::UnknownCaller(status.message().to_owned()),
                _ => Refused::Unreachable {
                    volume: volume.clone(),
                    status,
                },
            }),
        }
    }
}

pub fn socket(vhost: &Path, volume: &VolumeName) -> PathBuf {
    vhost.join(virtax_storage::vhost_socket_name(volume))
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut client = self.storage.client.clone();
        let request = DetachRequest {
            volume: self.volume.to_string(),
            attachment: self.attachment,
        };
        let bound = self.storage.detach_bound;
        let answered = wait(&self.storage.runtime, async move {
            tokio::time::timeout(bound, client.detach(request)).await
        });
        match answered {
            Ok(Ok(answer)) if answer.get_ref().superseded => {
                tracing::info!(volume = %self.volume, attachment = self.attachment, "the storage server had given the volume a later attachment: this one let nothing go");
            }
            Ok(Ok(_)) => {
                tracing::debug!(volume = %self.volume, attachment = self.attachment, "detached")
            }
            Ok(Err(status)) => {
                tracing::warn!(volume = %self.volume, %status, "cannot detach");
            }
            Err(_) => {
                tracing::warn!(volume = %self.volume, bound_ms = bound.as_millis(), "the storage server did not answer the detach in time; the vmm goes on, and its end closes the volume's link");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A storage server that takes the attach and then a detach it never answers.
    struct Hung;

    #[tonic::async_trait]
    impl virtax_storage::storage_server::Storage for Hung {
        async fn attach(
            &self,
            request: tonic::Request<AttachRequest>,
        ) -> Result<tonic::Response<virtax_storage::AttachAnswer>, tonic::Status> {
            Ok(tonic::Response::new(virtax_storage::AttachAnswer {
                attached: request.into_inner().volume,
                attachment: 1,
            }))
        }

        async fn detach(
            &self,
            _request: tonic::Request<DetachRequest>,
        ) -> Result<tonic::Response<virtax_storage::DetachAnswer>, tonic::Status> {
            std::future::pending().await
        }
    }

    /// A storage server that numbers the attachment 42 and keeps what each
    /// detach named, answering it superseded.
    #[derive(Default, Clone)]
    struct Numbering {
        named: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
    }

    #[tonic::async_trait]
    impl virtax_storage::storage_server::Storage for Numbering {
        async fn attach(
            &self,
            request: tonic::Request<AttachRequest>,
        ) -> Result<tonic::Response<virtax_storage::AttachAnswer>, tonic::Status> {
            Ok(tonic::Response::new(virtax_storage::AttachAnswer {
                attached: request.into_inner().volume,
                attachment: 42,
            }))
        }

        async fn detach(
            &self,
            request: tonic::Request<DetachRequest>,
        ) -> Result<tonic::Response<virtax_storage::DetachAnswer>, tonic::Status> {
            let request = request.into_inner();
            self.named
                .lock()
                .expect("not poisoned")
                .push(request.attachment);
            Ok(tonic::Response::new(virtax_storage::DetachAnswer {
                detached: request.volume,
                superseded: true,
            }))
        }
    }

    #[test]
    fn a_lease_lets_go_of_the_attachment_it_was_answered_and_takes_superseded_as_done() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let directory = tempfile::tempdir().expect("a directory");
        let blocks = directory.path().join("blocks.sock");
        let stop = tokio_util::sync::CancellationToken::new();
        let server = Numbering::default();
        runtime.block_on(async {
            let router = tonic::transport::Server::builder().add_service(
                virtax_storage::storage_server::StorageServer::new(server.clone()),
            );
            let (at, stopping) = (blocks.clone(), stop.clone());
            tokio::spawn(async move { virtax_program::serve_unix(router, &at, stopping).await });
            while !blocks.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        let storage = Storage::new(&blocks, runtime.handle().clone());
        let lease = storage
            .attach(&VolumeName::from("v"), &BlockName::from("b"))
            .expect("attached");
        drop(lease);
        assert_eq!(*server.named.lock().expect("not poisoned"), vec![42]);
        stop.cancel();
    }

    #[test]
    fn a_lease_whose_detach_the_storage_server_never_answers_is_let_go_within_the_bound() {
        let (done, said) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            let directory = tempfile::tempdir().expect("a directory");
            let blocks = directory.path().join("blocks.sock");
            let stop = tokio_util::sync::CancellationToken::new();
            runtime.block_on(async {
                let router = tonic::transport::Server::builder()
                    .add_service(virtax_storage::storage_server::StorageServer::new(Hung));
                let (at, stopping) = (blocks.clone(), stop.clone());
                tokio::spawn(
                    async move { virtax_program::serve_unix(router, &at, stopping).await },
                );
                while !blocks.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            });
            let storage = Storage::new(&blocks, runtime.handle().clone())
                .with_detach_bound(Duration::from_millis(500));
            let lease = storage
                .attach(&VolumeName::from("v"), &BlockName::from("b"))
                .expect("attached");
            let began = std::time::Instant::now();
            drop(lease);
            let _ = done.send(began.elapsed());
            stop.cancel();
        });
        let took = said
            .recv_timeout(Duration::from_secs(10))
            .expect("the lease was let go: the vmm waited for good on a detach never answered");
        assert!(
            took < Duration::from_secs(3),
            "letting the lease go took {took:?}"
        );
    }

    /// A storage server that takes an attach and never answers it.
    struct Wedged;

    #[tonic::async_trait]
    impl virtax_storage::storage_server::Storage for Wedged {
        async fn attach(
            &self,
            _request: tonic::Request<AttachRequest>,
        ) -> Result<tonic::Response<virtax_storage::AttachAnswer>, tonic::Status> {
            std::future::pending().await
        }

        async fn detach(
            &self,
            _request: tonic::Request<DetachRequest>,
        ) -> Result<tonic::Response<virtax_storage::DetachAnswer>, tonic::Status> {
            std::future::pending().await
        }
    }

    #[test]
    fn an_attach_the_storage_server_never_answers_is_unreachable_within_the_bound() {
        let (done, said) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            let directory = tempfile::tempdir().expect("a directory");
            let blocks = directory.path().join("blocks.sock");
            let stop = tokio_util::sync::CancellationToken::new();
            runtime.block_on(async {
                let router = tonic::transport::Server::builder()
                    .add_service(virtax_storage::storage_server::StorageServer::new(Wedged));
                let (at, stopping) = (blocks.clone(), stop.clone());
                tokio::spawn(
                    async move { virtax_program::serve_unix(router, &at, stopping).await },
                );
                while !blocks.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            });
            let storage = Storage::new(&blocks, runtime.handle().clone())
                .with_attach_bound(Duration::from_millis(500));
            let began = std::time::Instant::now();
            let refused = storage.attach(&VolumeName::from("v"), &BlockName::from("b"));
            let _ = done.send((
                began.elapsed(),
                matches!(refused, Err(Refused::Unreachable { .. })),
            ));
            stop.cancel();
        });
        let (took, unreachable) = said
            .recv_timeout(Duration::from_secs(10))
            .expect("the attach ended: the vmm waited for good on an attach never answered");
        assert!(unreachable, "an attach never answered is unreachable");
        assert!(took < Duration::from_secs(3), "the attach took {took:?}");
    }

    #[test]
    fn a_volume_is_served_on_a_socket_named_after_the_hash_of_its_name() {
        assert_eq!(
            socket(
                Path::new("/run/virtax/storage/vhost"),
                &VolumeName::from("abc")
            ),
            Path::new("/run/virtax/storage/vhost/ba7816bf8f01cfea414140de5dae2223.sock")
        );
    }
}
