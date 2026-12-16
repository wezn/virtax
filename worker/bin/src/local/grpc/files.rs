//! File operations run in the guest through Virtax Files, so a guest path
//! never becomes a path on the host.
use super::{Answer, Local};
use prost::Message;
use tokio_stream::{Stream, StreamExt, once};
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};
use virtax_control_api::fs as api;
use virtax_init_proto::files;
use virtax_vmm::{CallRequest, Characters};

fn call(name: &str, message: impl Message) -> CallRequest {
    CallRequest {
        method: format!("/virtax.files.Files/{name}"),
        said: Some(Characters {
            bytes: message.encode_to_vec(),
        }),
    }
}
impl Local {
    async fn one<T: Message + Default + 'static>(
        &self,
        machine: String,
        requests: impl Stream<Item = CallRequest> + Send + 'static,
    ) -> Answer<T> {
        let mut replies = self.pipe::<T>(machine, requests).await?.into_inner();
        let value = replies
            .next()
            .await
            .ok_or_else(|| Status::internal("missing guest reply"))??;
        if replies.next().await.transpose()?.is_some() {
            return Err(Status::internal("expected one guest reply"));
        }
        Ok(Response::new(value))
    }
}

#[tonic::async_trait]
impl api::fs_server::Fs for Local {
    async fn list(&self, req: Request<api::ListRequest>) -> Answer<BoxStream<api::Entry>> {
        let q = req.into_inner();
        self.pipe(
            q.machine,
            once(call(
                "List",
                files::ListRequest {
                    path: q.path,
                    user: q.user,
                },
            )),
        )
        .await
    }
    async fn stat(&self, req: Request<api::StatRequest>) -> Answer<api::Entry> {
        let q = req.into_inner();
        self.one(
            q.machine,
            once(call(
                "Stat",
                files::StatRequest {
                    path: q.path,
                    user: q.user,
                },
            )),
        )
        .await
    }
    async fn mkdir(&self, req: Request<api::MkdirRequest>) -> Answer<api::Entry> {
        let q = req.into_inner();
        self.one(
            q.machine,
            once(call(
                "Mkdir",
                files::MkdirRequest {
                    path: q.path,
                    user: q.user,
                    mode: q.mode,
                },
            )),
        )
        .await
    }
    async fn realpath(&self, req: Request<api::RealpathRequest>) -> Answer<api::RealpathAnswer> {
        let q = req.into_inner();
        self.one(
            q.machine,
            once(call(
                "Realpath",
                files::RealpathRequest {
                    path: q.path,
                    user: q.user,
                },
            )),
        )
        .await
    }
    async fn remove(&self, req: Request<api::RemoveRequest>) -> Answer<api::RemoveAnswer> {
        let q = req.into_inner();
        self.one(
            q.machine,
            once(call(
                "Remove",
                files::RemoveRequest {
                    path: q.path,
                    user: q.user,
                    recursive: q.recursive,
                },
            )),
        )
        .await
    }
    async fn rename(&self, req: Request<api::RenameRequest>) -> Answer<api::Entry> {
        let q = req.into_inner();
        self.one(
            q.machine,
            once(call(
                "Rename",
                files::RenameRequest {
                    from: q.from,
                    to: q.to,
                    user: q.user,
                    overwrite: q.overwrite,
                },
            )),
        )
        .await
    }
    async fn read(&self, req: Request<api::ReadRequest>) -> Answer<BoxStream<api::Read>> {
        use api::read::Read as Out;
        use files::read::Read as In;
        let q = req.into_inner();
        let message = files::ReadRequest {
            path: q.path,
            user: q.user,
            offset: q.offset,
            length: q.length,
        };
        let replies = self
            .pipe::<files::Read>(q.machine, once(call("Read", message)))
            .await?
            .into_inner();
        let output = replies.map(|reply| {
            let part = match reply?.read {
                Some(In::Entry(e)) => Out::Entry(
                    api::Entry::decode(e.encode_to_vec().as_slice())
                        .map_err(|e| Status::internal(e.to_string()))?,
                ),
                Some(In::Chunk(c)) => Out::Bytes(c.bytes),
                Some(In::End(end)) => Out::End(api::End { sent: end.sent }),
                None => return Err(Status::internal("empty file response")),
            };
            Ok(api::Read { read: Some(part) })
        });
        Ok(Response::new(Box::pin(output)))
    }
    async fn write(&self, req: Request<Streaming<api::WriteRequest>>) -> Answer<api::Entry> {
        use api::write_request::Request as Part;
        let mut stream = req.into_inner();
        let Some(Part::Start(q)) = stream.message().await?.and_then(|m| m.request) else {
            return Err(Status::invalid_argument("missing file start"));
        };
        let first = files::WriteRequest {
            path: q.path,
            user: q.user,
            mode: q.mode,
            size: q.size,
            bytes: None,
        };
        let rest = stream.map_while(|frame| match frame.ok()?.request? {
            Part::Chunk(c) => Some(call(
                "Write",
                files::WriteRequest {
                    bytes: Some(files::Chunk { bytes: c.bytes }),
                    ..Default::default()
                },
            )),
            _ => None,
        });
        self.one(q.machine, once(call("Write", first)).chain(rest))
            .await
    }
}
