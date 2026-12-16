//! Adapt the native Inside streams to the existing VMM's vsock proxy.
use super::{Answer, Local, inside as api, run, status};
use crate::vmm;
use prost::Message;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};
use virtax_init_proto::init;
use virtax_vmm::CallRequest;

fn typed(t: api::Typed) -> init::Typed {
    use api::typed::Typed as In;
    use init::typed::Typed as Out;
    init::Typed {
        typed: t.typed.map(|t| match t {
            In::Bytes(bytes) => Out::Chunk(init::Chunk { bytes }),
            In::Resize(s) => Out::Resize(init::Resize {
                columns: s.columns,
                rows: s.rows,
            }),
            In::Signal(s) => Out::Signal(s),
            In::End(b) => Out::End(b),
        }),
    }
}

impl Local {
    pub(super) async fn pipe<T>(
        &self,
        id: String,
        requests: impl Stream<Item = CallRequest> + Send + 'static,
    ) -> Answer<BoxStream<T>>
    where
        T: Message + Default + 'static,
    {
        let socket = self.0.store.socket(&id).map_err(status)?;
        if run::phase(&socket).await.map_err(status)? != "running" {
            return Err(Status::failed_precondition("machine is not running"));
        }
        let replies = vmm::orders(&socket).call(requests).await?.into_inner();
        // Written, Line and Chunk have the same wire format in the guest
        // and control protocols. The VMM strips the gRPC frame header.
        let output = replies.map(|part| {
            T::decode(part?.bytes.as_slice()).map_err(|e| Status::internal(e.to_string()))
        });
        Ok(Response::new(Box::pin(output)))
    }
}

#[tonic::async_trait]
impl api::inside_server::Inside for Local {
    async fn exec(
        &self,
        req: Request<Streaming<api::ExecRequest>>,
    ) -> Answer<BoxStream<api::Written>> {
        use api::exec_request::Request as Part;
        let mut stream = req.into_inner();
        let Some(Part::Start(start)) = stream.message().await?.and_then(|r| r.request) else {
            return Err(Status::invalid_argument("missing command start"));
        };
        let e = start
            .exec
            .ok_or_else(|| Status::invalid_argument("missing command"))?;
        let first = init::ExecRequest {
            command: e.command,
            cwd: e.cwd,
            env: e.env,
            user: e.user,
            terminal: e.terminal.map(|s| init::Terminal {
                columns: s.columns,
                rows: s.rows,
            }),
            timeout: e.timeout.map(|t| t as f64),
            keep: e.keep,
            name: e.r#as,
            typed: None,
        };
        let rest = stream.map_while(|r| match r.ok()?.request? {
            Part::Typed(t) => Some(run::call(
                "Exec",
                init::ExecRequest {
                    typed: Some(typed(t)),
                    ..Default::default()
                },
            )),
            _ => None,
        });
        self.pipe(
            start.machine,
            tokio_stream::once(run::call("Exec", first)).chain(rest),
        )
        .await
    }
    async fn join(
        &self,
        req: Request<Streaming<api::JoinRequest>>,
    ) -> Answer<BoxStream<api::Written>> {
        use api::join_request::Request as Part;
        let mut stream = req.into_inner();
        let Some(Part::Start(start)) = stream.message().await?.and_then(|r| r.request) else {
            return Err(Status::invalid_argument("missing join start"));
        };
        let first = init::JoinRequest {
            exec: start.exec,
            typed: None,
        };
        let rest = stream.map_while(|r| match r.ok()?.request? {
            Part::Typed(t) => Some(run::call(
                "Join",
                init::JoinRequest {
                    typed: Some(typed(t)),
                    ..Default::default()
                },
            )),
            _ => None,
        });
        self.pipe(
            start.machine,
            tokio_stream::once(run::call("Join", first)).chain(rest),
        )
        .await
    }
    async fn logs(&self, req: Request<api::LogsRequest>) -> Answer<BoxStream<api::Line>> {
        let q = req.into_inner();
        self.pipe(
            q.machine,
            tokio_stream::once(run::call(
                "Logs",
                init::LogsRequest {
                    tail: q.tail.map(u64::from),
                    follow: q.follow,
                },
            )),
        )
        .await
    }
    async fn tunnel(
        &self,
        req: Request<Streaming<api::TunnelRequest>>,
    ) -> Answer<BoxStream<api::Chunk>> {
        use api::{tunnel_request::Request as Part, tunnel_start::To};
        let mut stream = req.into_inner();
        let Some(Part::Start(start)) = stream.message().await?.and_then(|r| r.request) else {
            return Err(Status::invalid_argument("missing tunnel start"));
        };
        let at = match start.to {
            Some(To::Port(p)) => init::place::At::Port(init::Port {
                port: p.port,
                address: p.address,
            }),
            Some(To::Socket(path)) => init::place::At::Socket(path),
            None => return Err(Status::invalid_argument("missing guest destination")),
        };
        let first = init::TunnelRequest {
            to: Some(init::Place { at: Some(at) }),
            ..Default::default()
        };
        let rest = stream.map_while(|r| match r.ok()?.request? {
            Part::Chunk(c) => Some(run::call(
                "Tunnel",
                init::TunnelRequest {
                    sent: Some(init::Chunk { bytes: c.bytes }),
                    ..Default::default()
                },
            )),
            _ => None,
        });
        self.pipe(
            start.machine,
            tokio_stream::once(run::call("Tunnel", first)).chain(rest),
        )
        .await
    }
}
