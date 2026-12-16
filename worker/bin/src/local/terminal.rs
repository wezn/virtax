//! An interactive guest PTY. The access token travels in the first frame,
//! never in a request URL, protocol name, browser history, or server log.
use super::{Service, catalog::name, run};
use crate::vmm;
use anyhow::{Context, Result, bail, ensure};
use axum::{
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use prost::Message as _;
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};
use tokio_stream::wrappers::ReceiverStream;
use virtax_init_proto::init::{self, typed::Typed, written::Written};

pub(super) async fn upgrade(
    State(service): State<Arc<Service>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let origin = headers.get(header::ORIGIN).and_then(|s| s.to_str().ok());
    let host = headers.get(header::HOST).and_then(|s| s.to_str().ok());
    if name(&id).is_err()
        || !matches!((origin, host), (Some(o), Some(h)) if o == format!("http://{h}") && (h.starts_with("127.0.0.1:") || h.starts_with("localhost:")))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    ws.max_message_size(128 * 1024)
        .on_upgrade(move |mut ws| async move {
            if let Err(error) = shell(&service, &id, &mut ws).await {
                let _ = ws.send(Message::Text(format!("{error:#}").into())).await;
            }
            let _ = ws.send(Message::Close(None)).await;
        })
}

#[derive(Deserialize)]
struct Size {
    columns: u32,
    rows: u32,
}
impl Size {
    fn parse(json: &str) -> Result<Self> {
        let s: Self = serde_json::from_str(json)?;
        ensure!(
            (1..=1000).contains(&s.columns) && (1..=1000).contains(&s.rows),
            "invalid terminal dimensions"
        );
        Ok(s)
    }
}

async fn shell(service: &Service, id: &str, ws: &mut WebSocket) -> Result<()> {
    let first = timeout(Duration::from_secs(5), ws.recv())
        .await?
        .context("disconnected")??;
    ensure!(
        matches!(first,Message::Text(ref v) if v.as_str() == service.token),
        "access denied"
    );
    let socket = service.store.socket(id)?;
    ensure!(
        run::phase(&socket).await? == "running",
        "machine is not running"
    );
    let (tx, rx) = mpsc::channel(16);
    let first = init::ExecRequest {
        command: vec!["/bin/sh".into(), "-i".into()],
        env: [("TERM".to_owned(), "xterm-256color".to_owned())].into(),
        terminal: Some(init::Terminal {
            columns: 80,
            rows: 24,
        }),
        ..Default::default()
    };
    tx.send(run::call("Exec", first)).await?;
    let mut stream = timeout(
        Duration::from_secs(8),
        vmm::orders(&socket).call(ReceiverStream::new(rx)),
    )
    .await??
    .into_inner();
    loop {
        tokio::select! {
            frame = ws.recv() => {
                let typed = match frame.transpose()? {
                    Some(Message::Binary(chunk)) => Typed::Chunk(init::Chunk { bytes: chunk.to_vec() }),
                    Some(Message::Text(json)) => {
                        let size = Size::parse(&json)?;
                        Typed::Resize(init::Resize {columns:size.columns, rows:size.rows})
                    }
                    Some(Message::Close(_)) | None => return Ok(()),
                    _ => continue,
                };
                let next = init::ExecRequest {typed:Some(init::Typed {typed:Some(typed)}),..Default::default()};
                timeout(Duration::from_secs(5),tx.send(run::call("Exec",next))).await??;
            }
            answer = stream.message() => {
                let Some(chunk) = answer? else { return Ok(()); };
                match init::Written::decode(&chunk.bytes[..])?.written {
                    Some(Written::Output(bytes) | Written::Errors(bytes)) => {
                        timeout(Duration::from_secs(10),ws.send(Message::Binary(bytes.into()))).await??;
                    }
                    Some(Written::Exited(_)) => return Ok(()),
                    _ => bail!("unexpected guest terminal response"),
                }
            }
        }
    }
}
