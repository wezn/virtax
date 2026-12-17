use std::time::Duration;

use anyhow::{Context, bail};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax_cluster::ports;

use crate::proto::reach_client::ReachClient;
use crate::proto::{Chunk, ConsoleRequest, ConsoleStart, console_request};

/// Only the shell's output contains the complete markers. A terminal may
/// wrap the command it echoes anywhere, or have echo disabled altogether.
struct Command {
    input: String,
    begin: String,
    end: String,
}

impl Command {
    fn new(command: &str, id: u64) -> Self {
        let tag = format!("virtax-{id:016x}");
        Self {
            input: format!("printf '{tag}-%s' begin; {command}; printf '{tag}-%s\\n' end\n"),
            begin: format!("{tag}-begin"),
            end: format!("{tag}-end"),
        }
    }

    fn read(&self, seen: &mut Vec<u8>, chunk: &[u8]) -> Option<Vec<String>> {
        // Both a marker and a UTF-8 character may straddle two chunks.
        let from = seen.len().saturating_sub(self.end.len() - 1);
        seen.extend_from_slice(chunk);
        if !seen[from..]
            .windows(self.end.len())
            .any(|w| w == self.end.as_bytes())
        {
            return None;
        }
        let text = String::from_utf8_lossy(seen);
        let (_, output) = text.split_once(&self.begin)?;
        let (output, _) = output.split_once(&self.end)?;
        Some(output.lines().map(str::to_owned).collect())
    }
}

pub async fn typed(
    at: &str,
    proof: virtax_cluster::proof::Carry,
    machine: &str,
    command: &str,
    patience: Duration,
) -> anyhow::Result<Vec<String>> {
    let channel = virtax_program::tcp_channel(at, ports::WORKERS)?;
    let mut reach = ReachClient::with_interceptor(channel, proof);
    let (typing, typed) = mpsc::channel(4);
    let request = |request| ConsoleRequest {
        request: Some(request),
    };
    typing
        .send(request(console_request::Request::Start(ConsoleStart {
            machine: machine.to_owned(),
        })))
        .await?;
    let mut written = reach
        .console(ReceiverStream::new(typed))
        .await
        .context("the worker does not open the machine's console")?
        .into_inner();
    let id = getrandom::u64().map_err(|e| anyhow::anyhow!("{e}"))?;
    let framed = Command::new(command, id);
    typing
        .send(request(console_request::Request::Chunk(Chunk {
            bytes: framed.input.as_bytes().to_vec(),
        })))
        .await?;
    let mut seen = Vec::new();
    let reading = async {
        while let Some(chunk) = written.message().await? {
            if let Some(lines) = framed.read(&mut seen, &chunk.bytes) {
                return anyhow::Ok(lines);
            }
        }
        bail!("the console ended before the command was done")
    };
    let read = tokio::time::timeout(patience, reading).await;
    if !matches!(read, Ok(Ok(_))) {
        let tail: String = String::from_utf8_lossy(&seen)
            .chars()
            .rev()
            .take(600)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        tracing::warn!(%machine, seen = %tail.escape_debug(), "what the console wrote");
    }
    drop(typing);
    read.with_context(|| format!("{machine} did not finish {command:?} in {patience:?}"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wrapped_echo_is_not_part_of_the_reply() {
        let command = Command::new("uname -m; echo 'virtax-worker-typed-42'", 7);
        let mut seen = Vec::new();
        for part in command.input.as_bytes().chunks(20) {
            assert_eq!(command.read(&mut seen, part), None);
            assert_eq!(command.read(&mut seen, b"\r\r\n"), None);
        }
        let reply = format!(
            "{}aarch64\r\nvirtax-worker-typed-42\r\n{}\r\n# ",
            command.begin, command.end
        );
        assert_eq!(
            command.read(&mut seen, reply.as_bytes()).unwrap(),
            ["aarch64", "virtax-worker-typed-42"]
        );
    }

    #[test]
    fn no_echo_and_one_byte_at_a_time_preserve_the_last_line() {
        let command = Command::new("printf 'café'", 9);
        let reply = format!("{}café{}", command.begin, command.end);
        let (last, rest) = reply.as_bytes().split_last().unwrap();
        let mut seen = Vec::new();
        for byte in rest {
            assert_eq!(command.read(&mut seen, std::slice::from_ref(byte)), None);
        }
        assert_eq!(command.read(&mut seen, &[*last]).unwrap(), ["café"]);
    }
}
