import { useEffect, useRef, useState } from "react";
import { Terminal, type Session } from "@/ui/terminal";
import { token } from "./api";

export default function Shell({ machine }: { machine: string }) {
  const [session, setSession] = useState<Session>({ state: "connecting" });
  const [attempt, retry] = useState(0);
  const channel = useRef<WebSocket | null>(null);
  useEffect(() => {
    let connected = true;
    const ws = new WebSocket(`ws://${location.host}/shell/${machine}`);
    channel.current = ws;
    ws.binaryType = "arraybuffer";
    let how = "Disconnected";
    let written: Uint8Array[] = [];
    let count = 0;
    ws.onopen = () => {
      if (!connected) return;
      ws.send(token());
      setSession({ state: "open", written });
    };
    ws.onmessage = (event) => {
      if (!connected) return;
      if (typeof event.data === "string") {
        how = event.data;
        return;
      }
      count += event.data.byteLength;
      // The shared terminal keeps a history for reconnects and repainting.
      if (count > 8 * 1024 * 1024 || written.length >= 16000) {
        how = "Session output limit reached";
        ws.close();
        return;
      }
      written = written.concat(new Uint8Array(event.data));
      setSession({ state: "open", written });
    };
    ws.onclose = () => {
      if (connected) setSession({ state: "ended", written, how });
    };
    return () => {
      connected = false;
      ws.close();
      channel.current = null;
    };
  }, [machine, attempt]);
  function send(data: string | Uint8Array) {
    const ws = channel.current;
    if (ws?.readyState === WebSocket.OPEN) ws.send(data);
  }
  return (
    <div className="shell-wrapper">
      <Terminal
        session={session}
        type={send}
        resize={(size) => send(JSON.stringify(size))}
        againLabel="Reconnect"
        again={() => {
          setSession({ state: "connecting" });
          retry((a) => a + 1);
        }}
      />
    </div>
  );
}
