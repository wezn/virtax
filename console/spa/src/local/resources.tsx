import { lazy, Suspense, useEffect, useState, type ReactNode } from "react";
import {
  ArrowUpRight,
  Camera,
  Check,
  ChevronRight,
  Copy,
  Cpu,
  FileText,
  GitFork,
  HardDrive,
  Layers3,
  LoaderCircle,
  Network as NetIcon,
  Pause,
  Play,
  Power,
  RefreshCw,
  Server,
  SquareTerminal,
  Trash2,
} from "lucide-react";
import {
  api,
  architecture,
  bytes,
  gpuTest,
  imageName,
  memory,
  single,
  when,
  type Exited,
  type Inventory,
  type Item,
  type Kind,
  type Logs,
  type Machine,
  type Network,
} from "./api";
import type { Change, Edit } from "./editor";

const Shell = lazy(() => import("./shell"));
export const icons = { machines: Server, disks: HardDrive, networks: NetIcon, points: Camera };
type Visit = (kind: Kind, name?: string) => void;

function Phase({ phase }: { phase: string }) {
  return <span className={`phase ${phase}`}>{phase}</span>;
}

function internetStatus(network: Network | undefined) {
  if (!network?.internet) return "Isolated";
  return network.info?.internet === false ? "Unavailable" : "Outbound IPv4";
}

function Row({ item, data }: { item: Item; data: Inventory }) {
  if ("phase" in item)
    return (
      <>
        <td>
          <Phase phase={item.phase} />
        </td>
        <td>{imageName(item.image.reference)}</td>
        <td>
          {item.cpus} vCPU{item.cpus > 1 && "s"} · {memory(item.memory_mib)}
        </td>
        <td>
          <code>{item.address}</code>
        </td>
      </>
    );
  if ("size_mib" in item)
    return (
      <>
        <td>{item.image ? "Boot" : "Data"}</td>
        <td>{item.machine ?? "Unattached"}</td>
        <td>{memory(item.size_mib)}</td>
        <td>{bytes(item.allocated)}</td>
      </>
    );
  if ("cidr" in item)
    return (
      <>
        <td>
          <code>{item.cidr}</code>
        </td>
        <td>
          <code>{item.gateway}</code>
        </td>
        <td>{data.machines.filter((m) => m.network === item.name).length} / 16</td>
        <td>{internetStatus(item)}</td>
        <td>{item.gpu ? "Enabled" : "Off"}</td>
      </>
    );
  return (
    <>
      <td>{item.source}</td>
      <td>{when(item.created)}</td>
      <td>{memory(item.memory_mib)}</td>
      <td>{bytes(item.allocated)}</td>
    </>
  );
}

export function Table({
  kind,
  rows,
  data,
  active,
  visit,
}: {
  kind: Kind;
  rows: Item[];
  data: Inventory;
  active?: string;
  visit: Visit;
}) {
  const Icon = icons[kind];
  const columns = {
    machines: ["State", "Image", "Resources", "Private IP"],
    disks: ["Type", "Machine", "Capacity", "Allocated"],
    networks: ["Subnet", "Gateway", "Machines", "Internet", "CUDA"],
    points: ["Source", "Created", "RAM", "Allocated"],
  }[kind];
  return (
    <div className="vx-table">
      <table aria-label={single[kind] + " list"}>
        <thead>
          <tr>
            <th>Name</th>
            {columns.map((c) => (
              <th key={c}>{c}</th>
            ))}
            <th aria-label="Details" />
          </tr>
        </thead>
        <tbody>
          {rows.map((item) => (
            <tr
              key={item.name}
              className={item.name === active ? "current" : ""}
              onClick={() => visit(kind, item.name)}
            >
              <td>
                <button type="button" aria-current={active === item.name}>
                  <Icon />
                  {item.name}
                </button>
              </td>
              <Row item={item} data={data} />
              <td>
                <ChevronRight size={14} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Facts({ entries }: { entries: [string, ReactNode][] }) {
  return (
    <dl className="vx-facts">
      {entries.map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{value ?? "—"}</dd>
        </div>
      ))}
    </dl>
  );
}
function Link({ kind, name, visit }: { kind: Kind; name: string; visit: Visit }) {
  return (
    <button className="vx-link" onClick={() => visit(kind, name)}>
      {name}
      <ArrowUpRight size={13} />
    </button>
  );
}
function CopyValue({ value }: { value: string }) {
  const [ok, set] = useState(false);
  return (
    <span className="copy-value">
      <code>{value}</code>
      <button
        type="button"
        className="vx-btn icon-btn subtle"
        title="Copy to clipboard"
        aria-label={`Copy ${value}`}
        onClick={() => {
          void navigator.clipboard.writeText(value).then(() => {
            set(true);
            setTimeout(() => set(false), 1500);
          });
        }}
      >
        {ok ? <Check /> : <Copy />}
      </button>
    </span>
  );
}
function LogsView({ machine }: { machine: string }) {
  const [attempt, refresh] = useState(0);
  const [output, write] = useState("Loading logs…");
  useEffect(() => {
    let keep = true;
    api<Logs>(`machines/${machine}/logs`)
      .then(({ lines }) => {
        if (keep)
          write(
            lines
              .map(
                (line) =>
                  `${new Date(line.at * 1000).toLocaleTimeString()}  ${line.stream ? "stderr" : "stdout"}  ${line.text}`,
              )
              .join("\n") || "The main process has not written any logs.",
          );
      })
      .catch((e) => {
        if (keep) write(e.message);
      });
    return () => {
      keep = false;
    };
  }, [attempt, machine]);
  return (
    <div className="pane">
      <div className="vx-between">
        <h3>Latest 100 lines</h3>
        <button className="vx-btn" onClick={() => refresh((a) => a + 1)}>
          <RefreshCw />
          Refresh
        </button>
      </div>
      <pre className="vx-output">{output}</pre>
    </div>
  );
}
function Gpu({ machine }: { machine: Machine }) {
  const [answer, write] = useState("");
  const [pending, set] = useState(false);
  async function test() {
    set(true);
    try {
      const out = await api<Exited>(`machines/${machine.name}/exec`, { command: ["/bin/sh", "-c", gpuTest] });
      if (out.code !== 0) throw new Error(out.stderr || "The test needs /bin/sh and wget in the guest.");
      const result = JSON.parse(out.stdout);
      if (JSON.stringify(result.result) !== "[[19,22],[43,50]]") throw new Error("The result did not match.");
      write(`${result.device} · ${result.backend}\n[[1, 2], [3, 4]] × [[5, 6], [7, 8]] = [[19, 22], [43, 50]]`);
    } catch (e) {
      write((e as Error).message);
    } finally {
      set(false);
    }
  }
  return (
    <div className="pane">
      <div className="vx-between">
        <h3>CUDA bridge</h3>
        <button className="vx-btn primary" disabled={pending} onClick={test}>
          {pending ? <LoaderCircle className="animate-spin" /> : <Play />}Test GPU
        </button>
      </div>
      <p className="hint">
        This guest can ask the host GPU to multiply two matrices. The bridge uses cuBLAS and accepts up to 256 rows and
        columns. The GPU stays attached to the host.
      </p>
      <pre className="vx-output">{gpuTest}</pre>
      {answer && (
        <pre aria-live="polite" className="vx-output">
          {answer}
        </pre>
      )}
    </div>
  );
}

function MachineInfo({ item: m, data, visit }: { item: Machine; data: Inventory; visit: Visit }) {
  const [tab, select] = useState("Overview");
  const network = data.networks.find((n) => n.name === m.network);
  const gpu = network?.gpu;
  const running = m.phase === "running";
  const active = running ? tab : "Overview";
  const tabs = [
    { name: "Overview", Icon: Layers3 },
    { name: "Shell", Icon: SquareTerminal },
    { name: "Logs", Icon: FileText },
    ...(gpu ? [{ name: "GPU", Icon: Cpu }] : []),
  ];
  const snapshots = data.points.filter((p) => p.source === m.name);
  return (
    <>
      <div className="vx-tabs">
        {tabs.map(({ name, Icon }) => (
          <button
            key={name}
            disabled={!running && name !== "Overview"}
            aria-pressed={name === active}
            onClick={() => select(name)}
          >
            <Icon />
            {name}
          </button>
        ))}
      </div>
      {active === "Overview" && (
        <>
          <div className="facts-grid">
            <section>
              <h3>
                <Cpu />
                Compute
              </h3>
              <Facts
                entries={[
                  ["Architecture", `${architecture(data.node.arch)} · KVM`],
                  ["vCPUs", m.cpus],
                  ["Memory", memory(m.memory_mib)],
                  ["Resident", m.rss_kib ? bytes(m.rss_kib * 1024) : null],
                  ["VMM process", m.pid],
                ]}
              />
            </section>
            <section>
              <h3>
                <HardDrive />
                Storage
              </h3>
              <Facts
                entries={[
                  ["Image", imageName(m.image.reference)],
                  ["Boot", <Link kind="disks" name={m.disk} visit={visit} />],
                  ["/data", m.data && <Link kind="disks" name={m.data} visit={visit} />],
                  [
                    "Snapshots",
                    snapshots.length ? <Link kind="points" name={snapshots[0].name} visit={visit} /> : "None",
                  ],
                  ["Cloned from", m.origin ?? "Original image"],
                ]}
              />
            </section>
            <section>
              <h3>
                <NetIcon />
                Network
              </h3>
              <Facts
                entries={[
                  ["Network", <Link kind="networks" name={m.network} visit={visit} />],
                  ["Address", <CopyValue value={m.address} />],
                  ["Gateway", <code>{m.gateway}</code>],
                  ["Internet", internetStatus(network)],
                  ["CUDA", gpu ? "Available" : "Off"],
                ]}
              />
            </section>
          </div>
          <div className="detail-footer">
            Created {when(m.created)}
            <span>
              {snapshots.length} snapshot{snapshots.length === 1 ? "" : "s"}
            </span>
          </div>
        </>
      )}
      {active === "Shell" && (
        <Suspense fallback={<p className="pane">Loading terminal…</p>}>
          <Shell machine={m.name} />
        </Suspense>
      )}
      {active === "Logs" && <LogsView machine={m.name} />}
      {active === "GPU" && <Gpu machine={m} />}
    </>
  );
}

function OtherInfo({ item, data, visit }: { item: Exclude<Item, Machine>; data: Inventory; visit: Visit }) {
  if ("size_mib" in item)
    return (
      <Facts
        entries={[
          ["Filesystem", "ext4"],
          ["Capacity", memory(item.size_mib)],
          ["Host space", bytes(item.allocated)],
          ["Attached to", item.machine ? <Link kind="machines" name={item.machine} visit={visit} /> : "Unattached"],
          ["Image", item.image?.reference ?? "Data disk"],
          ["Digest", item.image && <CopyValue value={item.image.digest} />],
          ["Created", when(item.created)],
        ]}
      />
    );
  if ("cidr" in item) {
    const attached = data.machines.filter((m) => m.network === item.name);
    return (
      <Facts
        entries={[
          ["Subnet", item.cidr],
          ["Gateway", <CopyValue value={item.gateway} />],
          ["Internet", internetStatus(item)],
          [
            "Machines",
            attached.length
              ? attached.map((m) => <Link key={m.name} kind="machines" name={m.name} visit={visit} />)
              : "None",
          ],
          ["CUDA bridge", item.gpu ? (item.info?.device ?? "Enabled") : "Off"],
          ["GPU calls", item.gpu ? (item.info?.jobs ?? 0) : null],
          ["Created", when(item.created)],
        ]}
      />
    );
  }
  const network = data.networks.find((n) => n.name === item.network && n.serial === item.network_serial);
  return (
    <Facts
      entries={[
        ["Captured", when(item.created)],
        ["Source", item.source],
        ["Image", item.image.reference],
        ["vCPUs", item.cpus],
        ["Memory", memory(item.memory_mib)],
        ["Boot disk", memory(item.disk_mib)],
        ["/data", item.data_mib ? memory(item.data_mib) : "None"],
        ["Host space", bytes(item.allocated)],
        [
          "Network",
          network ? <Link kind="networks" name={network.name} visit={visit} /> : `${item.network} (removed)`,
        ],
      ]}
    />
  );
}

export function Details({
  kind,
  item,
  data,
  visit,
  edit,
  change,
  busy,
}: {
  kind: Kind;
  item: Item;
  data: Inventory;
  visit: Visit;
  edit: (e: Edit) => void;
  change: Change;
  busy: string;
}) {
  const id = item.name;
  const ask = (action: Edit["action"]) => edit({ kind, id, action });
  const perform = (action: string) => void change({ title: action, path: `machines/${id}/${action}`, body: {} });
  const phase = "phase" in item ? item.phase : null;
  const attached =
    ("machine" in item && !!item.machine) || ("cidr" in item && data.machines.some((m) => m.network === id));
  return (
    <article className="vx-detail">
      <div className="detail-header">
        <h2>
          {item.name}
          {phase && <Phase phase={phase} />}
        </h2>
        <div className="vx-actions">
          {phase === "stopped" && (
            <button disabled={!!busy} className="vx-btn primary" onClick={() => perform("start")}>
              <Play />
              Start
            </button>
          )}
          {phase === "running" && (
            <button disabled={!!busy} className="vx-btn" onClick={() => perform("pause")}>
              <Pause />
              Pause
            </button>
          )}
          {phase === "paused" && (
            <button disabled={!!busy} className="vx-btn primary" onClick={() => perform("resume")}>
              <Play />
              Resume
            </button>
          )}
          {(phase === "running" || phase === "paused") && (
            <>
              <button disabled={!!busy} className="vx-btn" onClick={() => ask("capture")}>
                <Camera />
                Take snapshot
              </button>
              <button disabled={!!busy} className="vx-btn" onClick={() => ask("stop")}>
                <Power />
                Stop
              </button>
            </>
          )}
          {kind === "points" && (
            <button disabled={!!busy} className="vx-btn primary" onClick={() => ask("clone")}>
              <GitFork />
              Clone
            </button>
          )}
          {(!phase || phase === "stopped") && (
            <button
              className="vx-btn subtle danger"
              disabled={attached || !!busy}
              title={attached ? "Remove the attached machine first" : undefined}
              onClick={() => ask("delete")}
            >
              <Trash2 />
              Delete
            </button>
          )}
        </div>
      </div>
      {"phase" in item ? (
        <MachineInfo item={item} data={data} visit={visit} />
      ) : (
        <div className="pane">
          <OtherInfo item={item} data={data} visit={visit} />
        </div>
      )}
      {phase && phase !== "stopped" && (
        <details className="vx-extra">
          <summary>Advanced</summary>
          <div className="vx-between">
            <span>Immediately power off an unresponsive machine.</span>
            <button disabled={!!busy} className="vx-btn danger" onClick={() => ask("force-stop")}>
              Force stop
            </button>
          </div>
        </details>
      )}
    </article>
  );
}
