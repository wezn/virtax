import { LoaderCircle, X } from "lucide-react";
import { useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { alive, single, type Inventory, type Kind, type Point } from "./api";

export type Edit = {
  kind: Kind;
  action: "create" | "capture" | "clone" | "delete" | "stop" | "force-stop";
  id?: string;
};
export type Mutation = { path: string; body?: object; method?: string; next?: [Kind, string]; title: string };
export type Change = (request: Mutation) => Promise<boolean>;

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label className="vx-field">
      <span>{label}</span>
      {children}
    </label>
  );
}
function Storage() {
  return (
    <Field label="Size in MiB">
      <input type="number" required defaultValue={1024} min={64} max={65536} name="size" />
    </Field>
  );
}
function Image() {
  return (
    <Field label="Public OCI image">
      <input required name="image" maxLength={512} defaultValue="docker.io/library/alpine:3.22" spellCheck={false} />
    </Field>
  );
}
function Network({ data, point }: { data: Inventory; point?: Point }) {
  const [chosen, choose] = useState(() =>
    data.networks.find((n) =>
      point
        ? n.name === point.network && n.serial === point.network_serial
        : n.name === "lab" && !n.internet && !n.gpu,
    ),
  );
  // An inventory refresh can remove the selected option while this form is open.
  // Never let the browser fall back to the first network in the list.
  const selected = data.networks.find((n) => n.name === chosen?.name && n.serial === chosen.serial);
  return (
    <Field label="Private network">
      <select
        name="network"
        value={selected?.name ?? ""}
        onChange={(event) => choose(data.networks.find((n) => n.name === event.target.value))}
        required
      >
        <option value="" disabled>
          {data.networks.length ? "Choose a network" : "Create a network first"}
        </option>
        {data.networks.map((n) => (
          <option key={n.name} value={n.name}>
            {n.name} · {n.cidr}
            {n.internet ? " · Internet" : ""}
            {n.gpu ? " · CUDA" : ""}
          </option>
        ))}
      </select>
      <input type="hidden" name="network_serial" value={selected?.serial ?? ""} />
      {!selected && (chosen || point) && (
        <span className="hint">The original network is no longer available. Choose a network to continue.</span>
      )}
    </Field>
  );
}
function NewMachine({ data }: { data: Inventory }) {
  const [disk, setDisk] = useState("");
  const [mode, setMode] = useState("idle");
  const disks = data.disks.filter((d) => !d.machine);
  return (
    <>
      <Field label="Boot source">
        <select value={disk} name="disk" onChange={(e) => setDisk(e.target.value)}>
          <option value="">New disk from an OCI image</option>
          {disks
            .filter((d) => d.image)
            .map((d) => (
              <option key={d.name} value={d.name}>
                {d.name} · {d.image?.reference}
              </option>
            ))}
        </select>
      </Field>
      {!disk && (
        <>
          <Image />
          <Storage />
        </>
      )}
      <div className="form-pair">
        <Field label="vCPUs">
          <input type="number" min={1} max={8} required name="cpus" defaultValue={1} />
        </Field>
        <Field label="RAM in MiB">
          <input type="number" min={256} max={16384} required name="memory" defaultValue={512} />
        </Field>
      </div>
      <Network data={data} />
      <Field label="Data disk">
        <select name="data">
          <option value="">No data disk</option>
          {disks
            .filter((d) => !d.image)
            .map((d) => (
              <option key={d.name} value={d.name}>
                {d.name} · /data
              </option>
            ))}
        </select>
      </Field>
      <Field label="Startup">
        <select name="mode" value={mode} onChange={(e) => setMode(e.target.value)}>
          <option value="idle">Keep running for shell access</option>
          <option value="image">Use the image entrypoint and command</option>
          <option value="custom">Run a shell command</option>
        </select>
      </Field>
      {mode === "custom" && (
        <Field label="Command for /bin/sh">
          <input name="command" required spellCheck={false} />
        </Field>
      )}
      <p className="hint">
        {mode === "image"
          ? "The machine stops when its main process exits."
          : "Requires /bin/sh in the guest image. The machine starts as soon as the disk is ready."}
      </p>
    </>
  );
}

function NewDisk() {
  const [boot, setBoot] = useState(false);
  return (
    <>
      <Field label="Disk type">
        <select name="type" onChange={(e) => setBoot(e.target.value === "boot")}>
          <option value="data">Data · empty ext4 filesystem</option>
          <option value="boot">Boot · public OCI image</option>
        </select>
      </Field>
      {boot && <Image />}
      <Storage />
      <p className="hint">
        A disk stays on this host when you delete its machine. You can attach it to a new machine later.
      </p>
    </>
  );
}
export function Editor({
  edit,
  data,
  close,
  change,
  busy,
  error,
}: {
  edit: Edit;
  data: Inventory;
  close: () => void;
  change: Change;
  busy: string;
  error: string;
}) {
  const { kind, action, id } = edit;
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const node = ref.current!;
    node.showModal();
    return () => node.close();
  }, []);
  const title = {
    create: `Create ${single[kind]}`,
    capture: "Take snapshot",
    clone: "Clone snapshot",
    delete: `Delete ${single[kind]}`,
    stop: "Stop machine",
    "force-stop": "Force stop machine",
  }[action];
  const destructive = action === "delete" || action === "force-stop";
  const naming = ["create", "capture", "clone"].includes(action);
  const point = data.points.find((p) => p.name === id);
  const max = action === "clone" && point?.data_mib ? 27 : 32;
  const defaultName =
    action === "capture"
      ? `${id?.slice(0, 20)}-${Math.floor(Date.now() / 1000)}`
      : action === "clone"
        ? `${point?.source.slice(0, 21)}-copy`
        : "";
  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (busy) return;
    const f = new FormData(event.currentTarget);
    const value = (k: string) => String(f.get(k) ?? "").trim();
    const name = value("name");
    const attachment = { network: value("network"), network_serial: value("network_serial") };
    const image = value("image") || undefined;
    const newBody = {
      networks: { name, gpu: f.has("gpu"), internet: f.has("internet") },
      disks: { name, size_mib: +value("size"), image },
      machines: {
        name,
        ...attachment,
        image,
        disk: value("disk") || undefined,
        data: value("data") || undefined,
        disk_mib: image ? +value("size") : undefined,
        cpus: +value("cpus"),
        memory_mib: +value("memory"),
        command:
          value("mode") === "image" ? [] : ["/bin/sh", "-c", value("mode") === "idle" ? alive : value("command")],
      },
      points: { name },
    }[kind];
    let mutation: Mutation;
    switch (action) {
      case "create":
        mutation = { path: kind, title, body: newBody, next: [kind, name] };
        break;
      case "delete":
        mutation = { path: `${kind}/${id}`, method: "DELETE", title };
        break;
      case "capture":
        mutation = { path: `machines/${id}/capture`, body: { name }, title, next: ["points", name] };
        break;
      case "clone":
        mutation = { path: `points/${id}/clone`, body: { name, ...attachment }, title, next: ["machines", name] };
        break;
      default:
        mutation = { path: `machines/${id}/${action}`, body: {}, title };
    }
    await change(mutation);
  };
  return (
    <dialog
      ref={ref}
      aria-label={title}
      className="vx-dialog"
      onCancel={(e) => {
        e.preventDefault();
        if (!busy) close();
      }}
    >
      <form onSubmit={submit}>
        <header>
          <h2>{title}</h2>
          <button className="vx-btn subtle icon-btn" aria-label="Close" type="button" onClick={close} disabled={!!busy}>
            <X />
          </button>
        </header>
        <div className="form-body">
          {action === "delete" && (
            <p>
              Delete <b>{id}</b> permanently?{" "}
              {kind === "machines"
                ? "Its disks and snapshots will be kept."
                : kind === "points"
                  ? "Existing machines and clones will be kept."
                  : "This cannot be undone."}
            </p>
          )}
          {action === "stop" && (
            <p>
              Shut down <b>{id}</b>? Its disks will be kept. Running processes and unsaved changes in memory will be
              lost.
            </p>
          )}
          {action === "force-stop" && (
            <p>
              Power off <b>{id}</b> immediately? Open files may be damaged. Use this only if normal shutdown fails.
            </p>
          )}
          {action === "capture" && (
            <p>
              Save memory, CPU state and a copy of each disk for <b>{id}</b>. A running machine pauses briefly during
              the copy.
            </p>
          )}
          {action === "clone" && (
            <p>
              Start an independent copy of <b>{id}</b> with its own disks and IP address. Saved processes, files and
              credentials are copied too.
            </p>
          )}
          {naming && (
            <Field label={action === "clone" ? "New machine name" : "Name"}>
              <input
                autoFocus
                required
                name="name"
                autoComplete="off"
                maxLength={max}
                defaultValue={defaultName}
                pattern="[a-z]([a-z0-9\-]*[a-z0-9])?"
                title="Use lowercase letters, digits and hyphens. Start with a letter and end with a letter or digit."
              />
            </Field>
          )}
          {action === "clone" && <Network data={data} point={point} />}
          {action === "create" && kind === "machines" && <NewMachine data={data} />}
          {action === "create" && kind === "disks" && <NewDisk />}
          {action === "create" && kind === "networks" && (
            <>
              <label className="vx-check">
                <input type="checkbox" name="gpu" disabled={!data.node.gpu_bridge} /> Allow CUDA matrix multiplication
              </label>
              <label className="vx-check">
                <input type="checkbox" name="internet" disabled={!data.node.egress} /> Allow outbound internet access
              </label>
              <p className="hint">
                Machines on this network can reach each other and the gateway. These choices apply to every machine on
                the network. Only enable them for guests you trust.
              </p>
              {!data.node.egress && (
                <p className="hint">
                  Run <code>worker/local/prepare-egress</code> on the host to install outbound networking.
                </p>
              )}
              {!data.node.gpu_bridge && <p className="hint">The CUDA library is unavailable.</p>}
            </>
          )}
          {error && (
            <p role="alert" className="problem">
              {error}
            </p>
          )}
        </div>
        <footer>
          <button type="button" className="vx-btn" disabled={!!busy} onClick={close}>
            Cancel
          </button>
          <button type="submit" className={`vx-btn ${destructive ? "critical" : "primary"}`} disabled={!!busy}>
            {busy && <LoaderCircle className="animate-spin" />}
            {title}
          </button>
        </footer>
      </form>
    </dialog>
  );
}
