import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import { createRoot } from "react-dom/client";
import {
  ArrowRight,
  Camera,
  CheckCircle2,
  ChevronRight,
  Cpu,
  KeyRound,
  LoaderCircle,
  LogOut,
  Moon,
  Plus,
  RefreshCw,
  Search,
  Sun,
  X,
} from "lucide-react";
import { Logo, showIcon } from "@/ui/logo";
import { AccessDenied, api, architecture, bytes, kinds, label, remember, single, token, type Inventory, type Kind } from "./api";
import { Editor, type Change, type Edit } from "./editor";
import { Details, Table, icons } from "./resources";
import "@/index.css";
import "./style.css";

function Login({ error, enter, loading }: { error: string; enter: () => void; loading: boolean }) {
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    remember(String(new FormData(event.currentTarget).get("token")));
    enter();
  }
  return (
    <main className="login">
      <form onSubmit={submit}>
        <Logo form="head" />
        <h1>Connect to this host</h1>
        <p>
          Run <code>vx-local open</code> on the host or enter the access token from the worker’s private directory.
        </p>
        <label className="vx-field">
          <span>Access token</span>
          <input required name="token" type="password" autoComplete="off" autoFocus spellCheck="false" />
        </label>
        {error && (
          <p className="problem" role="alert">
            {error}
          </p>
        )}
        <button type="submit" className="vx-btn primary" disabled={loading}>
          <KeyRound />
          Connect
        </button>
      </form>
    </main>
  );
}

function Node({ data }: { data: Inventory }) {
  const { node, machines } = data;
  const up = machines.filter((m) => m.phase === "running" || m.phase === "paused");
  const configured = up.reduce((sum, m) => sum + m.cpus, 0);
  const used = node.total_kib - node.available_kib;
  return (
    <div className="node-summary">
      <h3>
        <Cpu />
        This host
      </h3>
      <p title={node.kernel}>{architecture(node.arch)} · Linux {node.kernel.split("-")[0]}</p>
      <div className="vx-between">
        <span>Assigned vCPUs</span>
        <b>
          {configured} / {node.cpus}
        </b>
      </div>
      <meter min="0" max={node.cpus} value={configured} aria-label="Assigned vCPUs" />
      <div className="vx-between">
        <span>Host RAM</span>
        <b>{Math.round((used * 100) / node.total_kib)}%</b>
      </div>
      <meter min="0" max={node.total_kib} value={used} aria-label="Host RAM used" />
      <small>{bytes(node.available_kib * 1024)} available</small>
    </div>
  );
}
function selection(): [Kind, string] {
  const query = new URLSearchParams(location.search);
  const view = kinds.find((k) => k === query.get("view")) ?? "machines";
  return [view, query.get("name") ?? ""];
}
function App() {
  const [data, store] = useState<Inventory>();
  const [loading, load] = useState(!!token());
  const [offline, showOffline] = useState("");
  const [error, report] = useState("");
  const [busy, working] = useState("");
  const [edit, editor] = useState<Edit>();
  const [query, search] = useState("");
  const [[kind, name], select] = useState(selection);
  const [dark, theme] = useState(localStorage.getItem("virtax-local-theme") === "dark");
  const sequence = useRef(0);
  const lock = useRef(false);
  function logout(message = "") {
    sequence.current++;
    remember("");
    store(undefined);
    editor(undefined);
    showOffline(message);
    report("");
    load(false);
  }
  const refresh = useCallback(async (manual = false) => {
    if (!token()) return;
    const id = ++sequence.current;
    if (manual) load(true);
    try {
      const result = await api<Inventory>("inventory");
      if (id === sequence.current) {
        store(result);
        showOffline("");
      }
    } catch (e) {
      if (id !== sequence.current) return;
      if (e instanceof AccessDenied) logout(e.message);
      else showOffline(`Cannot refresh the worker. ${(e as Error).message}`);
    } finally {
      if (id === sequence.current) load(false);
    }
  }, []);
  useEffect(() => {
    document.documentElement.classList.toggle("dark", dark);
    localStorage.setItem("virtax-local-theme", dark ? "dark" : "light");
  }, [dark]);
  useEffect(() => {
    const back = () => {
      select(selection());
      search("");
      report("");
      editor(undefined);
    };
    addEventListener("popstate", back);
    void refresh();
    const every = setInterval(() => {
      if (!lock.current && document.visibilityState === "visible") void refresh();
    }, 5000);
    return () => {
      clearInterval(every);
      removeEventListener("popstate", back);
    };
  }, [refresh]);
  function visit(area: Kind, item = "") {
    select([area, item]);
    search("");
    report("");
    editor(undefined);
    const query = new URLSearchParams({ view: area });
    if (item) query.set("name", item);
    history.pushState(null, "", `?${query}`);
  }
  const change: Change = async ({ path, body, method, title, next }) => {
    if (lock.current) return false;
    lock.current = true;
    working(title);
    report("");
    try {
      await api(path, body, method);
      await refresh();
      editor(undefined);
      if (next) visit(...next);
      else if (method === "DELETE") visit(kind);
      return true;
    } catch (e) {
      report((e as Error).message);
      await refresh();
      return false;
    } finally {
      working("");
      lock.current = false;
    }
  };
  if (!data) {
    if (loading && token())
      return (
        <div className="login">
          <LoaderCircle className="animate-spin" />
        </div>
      );
    return <Login error={offline} enter={() => void refresh(true)} loading={loading} />;
  }
  const { node } = data;
  const rows = data[kind].filter((item) => {
    const related =
      "phase" in item
        ? [item.address, item.network, item.phase, item.image.reference, item.disk, item.data]
        : "cidr" in item
          ? [item.cidr, item.gateway]
          : "source" in item
            ? [item.source, item.image.reference]
            : [item.machine, item.image?.reference];
    return [item.name, ...related].join(" ").toLowerCase().includes(query.trim().toLowerCase());
  });
  const active = rows.find((m) => m.name === name) ?? rows[0];
  const open = (what: Edit) => {
    report("");
    editor(what);
  };
  const close = () => {
    editor(undefined);
    report("");
  };
  const Icon = icons[kind];
  const running = data.machines.filter((m) => m.phase === "running").length;
  return (
    <div className="vx-local">
      <aside>
        <div className="brand">
          <Logo form="head" />
          <span>Local</span>
        </div>
        <nav aria-label="Resources">
          {kinds.map((k) => {
            const Glyph = icons[k];
            return (
              <button key={k} aria-current={k === kind ? "page" : undefined} onClick={() => visit(k)}>
                <Glyph />
                {label[k]}
                <span>{data[k].length}</span>
              </button>
            );
          })}
        </nav>
        <Node data={data} />
      </aside>
      <div className="workspace">
        <header className="topbar">
          <span className="crumb">
            <span className={offline ? "dot down" : "dot"}></span>
            {node.name}
            <ChevronRight />
            {label[kind]}
          </span>
          <div className="vx-actions">
            <span className="worker-status">{offline ? "Offline" : "Worker online"}</span>
            <button
              className="vx-btn subtle icon-btn"
              title="Refresh"
              aria-label="Refresh inventory"
              disabled={loading}
              onClick={() => void refresh(true)}
            >
              <RefreshCw className={loading ? "animate-spin" : ""} />
            </button>
            <button
              className="vx-btn subtle icon-btn"
              title="Change theme"
              aria-label="Change theme"
              onClick={() => theme(!dark)}
            >
              {dark ? <Sun /> : <Moon />}
            </button>
            <button
              className="vx-btn subtle icon-btn"
              title="Disconnect"
              aria-label="Disconnect"
              onClick={() => logout()}
            >
              <LogOut />
            </button>
          </div>
        </header>
        <main>
          <div className="page-heading">
            <div>
              <h1>{label[kind]}</h1>
              <p>
                {
                  {
                    machines: `${running} running · ${data.machines.length - running} inactive · ${architecture(node.arch)} KVM`,
                    disks: `${bytes(data.disks.reduce((n, d) => n + d.allocated, 0))} allocated on this host`,
                    networks: "Private networks with optional outbound access",
                    points: "Saved memory, processor state and independent disk copies",
                  }[kind]
                }
              </p>
            </div>
            {kind === "points" ? (
              <button className="vx-btn" onClick={() => visit("machines")}>
                <Camera />
                Capture from Machines
                <ArrowRight />
              </button>
            ) : (
              <button disabled={!!busy} className="vx-btn primary" onClick={() => open({ kind, action: "create" })}>
                <Plus />
                New {single[kind]}
              </button>
            )}
          </div>
          {(offline || (error && !edit)) && (
            <p role="alert" className="problem">
              {offline || error}
            </p>
          )}
          {busy && !edit && (
            <p className="doing" role="status">
              <LoaderCircle className="animate-spin" />
              {busy}…
            </p>
          )}
          {data[kind].length > 0 && (
            <div className="filter-row">
              <label>
                <Search />
                <input
                  aria-label={`Find ${label[kind].toLowerCase()}`}
                  value={query}
                  placeholder={`Find ${label[kind].toLowerCase()}…`}
                  onChange={(e) => search(e.target.value)}
                />
              </label>
              {query && (
                <button aria-label="Clear search" onClick={() => search("")}>
                  <X />
                </button>
              )}
            </div>
          )}
          {active ? (
            <>
              <Table kind={kind} rows={rows} data={data} active={active.name} visit={visit} />
              <Details
                key={kind + "/" + active.name}
                kind={kind}
                item={active}
                data={data}
                visit={visit}
                edit={open}
                change={change}
                busy={busy}
              />
            </>
          ) : (
            <div className="empty">
              <Icon />
              <h2>{query ? "No matches" : `No ${label[kind].toLowerCase()} yet`}</h2>
              <p>
                {query
                  ? "Try a different name or clear your search."
                  : kind === "points"
                    ? "Take a snapshot from a running or paused machine."
                    : `Use New ${single[kind]} to create your first ${single[kind]}.`}
              </p>
            </div>
          )}
          <footer className="page-foot">
            <CheckCircle2 />
            Host only · {node.kernel}
          </footer>
        </main>
      </div>
      {edit && <Editor edit={edit} data={data} close={close} change={change} busy={busy} error={error} />}
    </div>
  );
}

showIcon();
createRoot(document.getElementById("root")!).render(<App />);
