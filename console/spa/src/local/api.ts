export type Image = { reference: string; digest: string; command: string[] };
type Resource = { name: string; created: number };
export type Machine = Resource & {
  phase: string;
  address: string;
  gateway: string;
  network: string;
  cpus: number;
  memory_mib: number;
  disk: string;
  data: string | null;
  command: string[];
  image: Image;
  origin: string | null;
  pid?: number;
  rss_kib?: number;
};
export type Disk = Resource & { machine: string | null; allocated: number; size_mib: number; image: Image | null };
export type Network = Resource & {
  serial: string;
  cidr: string;
  gateway: string;
  gpu: boolean;
  internet: boolean;
  info: null | { device: string | null; jobs: number; internet: boolean; machines: string[] };
};
export type Point = Resource & {
  source: string;
  image: Image;
  memory_mib: number;
  cpus: number;
  allocated: number;
  disk_mib: number;
  data_mib: number | null;
  network: string;
  network_serial: string;
};
export function architecture(arch: string) {
  if (arch === "aarch64") return "ARM64";
  if (arch === "x86_64") return "x86-64";
  return arch;
}

export type Inventory = {
  machines: Machine[];
  disks: Disk[];
  networks: Network[];
  points: Point[];
  node: {
    name: string;
    arch: string;
    kernel: string;
    cpus: number;
    total_kib: number;
    available_kib: number;
    gpu_bridge: boolean;
    egress: boolean;
  };
};
export type Kind = Exclude<keyof Inventory, "node">;
export type Item = Machine | Disk | Network | Point;
export type Exited = { code: number | null; signal: string | null; stdout: string; stderr: string };
export type Logs = { lines: { at: number; text: string; stream: number }[] };
export const kinds: Kind[] = ["machines", "disks", "networks", "points"];
export const label = { machines: "Machines", disks: "Disks", networks: "Networks", points: "Snapshots" };
export const single = { machines: "machine", disks: "disk", networks: "network", points: "snapshot" };

const key = "virtax-local-token";
const hash = location.hash.slice(1);
if (hash) {
  history.replaceState(null, "", location.pathname + location.search);
  if (/^[a-f0-9]{64}$/i.test(hash)) sessionStorage.setItem(key, hash);
}
export function remember(token: string) {
  if (token) sessionStorage.setItem(key, token.trim());
  else sessionStorage.removeItem(key);
}
export function token() {
  return sessionStorage.getItem(key) ?? "";
}
export class AccessDenied extends Error {}
export async function api<T>(path: string, body?: object, method = body ? "POST" : "GET"): Promise<T> {
  const response = await fetch(`/api/v1/${path}`, {
    method,
    cache: "no-store",
    redirect: "error",
    credentials: "omit",
    headers: { Authorization: `Bearer ${token()}`, "Content-Type": "application/json" },
    body: body && JSON.stringify(body),
  });
  if (response.status === 401) throw new AccessDenied("Check the worker access token.");
  const raw = await response.text();
  if (!response.ok) {
    let error;
    try {
      error = JSON.parse(raw).error;
    } catch {
      error = raw;
    }
    throw new Error(error || `Request failed (${response.status})`);
  }
  return JSON.parse(raw);
}
export function bytes(n: number) {
  const exp = n > 0 ? Math.min(4, Math.floor(Math.log(n) / Math.log(1024))) : 0;
  const number = n / 1024 ** exp;
  return `${Number(number.toFixed(number >= 10 ? 1 : 2))} ${["B", "KiB", "MiB", "GiB", "TiB"][exp]}`;
}
export const memory = (mib: number) => bytes(mib * 1024 ** 2);
export const when = (seconds: number) =>
  new Date(seconds * 1000).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
export const imageName = (ref: string) => ref.replace(/^docker\.io\/library\//, "");
export const alive = `trap 'exit 0' TERM INT; while :; do sleep 86400 & wait "$!"; done`;
export const gpuTest = `wget -qO- --post-data='{"a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}' "http://$VIRTAX_GATEWAY:7413/v1/matmul"`;
