import * as grpc from "@grpc/grpc-js";
import { createPrivateKey, createPublicKey, X509Certificate, type KeyObject } from "node:crypto";
import { isIP } from "node:net";
import protobuf from "protobufjs";
import { protos } from "../internal/wire.js";
import { fake, Failed, type Fake, type Handlers } from "./fake.js";

type W = Record<string, any>;

let counter = 0;
function newId(kind: string): string {
  counter += 1;
  return `${kind}_${Date.now().toString(36)}${counter.toString(36)}`;
}

function now(): { seconds: number; nanos: number } {
  return { seconds: Math.floor(Date.now() / 1000), nanos: 0 };
}

const limits = { name: 128, labels: 64, key: 63, value: 255, tags: 64, tag: 63, rules: 32, names: 16, targets: 16 } as const;

const overLimit = (what: string) => new Failed("invalid", "a name, a label or a tag is longer than it may be, or there are too many of something", { what }, "virtax.machine.OverLimit");

/** A net's name as control keeps it, or none when DNS does not allow it: no trailing dot, lower case, labels of letters, digits and hyphens of at most 63, 253 in all. */
function internalName(name: string): string | undefined {
  const kept = (name.endsWith(".") ? name.slice(0, -1) : name).replace(/[A-Z]/g, (letter) => letter.toLowerCase());
  const fits = kept.length > 0 && kept.length <= 253 && kept.split(".").every((label) => label.length > 0 && label.length <= 63 && /^[A-Za-z0-9-]+$/.test(label));
  return fits ? kept : undefined;
}

/** What control's door refuses of a net's names, as limits.rs's names: more than it may have, then the first that is no name. Answers the names as control keeps them. */
function namesWithin(names: readonly string[] | undefined): string[] {
  if ((names ?? []).length > limits.names) throw overLimit("WHAT_NAMES");
  return (names ?? []).map((name) => {
    const kept = internalName(name);
    if (kept === undefined) throw new Failed("invalid", "a name of a net is not one DNS allows: letters, digits, hyphens and dots, labels of at most 63 and 253 in all", { name }, "virtax.machine.NotAName");
    return kept;
  });
}

/** Whether a rule's to is an address block as control's limits.rs reads one: an address, and a prefix no longer than it. */
function ruleBlock(to: string): boolean {
  const at = to.indexOf("/");
  const [address, prefix] = at < 0 ? [to, undefined] : [to.slice(0, at), to.slice(at + 1)];
  const family = address.includes("%") ? 0 : isIP(address);
  if (family === 0) return false;
  if (prefix === undefined) return true;
  if (!/^\+?[0-9]+$/.test(prefix) || Number(prefix) > 255) return false;
  return Number(prefix) <= (family === 4 ? 32 : 128);
}

const aPort = (port: unknown): boolean => typeof port === "number" && port >= 1 && port <= 65535;

/** The part of a rule that cannot be read first, in the order a rule has its parts, as control's limits.rs: action, to, protocol, ports. */
function unread(rule: W): string | undefined {
  if (typeof rule["action"] === "number") return "WHAT_ACTION";
  if (!ruleBlock(rule["to"] ?? "")) return "WHAT_TO";
  if (typeof rule["protocol"] === "number") return "WHAT_PROTOCOL";
  const ports: W[] = rule["ports"] ?? [];
  const read = ports.every((one) => {
    if (one["port_or_range"] === "port") return aPort(one["port"]);
    if (one["port_or_range"] === "ports") return aPort(one["ports"]?.["from"]) && aPort(one["ports"]?.["to"]) && one["ports"]["from"] <= one["ports"]["to"];
    return false;
  });
  return read ? undefined : "WHAT_PORTS";
}

/** What control's door refuses of an egress, as limits.rs's rules: the first rule that cannot be read, every rule read before any is counted, then more rules than a net may have, counted by their ports. */
function rulesWithin(egress: W | null | undefined): void {
  const rules: W[] | undefined = egress?.["egress"] === "rules" || egress?.["rules"] ? egress?.["rules"]?.["rules"] : undefined;
  if (!rules) return;
  rules.forEach((rule, at) => {
    const what = unread(rule);
    if (what !== undefined) throw new Failed("invalid", "a part of a rule cannot be read", { rule: at, what }, "virtax.machine.RuleNotRead");
  });
  if (rules.reduce((counted, rule) => counted + Math.max(1, (rule["ports"] ?? []).length), 0) > limits.rules) throw overLimit("WHAT_RULES");
}

/** What given.rs refuses of a net's names before the limits are judged: a name left empty, as NotGiven with its place. */
function namesGiven(names: readonly string[] | undefined, at: string): void {
  const empty = (names ?? []).findIndex((name) => name === "" || name === undefined || name === null);
  if (empty >= 0) throw new Failed("invalid", `the request leaves out ${at}[${empty}]`, { field: `${at}[${empty}]` }, "virtax.NotGiven");
}

/** What control's door refuses of the nets a machine is given: first an empty name anywhere, as given.rs does, then net by net in order, as limits.rs's devices: the net's rules, then its names. */
function devicesWithin(devices: readonly W[] | undefined, at: (index: number) => string): void {
  (devices ?? []).forEach((device, index) => {
    if (device["net"]) namesGiven(device["net"]["names"], `${at(index)}.net.names`);
  });
  for (const device of devices ?? []) {
    const net = device["net"];
    if (!net) continue;
    rulesWithin(net["egress"]);
    namesWithin(net["names"]);
  }
}

/** What control's apply refuses of a name, labels and tags, in its order: the name, how many labels, a key, a value, how many tags, a tag. */
function limited(described: W | null | undefined): void {
  if (!described) return;
  const over = overLimit;
  const long = (text: string, most: number) => [...text].length > most;
  if (typeof described["name"] === "string" && long(described["name"], limits.name)) throw over("WHAT_NAME");
  const labels: Record<string, string> | undefined = described["labels"]?.["labels"];
  if (labels) {
    if (Object.keys(labels).length > limits.labels) throw over("WHAT_LABELS");
    if (Object.keys(labels).some((key) => long(key, limits.key))) throw over("WHAT_KEY");
    if (Object.values(labels).some((value) => long(value, limits.value))) throw over("WHAT_VALUE");
  }
  const tags: string[] | undefined = described["tags"]?.["tags"];
  if (tags) {
    if (new Set(tags).size > limits.tags) throw over("WHAT_TAGS");
    if (tags.some((tag) => long(tag, limits.tag))) throw over("WHAT_TAG");
  }
}

function pems(bytes: Uint8Array): { label: string; der: Buffer }[] | undefined {
  const lines = new TextDecoder().decode(bytes).split(/\r?\n/);
  const found: { label: string; der: Buffer }[] = [];
  for (let at = 0; at < lines.length; at += 1) {
    if (!lines[at]!.startsWith("-----BEGIN ")) continue;
    const label = lines[at]!.slice("-----BEGIN ".length).replace(/-+\s*$/, "");
    const end = lines.findIndex((line, after) => after > at && line.startsWith(`-----END ${label}-----`));
    if (end < 0) return undefined;
    const body = lines.slice(at + 1, end).join("").trim();
    if (body.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(body)) return undefined;
    found.push({ label, der: Buffer.from(body, "base64") });
    at = end;
  }
  return found;
}

type Tlv = { tag: number; body: number; end: number };

function tlv(der: Buffer, at: number): Tlv | undefined {
  if (at + 2 > der.length) return undefined;
  let length = der[at + 1]!;
  let body = at + 2;
  if (length & 0x80) {
    const count = length & 0x7f;
    if (count < 1 || count > 4 || body + count > der.length) return undefined;
    length = 0;
    for (let byte = 0; byte < count; byte += 1) length = length * 256 + der[body + byte]!;
    body += count;
  }
  return body + length > der.length ? undefined : { tag: der[at]!, body, end: body + length };
}

function inside(der: Buffer, of: Tlv): Tlv[] {
  const parts: Tlv[] = [];
  for (let at = of.body; at < of.end; ) {
    const part = tlv(der, at);
    if (part === undefined) return [];
    parts.push(part);
    at = part.end;
  }
  return parts;
}

/** An EC private key (SEC1) that names its curve, when it says one, and holds its public key. */
function ecHeld(der: Buffer, of: Tlv | undefined): boolean {
  if (of?.tag !== 0x30) return false;
  const parts = inside(der, of);
  const curve = parts.find((part) => part.tag === 0xa0);
  if (curve !== undefined && inside(der, curve)[0]?.tag !== 0x06) return false;
  return parts.some((part) => part.tag === 0xa1);
}

/** Whether an EC key names its curve and holds its public key, in PKCS#8 or SEC1. */
function ecNamedAndHeld(der: Buffer, pkcs8: boolean): boolean {
  if (!pkcs8) return ecHeld(der, tlv(der, 0));
  const top = tlv(der, 0);
  if (top?.tag !== 0x30) return false;
  const [, algorithm, key] = inside(der, top);
  if (algorithm?.tag !== 0x30 || key?.tag !== 0x04) return false;
  if (inside(der, algorithm)[1]?.tag !== 0x06) return false;
  return ecHeld(der, tlv(der, key.body));
}

const keyTypes: Record<string, "pkcs8" | "pkcs1" | "sec1"> = { "PRIVATE KEY": "pkcs8", "RSA PRIVATE KEY": "pkcs1", "EC PRIVATE KEY": "sec1" };

/** The key of a given pair, as the spec's "a certificate made elsewhere is taken only as every ingress node can serve it" (ingress/certificates.ts) says: the first key block, of a kind it names. */
function servedKey(key: Uint8Array): KeyObject | undefined {
  const block = pems(key)?.find((one) => keyTypes[one.label] !== undefined);
  if (block === undefined) return undefined;
  const type = keyTypes[block.label]!;
  let loaded: KeyObject;
  try {
    loaded = createPrivateKey({ key: block.der, format: "der", type });
  } catch {
    return undefined;
  }
  const details = loaded.asymmetricKeyDetails ?? {};
  const served =
    (loaded.asymmetricKeyType === "rsa" && type !== "sec1" && (details.modulusLength ?? 0) >= 2048 && (details.modulusLength ?? 0) <= 4096) ||
    (loaded.asymmetricKeyType === "ec" && type !== "pkcs1" && ["prime256v1", "secp384r1"].includes(details.namedCurve ?? "") && ecNamedAndHeld(block.der, type === "pkcs8")) ||
    (loaded.asymmetricKeyType === "ed25519" && type === "pkcs8");
  return served ? loaded : undefined;
}

/** A given pair as the spec says the ingress serves it: the certificate is the first block labelled CERTIFICATE, any other block passed over; its key is the certificate's own. */
function readCertificate(certificate: Uint8Array, key: Uint8Array): { hostnames: string[]; expires: number } | undefined {
  const own = servedKey(key);
  if (own === undefined) return undefined;
  const der = pems(certificate)?.find((one) => one.label === "CERTIFICATE")?.der;
  if (der === undefined) return undefined;
  let parsed: X509Certificate;
  try {
    parsed = new X509Certificate(der);
  } catch {
    return undefined;
  }
  const spki = (one: KeyObject) => one.export({ type: "spki", format: "der" });
  if (!spki(createPublicKey(own)).equals(spki(parsed.publicKey))) return undefined;
  const named = (parsed.subjectAltName ?? "").split(", ").filter((name) => name.startsWith("DNS:")).map((name) => name.slice(4).toLowerCase());
  const hostnames = named.length > 0 ? named : parsed.subject.split("\n").filter((line) => line.startsWith("CN=")).map((line) => line.slice(3).toLowerCase());
  return hostnames.length === 0 ? undefined : { hostnames, expires: Math.floor(Date.parse(parsed.validTo) / 1000) };
}

function describedOf(request: W): W {
  limited(request["described"]);
  const given: W = request["described"] ?? {};
  return { name: given["name"] ?? "", labels: given["labels"]?.["labels"] ?? {}, tags: given["tags"]?.["tags"] ?? [] };
}

function inherit(given: W, from: W): W {
  const described = describedOf(given);
  if (Object.keys(described["labels"]).length === 0) described["labels"] = { ...from["labels"] };
  if (described["tags"].length === 0) described["tags"] = [...from["tags"]];
  return described;
}

function redescribe(thing: W, request: W): W {
  limited(request["described"]);
  const given: W = request["described"] ?? {};
  if (given["name"] !== undefined && given["name"] !== null) thing["name"] = given["name"];
  if (given["labels"]) thing["labels"] = { ...given["labels"]["labels"] };
  if (given["tags"]) thing["tags"] = [...given["tags"]["tags"]];
  return thing;
}

function matches(thing: W, request: W): boolean {
  const matching: W = request["matching"] ?? {};
  if (matching["name"] !== undefined && matching["name"] !== null && thing["name"] !== matching["name"]) return false;
  for (const [key, value] of Object.entries(matching["labels"] ?? {})) if (thing["labels"]?.[key] !== value) return false;
  for (const tag of matching["tags"] ?? []) if (!thing["tags"]?.includes(tag)) return false;
  return true;
}

function registryNamed(name: string): string {
  const named = name.trim().replace(/\/+$/, "").toLowerCase();
  return ["index.docker.io", "registry-1.docker.io", "registry.hub.docker.com"].includes(named) ? "docker.io" : named;
}

function registryOf(image: string): string {
  const slash = image.indexOf("/");
  const first = slash < 0 ? "" : image.slice(0, slash);
  return first.includes(".") || first.includes(":") || first === "localhost" ? registryNamed(first) : "docker.io";
}

function missing(kind: string, id: string, reason = `no such ${kind}`): Failed {
  return new Failed("missing", reason, { [kind]: id });
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export interface FakeEntry {
  type: "ENTRY_TYPE_FILE" | "ENTRY_TYPE_DIRECTORY" | "ENTRY_TYPE_SYMLINK";
  bytes?: Uint8Array;
  mode?: number;
}

export interface FakeExec {
  readonly machine: string;
  readonly command: readonly string[];
  readonly env: Readonly<Record<string, string>>;
  readonly user?: string;
  readonly cwd?: string;
  readonly terminal: boolean;
  readonly input: Uint8Array;
}

export interface FakeRan {
  readonly output?: string | Uint8Array;
  readonly errors?: string | Uint8Array;
  readonly code?: number;
  readonly signal?: string;
}

export interface ControlOptions {
  readonly address?: string;
  readonly port?: number;
  readonly dial?: boolean;
  /** Replaces any call of the control API, named by service and method such as `"Fs.Read"` or `"Machine.Start"`, with a function that takes the gRPC call and answers its wire message. */
  readonly handlers?: Handlers;
  /** Answers every `machine.exec`: it is given the command, its environment, user, directory and all that was sent on its input, and the machine's files, which are the files `machine.fs` reads and writes; it answers output, errors and an exit code or a signal. */
  readonly exec?: (exec: FakeExec, files: Map<string, FakeEntry>) => FakeRan | Promise<FakeRan>;
}

export interface Control {
  readonly server: Fake;
  readonly state: W;
  /** A machine's files, to set up before a test or look at after it. */
  files(machine: string): Map<string, FakeEntry>;
  close(): Promise<void>;
}

/** The fields each request must give, in the order control's Given looks at them (control/bin/src/given.rs): a path into the request, with [] for each of a list. */
export const givenOrder: Readonly<Record<string, readonly string[]>> = {
  "Host.Create": ["hostname", "to.machine", "to.port", "certificate.choice", "certificate.certificate", "certificate.issuer"],
  "Host.Point": ["host", "to.machine", "to.port"],
  "Port.Allocate": ["range", "address", "port.port_or_range", "port.port", "port.ports.from", "port.ports.to", "to.machine", "to.net", "to.port"],
  "Port.Point": ["port", "to.machine", "to.net", "to.port"],
  "Machine.Names": ["machine", "net", "names[]"],
  "License.Install": ["text"],
  "Gateway.Create": ["range", "address", "port.port_or_range", "port.port", "port.ports.from", "port.ports.to", "to", "keys[].key", "keys[].users[]"],
  "Gateway.List": ["range", "machine"],
  "Gateway.Authorize": ["gateway", "key", "users[]"],
  "Zone.Set": ["zone", "name", "values", "ttl"],
  "Gateway.Point": ["gateway", "to"],
  "Gateway.Revoke": ["gateway", "key"],
  "Machine.Get": ["machine"],
  "Machine.Update": ["machine"],
  "Machine.Remove": ["machine"],
  "Machine.Start": ["machine"],
  "Machine.Stop": ["machine"],
  "Machine.Pause": ["machine"],
  "Machine.Resume": ["machine"],
  "Machine.Hibernate": ["machine"],
  "Machine.Wake": ["machine"],
  "Machine.Capture": ["machine"],
  "Machine.Moving": ["machine"],
  "Inside.Logs": ["machine"],
  "Host.Get": ["host"],
  "Host.Update": ["host"],
  "Host.Allow": ["host"],
  "Host.ProxyProtocol": ["host"],
  "Host.Ready": ["host"],
  "Host.Remove": ["host"],
  "Gateway.Get": ["gateway"],
  "Gateway.Update": ["gateway"],
  "Gateway.Allow": ["gateway"],
  "Gateway.Remove": ["gateway"],
  "Port.Get": ["port"],
  "Port.Update": ["port"],
  "Port.Allow": ["port"],
  "Port.Release": ["port"],
  "Range.Get": ["range"],
  "Zone.Create": ["domain"],
  "Zone.Get": ["zone"],
  "Zone.Update": ["zone"],
  "Zone.Remove": ["zone"],
  "Certificate.Get": ["certificate"],
  "Certificate.Update": ["certificate"],
  "Certificate.Ready": ["certificate"],
  "Certificate.Renew": ["certificate"],
  "Certificate.Remove": ["certificate"],
  "Issuer.Get": ["issuer"],
  "Network.Get": ["network"],
  "Network.Update": ["network"],
  "Network.Remove": ["network"],
  "Point.Get": ["point"],
  "Point.Update": ["point"],
  "Point.Ready": ["point"],
  "Point.Remove": ["point"],
  "Disk.Copy": ["disk"],
  "Disk.Get": ["disk"],
  "Disk.Update": ["disk"],
  "Disk.Ready": ["disk"],
  "Disk.Remove": ["disk"],
  "Disk.FromUrl": ["url"],
  "Secret.GetStore": ["store"],
  "Secret.UpdateStore": ["store"],
  "Secret.RemoveStore": ["store"],
  "Secret.List": ["store"],
  "Access.Finish": ["attempt", "answer"],
  "Access.Pairing": ["code"],
  "Access.Approve": ["code"],
  "Access.Paired": ["pairing"],
  "Access.GetKey": ["key"],
  "Access.UpdateKey": ["key"],
  "Access.RevokeKey": ["key"],
  "Cluster.Drain": ["node"],
  "Cluster.Exclude": ["node"],
  "Cluster.Include": ["node"],
  "Cluster.Leave": ["node"],
  "Cluster.Node": ["node"],
  "Cluster.Undrain": ["node"],
  "HostService.Get": ["service"],
  "GuestService.Get": ["service"],
  "Fs.Read": ["machine", "path", "user"],
  "Fs.Stat": ["machine", "path", "user"],
  "Fs.List": ["machine", "path", "user"],
  "Fs.Mkdir": ["machine", "path", "user"],
  "Fs.Remove": ["machine", "path", "user"],
  "Fs.Realpath": ["machine", "path", "user"],
};

function requestType(method: string): protobuf.Type {
  const [service, name] = method.split(".") as [string, string];
  const snake = service.replace(/([a-z])([A-Z])/g, "$1_$2").toLowerCase();
  return protos().root.lookupService(`virtax.control.${snake}.${service}`).methods[name]!.resolvedRequestType!;
}

/** The fields one path names in a request, each with its value, leaving out what the request does not ask for: a part whose message is not there, the other member of a choice, an optional field not given. */
function askedAt(type: protobuf.Type, message: W | null | undefined, path: string[], named: string): [string, unknown][] {
  if (message === null || message === undefined) return [];
  const [head, ...rest] = path as [string, ...string[]];
  const list = head.endsWith("[]");
  const name = list ? head.slice(0, -2) : head;
  const choice = type.oneofs?.[name];
  if (choice !== undefined && !name.startsWith("_")) return [[`${named}${name}`, message[name]]];
  const field = type.fields[name];
  if (field === undefined) return [];
  const chosen = field.partOf;
  if (chosen !== null && chosen !== undefined) {
    if (chosen.name.startsWith("_") ? message[name] === undefined || message[name] === null : message[chosen.name] !== name) return [];
  }
  const values: [string, unknown][] = list ? (message[name] ?? []).map((one: unknown, at: number) => [`${named}${name}[${at}]`, one]) : [[`${named}${name}`, message[name]]];
  if (rest.length === 0) return values;
  return values.flatMap(([at, value]) => askedAt(field.resolvedType as protobuf.Type, value as W, rest, `${at}.`));
}

function filledIn(value: unknown): boolean {
  if (value instanceof Uint8Array || Array.isArray(value)) return value.length > 0;
  return value !== undefined && value !== null && value !== "" && value !== 0;
}

/** The first field a request leaves out, in control's order: a list's parts are looked at item by item, each item whole before the next. */
export function leftOutOf(method: string, request: W): string | undefined {
  const type = requestType(method);
  const order = givenOrder[method] ?? [];
  for (let at = 0; at < order.length; ) {
    const list = order[at]!.includes("[].") ? order[at]!.slice(0, order[at]!.indexOf("[].") + 2) : undefined;
    let group = 1;
    while (list !== undefined && at + group < order.length && order[at + group]!.startsWith(`${list}.`)) group++;
    if (list === undefined) {
      const missing = askedAt(type, request, order[at]!.split("."), "").find(([, value]) => !filledIn(value));
      if (missing) return missing[0];
    } else {
      const name = list.slice(0, -2);
      const items: W[] = request[name] ?? [];
      for (const [index, item] of items.entries()) {
        for (const path of order.slice(at, at + group)) {
          const inner = path.slice(list.length + 1).split(".");
          const itemType = type.fields[name]!.resolvedType as protobuf.Type;
          const missing = askedAt(itemType, item, inner, `${name}[${index}].`).find(([, value]) => !filledIn(value));
          if (missing) return missing[0];
        }
      }
    }
    at += group;
  }
  return undefined;
}

const keyAlgorithms = ["ssh-ed25519", "ssh-rsa", "ssh-dss", "ecdsa-sha2-nistp256", "ecdsa-sha2-nistp384", "ecdsa-sha2-nistp521", "sk-ssh-ed25519@openssh.com", "sk-ecdsa-sha2-nistp256@openssh.com"];

function strings(blob: Buffer): Buffer[] | undefined {
  const parts: Buffer[] = [];
  for (let at = 0; at < blob.length; ) {
    if (at + 4 > blob.length) return undefined;
    const length = blob.readUInt32BE(at);
    if (at + 4 + length > blob.length) return undefined;
    parts.push(blob.subarray(at + 4, at + 4 + length));
    at += 4 + length;
  }
  return parts;
}

/** Trims as Rust's str::trim does: Unicode White_Space only, so a byte-order mark stays. */
function trimmed(text: string): string {
  return text.replace(/^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+|[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+$/g, "");
}

/** Whether a public key is in OpenSSH's form as control reads it: one line, the algorithm and the key apart by one space, the key strict, padded base64, whose blob names the same algorithm and, for ecdsa, the same curve; an ed25519 key holds 32 bytes. It does not judge whether the numbers of an rsa, dss or ecdsa key make a key. */
export function aKey(text: string): boolean {
  const line = trimmed(text);
  if (/[\r\n]/.test(line)) return false;
  const [algorithm, body] = line.split(" ");
  if (algorithm === undefined || body === undefined || !keyAlgorithms.includes(algorithm)) return false;
  if (body.length === 0 || body.length % 4 !== 0 || !/^[A-Za-z0-9+/]+={0,2}$/.test(body) || Buffer.from(body, "base64").toString("base64") !== body) return false;
  const parts = strings(Buffer.from(body, "base64"));
  if (parts === undefined || parts[0]?.toString() !== algorithm) return false;
  if (algorithm === "ssh-ed25519") return parts.length === 2 && parts[1]!.length === 32;
  const curve = /nistp\d+/.exec(algorithm)?.[0];
  return curve === undefined || parts[1]?.toString() === curve;
}

/** A fake control plane for tests: it keeps what it is told in memory and answers at the wire as the control API does, so a test exercises the real client. While it runs, every client in the process reaches it whatever endpoint it is given. */
export async function control(options: ControlOptions = {}): Promise<Control> {
  const { handlers: overrides = {}, exec: scripted, ...at } = options;
  const state: W = {
    networks: new Map<string, W>(),
    disks: new Map<string, W>(),
    machines: new Map<string, W>(),
    points: new Map<string, W>(),
    stores: new Map<string, W>(),
    values: new Map<string, Uint8Array>(),
    set: new Map<string, { seconds: number; nanos: number }>(),
    ports: new Map<string, W>(),
    gateways: new Map<string, W>(),
    hosts: new Map<string, W>(),
    zones: new Map<string, W>(),
    certificates: new Map<string, W>(),
    keys: new Map<string, W>(),
    attempts: new Set<string>(),
    credentials: new Map<string, W>(),
    files: new Map<string, Map<string, W>>(),
    events: [] as W[],
    listeners: new Set<(event: W) => void>(),
    controls: [{ name: "control-1", at: "127.0.0.1" }],
    members: [
      {
        node: { worker: { name: "worker-1", at: "10.0.0.11" } },
        membership: "MEMBERSHIP_SERVING",
        placement: "PLACEMENT_INCLUDED",
        health: "HEALTH_ALIVE",
        cpus: 8,
        memory_total: 32 * 1024 ** 3,
        memory_in_use: 10 * 1024 ** 3,
        memory_reclaimable: 3 * 1024 ** 3,
        memory_given: 40 * 1024 ** 3,
        pool: 64 * 1024 ** 3,
        pool_free: 48 * 1024 ** 3,
        memory_put_away: 2 * 1024 ** 3,
        put_away_room: 30 * 1024 ** 3,
        disk: 1024 ** 4,
        disk_used: 200 * 1024 ** 3,
        disk_unpushed: 12 * 1024 ** 3,
        disk_cached: 150 * 1024 ** 3,
        overcommit: { times: 1.5 },
      },
      { node: { worker: { name: "worker-2", at: "10.0.0.12" } }, membership: "MEMBERSHIP_SERVING", placement: "PLACEMENT_INCLUDED", health: "HEALTH_ALIVE" },
      { node: { ingress: { name: "ingress-1", at: "10.0.0.21" } }, membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE" },
    ] as W[],
  };
  let nextAddress = 2;

  const happen = (event: W) => {
    const full = { at: state.events.length + 1, time: now(), ...event };
    state.events.push(full);
    for (const listener of state.listeners) listener(full);
  };

  const get = (kind: string, map: Map<string, W>, id: string): W => {
    const found = map.get(id);
    if (!found) throw kind === "port" ? missing(kind, id, "no such public port") : missing(kind, id);
    return found;
  };

  const machine = (id: string) => get("machine", state.machines, id);
  const inDoubt = (disks: string[]) => {
    const doubted = disks.find((id) => state.disks.get(id)?.["doubtful"]);
    if (doubted !== undefined) throw new Failed("conflict", "what the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer holds", { disk: doubted }, "virtax.cluster.DiskInDoubt");
  };
  const disk = (id: string) => get("disk", state.disks, id);

  const pointSettles = 20;
  const settling = new Set<ReturnType<typeof setTimeout>>();
  const settled = async (done: () => boolean): Promise<void> => {
    while (!done()) await new Promise((later) => setTimeout(later, 2));
  };
  const neverMade = (id: string): string | undefined => {
    const kept = state.disks.get(id);
    if (kept?.["failed"] !== undefined) return kept["failed"];
    const of = [...state.points.values()].find((point: W) => point["failed"] !== undefined && point["disks"].some((frozen: W) => frozen["disk"] === id));
    return of?.["failed"];
  };
  const store = (id: string) => {
    const found = state.stores.get(id);
    if (!found) throw new Failed("missing", "no such secret store", { store: id });
    return found;
  };
  const credential = (id: string) => {
    const found = state.credentials.get(id);
    if (!found) throw new Failed("missing", "no such registry credential", { credential: id });
    return found;
  };
  const secretValue = (ref: W): Uint8Array => {
    const value = state.stores.get(ref["store"])?.["secrets"].includes(ref["name"]) ? state.values.get(`${ref["store"]}/${ref["name"]}`) : undefined;
    if (value === undefined) throw new Failed("missing", "no such secret", { secret: ref });
    return value;
  };
  const secretOf = (ref: W) => {
    const s = store(ref["store"]);
    if (!s["secrets"].includes(ref["name"])) throw new Failed("missing", "no such secret", { secret: ref });
  };
  const referred = (storeId: string, name?: string) =>
    [...state.credentials.values()].some((one) => one["secret"]?.["store"] === storeId && (name === undefined || one["secret"]["name"] === name));
  const seen = (storeId: string, name: string): W => ({
    store: storeId,
    name,
    ...(state.set.has(`${storeId}/${name}`) ? { set: state.set.get(`${storeId}/${name}`) } : {}),
    used_by: [
      ...[...state.machines.values()]
        .filter((m) => Object.values(m["inside"]?.["environment"]?.["env"] ?? {}).some((value: any) => value?.["secret"]?.["store"] === storeId && value["secret"]["name"] === name))
        .map((m) => m["id"]),
      ...[...state.credentials.values()].filter((one) => one["secret"]?.["store"] === storeId && one["secret"]["name"] === name).map((one) => one["id"]),
    ],
  });
  const running = (m: W, ...phases: string[]) => {
    if (!phases.includes(m["phase"])) throw new Failed("conflict", "the machine cannot do this in the phase it is in", { phase: m["phase"] });
  };
  const oci = (m: W) => {
    if (m["shape"]["kind"] === "KIND_EFI") throw new Failed("conflict", "nothing of virtax runs inside an efi machine", { machine: m["id"] });
  };
  const files = (id: string) => {
    let found = state.files.get(id);
    if (!found) {
      found = new Map([
        ["/", { type: "ENTRY_TYPE_DIRECTORY" }],
        ["/tmp", { type: "ENTRY_TYPE_DIRECTORY" }],
      ]);
      state.files.set(id, found);
    }
    return found;
  };

  const newDisk = (request: W, extra: W): W => {
    const made = { id: newId("dsk"), size: 0, ready: true, frozen: false, says: null, ...describedOf(request), made: now(), ...extra };
    state.disks.set(made.id, made);
    happen({ disk_created: { disk: made.id } });
    return made;
  };

  const usedBy = (diskId: string): W | undefined =>
    [...state.machines.values()].find((m) => m["shape"]["devices"].some((device: W) => device["block"]?.["disk"] === diskId));

  const plugDevice = (m: W, device: W) => {
    if (m["shape"]["devices"].some((other: W) => (other["block"] ?? other["net"])["name"] === (device["block"] ?? device["net"])["name"])) {
      throw new Failed("conflict", "the machine has a block or a net of this name already", { name: (device["block"] ?? device["net"])["name"] });
    }
    if (device["block"]) {
      const d = disk(device["block"]["disk"]);
      if (d["frozen"]) throw new Failed("conflict", "a frozen disk can be copied, and no machine can have it as a block", { disk: d["id"] });
      const user = usedBy(d["id"]);
      if (user) throw new Failed("conflict", "a machine has the disk as a block", { disk: d["id"], machine: user["id"] });
      m["shape"]["devices"].push({ block: { name: device["block"]["name"], disk: d["id"], ...(device["block"]["mount_at"] ? { mount_at: device["block"]["mount_at"] } : {}) } });
    } else {
      const net = device["net"];
      get("network", state.networks, net["network"]);
      const address = net["address"] ?? `10.232.0.${nextAddress++}`;
      for (const other of state.machines.values()) {
        if (other["shape"]["devices"].some((d: W) => d["net"]?.["address"] === address)) throw new Failed("conflict", "another net in the cluster has the address", { address });
      }
      m["shape"]["devices"].push({ net: { name: net["name"], network: net["network"], address, egress: net["egress"] ?? { everything: true }, names: (net["names"] ?? []).map((name: string) => internalName(name) ?? name) } });
    }
  };

  const givenAddressesFit = (devices: W[]) => {
    for (const device of devices) {
      const given: string | undefined = device?.["net"]?.["address"];
      if (!given) continue;
      const range: string = state.networks.get(device["net"]["network"])?.["range"] ?? ADDRESSES;
      const [first, last] = block(range);
      const at = isIP(given) === 4 ? given.split(".").reduce((all, part) => all * 256 + Number(part), 0) : -1;
      if (at < first + 2 || at >= last) throw new Failed("invalid", "the address is not one of the network's range", { address: given, range }, "virtax.machine.NotOfTheNetwork");
    }
  };

  const setPhase = (m: W, phase: string) => {
    if (m["phase"] !== phase) happen({ machine_phase: { machine: m["id"], from: m["phase"], to: phase } });
    m["phase"] = phase;
    m["wanted"] = phase;
    return { machine: m["id"], wanted: phase };
  };

  const capture = (m: W, request: W): W => {
    const disks: W[] = [];
    for (const device of m["shape"]["devices"]) {
      if (!device["block"]) continue;
      const source = disk(device["block"]["disk"]);
      const frozen = { ...source, id: newId("dsk"), frozen: true, ready: false, made: now() };
      state.disks.set(frozen["id"], frozen);
      disks.push({ name: device["block"]["name"], disk: frozen["id"] });
    }
    const point: W = { id: newId("pnt"), of: m["id"], shape: structuredClone(m["shape"]), disks, ready: false, ...inherit(request, m), made: now(), inside: m["inside"] };
    state.points.set(point.id, point);
    settling.add(
      setTimeout(() => {
        if (point["failed"] !== undefined) return;
        point["ready"] = true;
        for (const frozen of disks) {
          const kept = state.disks.get(frozen["disk"]);
          if (kept !== undefined) kept["ready"] = true;
        }
      }, pointSettles),
    );
    happen({ point_captured: { point: point.id, of: m["id"] } });
    return point;
  };

  const issuers = ["internal", "letsencrypt-dns", "letsencrypt-http"];
  const certificateFor = (hostnames: string[], issuer: string, request: W): W => {
    if (issuer === "letsencrypt-http" && hostnames.some((name) => name.startsWith("*."))) {
      throw new Failed("invalid", "an ACME issuer proving over HTTP cannot get a certificate for a wildcard", { hostname: hostnames.find((name) => name.startsWith("*."))! });
    }
    if (!issuers.includes(issuer)) throw new Failed("missing", "the configuration has no such issuer", { issuer });
    const certificate = { id: newId("crt"), hostnames, issuer: { issuer }, state: "STATE_ISSUED", expires: { seconds: Math.floor(Date.now() / 1000) + 90 * 86400, nanos: 0 }, ...describedOf(request), made: now() };
    state.certificates.set(certificate.id, certificate);
    return certificate;
  };

  const covers = (certificate: W, name: string) =>
    certificate["hostnames"].some((covered: string) => covered === name || (covered.startsWith("*.") && name.endsWith(covered.slice(1)) && !name.slice(0, -covered.length + 1).includes(".")));

  const ranges = [
    { name: "public", use: "RANGE_USE_PORTS", blocks: ["198.51.100.0/29"], only: [{ from: 2000, to: 39999 }, { from: 61000, to: 65535 }], held: [0, 1, 2, 3, 4, 5, 6, 7].map((n) => ({ address: `198.51.100.${n}`, by: "ingress-1" })) },
    { name: "web", use: "RANGE_USE_HOSTS", blocks: ["203.0.113.10/32"], held: [{ address: "203.0.113.10", by: "ingress-1" }] },
  ];

  const taken = (address: string, port: number, protocol: string) =>
    [...state.ports.values(), ...state.gateways.values()].some((p) => p["address"] === address && p["port"] === port && (p["protocol"] ?? "PROTOCOL_TCP") === protocol);

  const allGiven = (method: string, request: W) => {
    const missing = leftOutOf(method, request);
    if (missing !== undefined) throw new Failed("invalid", `the request leaves out ${missing}`, { field: missing }, "virtax.NotGiven");
  };
  const notAPort = (fields: W) => new Failed("invalid", "this is not a port, or not a span of ports", fields, "virtax.control.port.NotAPort");
  const askedAPort = (request: W) => {
    const asked: W | null = request["port"];
    if (asked?.["port_or_range"] === "port" && asked["port"] > 65535) throw notAPort({ port: asked["port"] });
    if (asked?.["port_or_range"] === "ports") {
      const { from, to } = asked["ports"];
      if (from > 65535 || to > 65535 || from > to) throw notAPort({ ports: { from, to } });
    }
  };
  const pointedAPort = (to: W | null) => {
    if (to && to["port"] > 65535) throw notAPort({ port: to["port"] });
  };
  const aBlock = (text: string): boolean => {
    const [address, length, ...more] = text.split("/");
    const family = isIP(address ?? "");
    if (more.length > 0 || family === 0) return false;
    return length === undefined || (/^\d+$/.test(length) && Number(length) <= (family === 4 ? 32 : 128));
  };
  const blocksOf = (request: W): string[] => {
    const blocks: string[] = request["from"]?.["blocks"] ?? [];
    const wrong = blocks.find((block) => !aBlock(block));
    if (wrong !== undefined) throw new Failed("invalid", "this is not a block of addresses", { block: wrong }, "virtax.cluster.NotABlock");
    return blocks;
  };
  const notAKey = () => new Failed("invalid", "this is not a public key in OpenSSH's form", {}, "virtax.cluster.NotAKey");
  const fromWithin = (request: W) => {
    if ((request["from"]?.["blocks"] ?? []).length > 16) throw new Failed("invalid", "a name, a label or a tag is longer than it may be, or there are too many of something", { what: "WHAT_FROM" }, "virtax.machine.OverLimit");
  };
  const rangeOf = (request: W) => {
    const range = ranges.find((r) => r.name === request["range"]);
    if (!range) throw new Failed("missing", "no such range", { range: request["range"] });
    return range;
  };
  type Span = { from: number; to: number };
  const spanOf = (from: unknown, to: unknown): Span => {
    portNumber(from);
    portNumber(to);
    if ((from as number) > (to as number)) throw new Failed("invalid", "the change does not carry what applying it needs", { what: "a span of ports whose first is not after its last" }, "virtax.cluster.Malformed");
    return { from: from as number, to: to as number };
  };
  const allocate = (range: (typeof ranges)[number], request: W, protocol: string): { address: string; port: number } => {
    if (range.use !== "RANGE_USE_PORTS") throw new Failed("invalid", "the range's addresses are for hosts, and none of their ports is given out", { range: range.name });
    const given: Span[] = range.only ?? [{ from: 1, to: 65535 }];
    const asked: W | null = request["port"];
    let wanted: Span[];
    if (asked?.["port_or_range"] === "port") {
      portNumber(asked["port"]);
      const port: number = asked["port"];
      if (!given.some((span) => span.from <= port && port <= span.to)) throw new Failed("invalid", "the range never gives out this port", { range: range.name, port }, "virtax.cluster.PortNotGiven");
      wanted = [{ from: port, to: port }];
    } else if (asked?.["port_or_range"] === "ports") {
      const span = spanOf(asked["ports"]["from"], asked["ports"]["to"]);
      wanted = given.flatMap((within) => {
        const from = Math.max(within.from, span.from);
        const to = Math.min(within.to, span.to);
        return from <= to ? [{ from, to }] : [];
      });
    } else {
      wanted = given;
    }
    const addresses = range.held.map((held) => held.address);
    if (request["address"] !== undefined && request["address"] !== null && !addresses.includes(request["address"])) {
      throw new Failed("invalid", "the address is not one of the range's", { address: request["address"] });
    }
    const candidates = request["address"] ? [request["address"]] : addresses;
    for (const address of candidates) for (const { from, to } of wanted) for (let port = from; port <= to; port++) if (!taken(address, port, protocol)) return { address, port };
    if (asked?.["port_or_range"] === "port") throw new Failed("conflict", "the port is taken", { port: asked["port"], ...(request["address"] ? { address: request["address"] } : {}) });
    throw new Failed("exhausted", "no port is free", request["address"] ? { address: request["address"] } : {});
  };

  const portNumber = (port: unknown) => {
    if (typeof port !== "number" || !Number.isInteger(port) || port < 1 || port > 65535) {
      throw new Failed("invalid", "the change does not carry what applying it needs", { what: "a port from 1 to 65535" }, "virtax.cluster.Malformed");
    }
  };
  /** Whether a net is on a connected network, which the outside reaches through its fabric and never through the cluster's ingress nodes. */
  const onConnected = (net: W | undefined): boolean => net !== undefined && state.networks.get(net["network"])?.["extern"] !== undefined;
  const netConnected = (m: W, net: W) => new Failed("conflict", "the net is on a connected network, which the outside reaches through the fabric it is connected to", { machine: m["id"], net: net["name"] }, "virtax.machine.NetConnected");
  /** What control refuses of a host or an SSH gateway pointed at a machine (cluster/src/apply/public.rs first_not_connected): they reach it by its first net. */
  const firstNotConnected = (m: W) => {
    const first: W | undefined = m["shape"]["devices"].find((device: W) => device["net"])?.["net"];
    if (first !== undefined && onConnected(first)) throw netConnected(m, first);
  };

  const target = (to: W | null): W | null => {
    if (!to) return null;
    const m = machine(to["machine"]);
    const net: W | undefined = m["shape"]["devices"].find((device: W) => device["net"]?.["name"] === to["net"])?.["net"];
    if (to["net"] !== undefined && net === undefined) {
      throw new Failed("missing", "the machine has no block or net of this name", { name: to["net"] });
    }
    if (net !== undefined && onConnected(net)) throw netConnected(m, net);
    portNumber(to["port"]);
    return to;
  };

  const zoneOf = (hostname: string) => [...state.zones.values()].find((zone) => hostname === zone["domain"] || hostname.endsWith(`.${zone["domain"]}`));

  const hostDns = (hostname: string): W => {
    const zone = zoneOf(hostname.replace(/^\*\./, "x."));
    return zone ? { cluster: { zone: zone["id"] } } : { owner: { addresses: ["203.0.113.10"] } };
  };

  const listOf = (map: Map<string, W>, request: W, extra: (thing: W) => boolean = () => true) => [...map.values()].filter((thing) => matches(thing, request) && extra(thing));

  const shell = (call: any, command: string[], terminal: boolean) => {
    if (!terminal) {
      call.write({ output: encoder.encode(command.join(" ") === "uname -a" ? "Linux fake 6.18.0 x86_64 GNU/Linux\n" : `${command.join(" ")}\n`) });
      call.write({ exited: { code: 0 } });
      call.end();
      return;
    }
    let typed = "";
    call.on("data", (request: W) => {
      if (request["start"]) return;
      const t: W = request["typed"] ?? {};
      if (t["bytes"]) {
        const text = decoder.decode(t["bytes"]);
        typed += text;
        if (terminal) {
          for (const line of text.split("\n")) {
            if (line.startsWith("echo ")) call.write({ output: encoder.encode(`${line.slice(5)}\n`) });
            if (line === "exit") {
              call.write({ exited: { code: 0 } });
              call.end();
            }
          }
        }
      } else if (t["end"]) {
        call.write({ output: encoder.encode(command.join(" ") === "uname -a" ? "Linux fake 6.18.0 x86_64 GNU/Linux\n" : `${command.join(" ")}\n`) });
        if (typed !== "") call.write({ errors: encoder.encode(typed) });
        call.write({ exited: { code: 0 } });
        call.end();
      } else if (t["signal"]) {
        call.write({ exited: { signal: t["signal"].replace("SIGNAL_", "") } });
        call.end();
      }
    });
  };

  /** Commands kept under a name, by machine and name, as init keeps them: the call that has each now, and how to run it again for a caller that joins. */
  const kept = new Map<string, { call: any; command: string[]; terminal: boolean }>();

  const bytesOf = (said: string | Uint8Array) => (typeof said === "string" ? encoder.encode(said) : said);

  const run = (call: any, machine: string, exec: W) => {
    const input: Uint8Array[] = [];
    let ran = false;
    const finish = async () => {
      if (ran) return;
      ran = true;
      try {
        const answered = await scripted!(
          {
            machine,
            command: exec["command"] ?? [],
            env: exec["env"] ?? {},
            ...(exec["user"] ? { user: exec["user"] } : {}),
            ...(exec["cwd"] ? { cwd: exec["cwd"] } : {}),
            terminal: Boolean(exec["terminal"]),
            input: Buffer.concat(input),
          },
          files(machine),
        );
        if (answered.output !== undefined) call.write({ output: bytesOf(answered.output) });
        if (answered.errors !== undefined) call.write({ errors: bytesOf(answered.errors) });
        call.write({ exited: answered.signal !== undefined ? { signal: answered.signal } : { code: answered.code ?? 0 } });
      } catch (error) {
        call.write({ errors: encoder.encode(`${error instanceof Error ? error.message : String(error)}\n`) });
        call.write({ exited: { code: 1 } });
      }
      call.end();
    };
    call.on("data", (request: W) => {
      const typed: W = request["typed"] ?? {};
      if (typed["bytes"]) input.push(typed["bytes"]);
      else if (typed["end"]) void finish();
    });
    call.on("end", () => void finish());
  };

  const handlers: Handlers = {
    "Cluster.Nodes": () => ({ controls: state.controls, members: state.members, leader: "control-1" }),
    "Cluster.Version": () => ({ build: "fake", differing: [] }),
    // A license and usage reports as a cluster answers them before clusters are given an id: no id and no license;
    // a text that is not a license is not taken, and one that may be is refused for rules not agreed, as control
    // proposes no license yet. The fake checks no signature: a text that begins virtax-lic1_ is taken for one.
    "License.Get": () => ({ none: {} }),
    "License.Install": ({ request }) => {
      if (!String(request["text"]).trim().startsWith("virtax-lic1_")) {
        throw new Failed("invalid", "the text is not a license this cluster takes", { why: "REJECTION_NOT_A_LICENSE" }, "virtax.control.license.NotTaken");
      }
      throw new Failed("unavailable", "the cluster's nodes do not all run a build that can do this yet", { needs: 6, agreed: 1, waits_for: ["control-1"] }, "virtax.control.machine.RulesNotAgreed");
    },
    "License.Remove": () => {
      throw new Failed("missing", "the cluster has no license", {}, "virtax.control.license.NoLicense");
    },
    "UsageReports.Get": () => ({ sent: false, because: "BECAUSE_NO_CLUSTER_ID" }),
    "Cluster.Totals": () => ({
      workers: state.members.filter((member: W) => member["node"]["worker"]).length,
      machines: state.machines.size,
      cpus: state.members.reduce((all: number, member: W) => all + (member["cpus"] ?? 0), 0),
      memory: state.members.reduce((all: number, member: W) => all + (member["memory_total"] ?? 0), 0),
      memory_used: state.members.reduce((all: number, member: W) => all + (member["memory_in_use"] ?? 0), 0),
      pool: 64 * 1024 ** 3,
      pool_used: 16 * 1024 ** 3,
    }),
    "Cluster.Pool": () => ({
      volumes: [
        {
          volume: "pool-0",
          size: 4 * 1024 ** 4,
          used: 100 * 1024 ** 3,
          handed: 128 * 1024 ** 3,
          by: [
            { node: "worker-1", handed: 64 * 1024 ** 3, used: 60 * 1024 ** 3 },
            { node: "worker-2", handed: 64 * 1024 ** 3, used: 40 * 1024 ** 3 },
          ],
        },
      ],
      reserve: 256 * 1024 ** 3,
    }),
    "Cluster.Node": ({ request }) => {
      const control = state.controls.find((c: W) => c["name"] === request["node"]);
      if (control) return { control };
      const member = state.members.find((m: W) => (m["node"]["worker"] ?? m["node"]["ingress"])["name"] === request["node"]);
      if (!member) throw new Failed("missing", "no such node", { node: request["node"] });
      return { member };
    },
    "Cluster.Join": ({ request }) => {
      const member = { node: request["node"], membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE", ...(request["node"]["worker"] ? { placement: "PLACEMENT_INCLUDED" } : {}) };
      state.members.push(member);
      happen({ node_joined: { node: (request["node"]["worker"] ?? request["node"]["ingress"])["name"] } });
      return member;
    },
    "Cluster.Drain": ({ request }) => {
      const member = state.members.find((m: W) => m["node"]["worker"]?.["name"] === request["node"]);
      if (!member) throw new Failed("missing", "no such node", { node: request["node"] });
      member["membership"] = "MEMBERSHIP_DRAINED";
      for (const m of state.machines.values()) if (m["on"] === request["node"]) m["on"] = request["node"] === "worker-1" ? "worker-2" : "worker-1";
      happen({ node_membership: { node: request["node"], to: "TO_DRAINING" } });
      happen({ node_membership: { node: request["node"], to: "TO_DRAINED" } });
      return { ...member, membership: "MEMBERSHIP_DRAINING" };
    },
    "Cluster.Undrain": ({ request }) => {
      const member = state.members.find((m: W) => m["node"]["worker"]?.["name"] === request["node"]);
      if (!member) throw new Failed("missing", "no such node", { node: request["node"] });
      member["membership"] = "MEMBERSHIP_SERVING";
      return member;
    },
    "Cluster.Exclude": ({ request }) => {
      const member = state.members.find((m: W) => m["node"]["worker"]?.["name"] === request["node"]);
      if (!member) throw new Failed("invalid", "the node is not a worker", { node: request["node"] });
      member["placement"] = "PLACEMENT_EXCLUDED";
      return member;
    },
    "Cluster.Include": ({ request }) => {
      const member = state.members.find((m: W) => m["node"]["worker"]?.["name"] === request["node"]);
      if (!member) throw new Failed("invalid", "the node is not a worker", { node: request["node"] });
      member["placement"] = "PLACEMENT_INCLUDED";
      return member;
    },
    "Cluster.Leave": ({ request }) => {
      const index = state.members.findIndex((m: W) => (m["node"]["worker"] ?? m["node"]["ingress"])["name"] === request["node"]);
      if (index < 0) throw new Failed("missing", "no such node", { node: request["node"] });
      if (state.members[index]["node"]["worker"] && state.members[index]["membership"] !== "MEMBERSHIP_DRAINED") {
        throw new Failed("conflict", "the worker still has machines on it", { node: request["node"] });
      }
      state.members.splice(index, 1);
      happen({ node_left: { node: request["node"] } });
      return { left: request["node"] };
    },
    "Cluster.Leadership": (call) => {
      call.write({ leader: state.controls[0] });
    },
    "Cluster.Events": (call) =>
      new Promise<void>((resolve) => {
        const request: W = call.request;
        const about = (event: W) => {
          const body: W = Object.values(event).find((value) => value && typeof value === "object" && !("seconds" in value)) ?? {};
          if (request["machine"] && body["machine"] !== request["machine"] && body["of"] !== request["machine"] && body["id"] !== request["machine"]) return false;
          if (request["node"] && body["node"] !== request["node"]) return false;
          return true;
        };
        const after = request["after"] ?? (request["machine"] || request["node"] ? state.events.length : state.events.length);
        for (const event of state.events.slice(after)) if (about(event)) call.write(event);
        if (request["follow"] === false) return resolve();
        const listener = (event: W) => {
          if (about(event)) call.write(event);
        };
        state.listeners.add(listener);
        call.on("cancelled", () => {
          state.listeners.delete(listener);
          resolve();
        });
      }),

    "Network.Create": ({ request }) => {
      const range: string | undefined = request["range"] ?? undefined;
      const evpn: W | undefined = request["extern"]?.["evpn"] ?? undefined;
      // A network's scope: the cluster's own, or the routed network a connected one is part of (machine/model.ts scope).
      const scope = (network: W) => network["extern"]?.["evpn"]?.["vni"] ?? "cluster";
      // In control's order: the routed network's form at its door (fabric.rs evpn_form), then where the change is applied (apply.rs create_network) the name, labels and tags, the range given, the range free in its scope, then clear of the cluster's own addresses.
      // What the cluster's configuration reserves of a fabric (ReservedInTheFabric) is not judged: this control has no configuration.
      if (evpn !== undefined) {
        const vni = Number(evpn["vni"] ?? 0);
        if (!(vni >= 1 && vni <= 16777215)) throw new Failed("invalid", "this is not a number a fabric knows a routed network by", { vni }, "virtax.machine.NotAVni");
        targetsGiven(evpn["import"] ?? [], "MISSING_IMPORT");
        targetsGiven(evpn["export"] ?? [], "MISSING_EXPORT");
      }
      limited(request["described"]);
      if (evpn !== undefined) {
        if (range === undefined) throw new Failed("invalid", "a connected network needs a range of its own", {}, "virtax.machine.NoRangeGiven");
      }
      if (range !== undefined) {
        const taken = [...state.networks.values()].find((other) => scope(other) === (evpn?.["vni"] ?? "cluster") && other["range"] !== undefined && overlap(other["range"], range));
        if (taken !== undefined) throw new Failed("conflict", "the range shares addresses with another network's range, or holds an address a net already has", { range, network: taken["id"] });
      }
      if (evpn !== undefined && range !== undefined && overlap(range, ownAddresses)) {
        throw new Failed("invalid", "the range of a connected network shares addresses with the addresses the cluster gives its own machines", { range, addresses: ownAddresses }, "virtax.machine.InOwnAddresses");
      }
      const network = {
        id: newId("net"),
        ...describedOf(request),
        made: now(),
        ...(range !== undefined ? { range } : {}),
        ...(evpn !== undefined ? { extern: { evpn: { vni: evpn["vni"], import: evpn["import"] ?? [], export: evpn["export"] ?? [], routes: { learned: 0, announced: 0 }, sessions: { up: 0, of: 0 } } } } : {}),
      };
      state.networks.set(network.id, network);
      happen({ network_created: { network: network.id } });
      return network;
    },
    "Network.Get": ({ request }) => get("network", state.networks, request["network"]),
    "Network.List": ({ request }) => ({ networks: listOf(state.networks, request) }),
    "Network.Update": ({ request }) => {
      // In control's order: the targets' form at its door (fabric.rs change_form), then where the change is applied the network, its name, labels and tags, then whether it is connected (apply.rs UpdateNetwork).
      const change: W | undefined = request["extern"]?.["evpn"] ?? undefined;
      if (change?.["import"]) targetsGiven(change["import"]["targets"] ?? [], "MISSING_IMPORT");
      if (change?.["export"]) targetsGiven(change["export"]["targets"] ?? [], "MISSING_EXPORT");
      const network = get("network", state.networks, request["network"]);
      limited(request["described"]);
      if (change !== undefined) {
        const evpn: W | undefined = network["extern"]?.["evpn"];
        if (evpn === undefined) throw new Failed("conflict", "the network is not connected to anything outside the cluster", { network: request["network"] }, "virtax.machine.NotConnected");
        if (change["import"]) evpn["import"] = change["import"]["targets"] ?? [];
        if (change["export"]) evpn["export"] = change["export"]["targets"] ?? [];
      }
      return redescribe(network, request);
    },
    "Network.Remove": ({ request }) => {
      get("network", state.networks, request["network"]);
      const using = [...state.machines.values()].filter((m: W) => (m["shape"]?.["devices"] ?? []).some((d: W) => d["net"]?.["network"] === request["network"]));
      if (using.length > 0) throw new Failed("conflict", "machines still have nets on the network", { network: request["network"] }, "virtax.machine.NetworkInUse");
      state.networks.delete(request["network"]);
      return { removed: request["network"] };
    },

    "Disk.Create": ({ request }) => newDisk(request, { size: request["size"] }),
    "Disk.FromImage": ({ request }) => {
      const reference: string = request["image"];
      if (request["credential"] && request["credentials"]) throw new Failed("invalid", "a disk from an image signs in with a credential or with a user name and a password, not both", {});
      if (request["credentials"]?.["secret"]) secretOf(request["credentials"]["secret"]);
      if (request["credential"]) {
        const saved = credential(request["credential"]);
        if (saved["registry"] !== registryOf(reference)) {
          throw new Failed("invalid", "the credential is for another registry than the image's", { credential: saved["id"], registry: saved["registry"], image: reference });
        }
      }
      const name = reference.split("/").pop()!.split(":")[0]!;
      return newDisk(request, {
        size: 1024 ** 3,
        says: { image: reference, command: [`/usr/bin/${name}`], args: [], env: { PATH: "/usr/local/bin:/usr/bin:/bin" }, workdir: "/" },
      });
    },
    "Disk.FromUrl": ({ request }) => newDisk(request, { size: 40 * 1024 ** 3 }),
    "Disk.Copy": ({ request }) => {
      const never = neverMade(request["disk"]);
      if (never !== undefined) throw new Failed("conflict", "the disk could not be made, and never becomes ready", { disk: request["disk"], why: never });
      if (disk(request["disk"])["ready"] === false) throw new Failed("conflict", "it is still being made", { disk: request["disk"] });
      const source = disk(request["disk"]);
      inDoubt([source["id"]]);
      return newDisk(request, { size: source["size"], says: source["says"], ...inherit(request, source) });
    },
    "Disk.Grow": ({ request }) => {
      const d = disk(request["disk"]);
      if (request["size"] < d["size"]) throw new Failed("invalid", "a disk can be made larger, never smaller", { size: request["size"] });
      d["size"] = request["size"];
      return d;
    },
    "Disk.Get": ({ request }) => disk(request["disk"]),
    "Disk.List": ({ request }) =>
      ({
        disks: listOf(state.disks, request, (d) => (request["frozen"] === undefined || d["frozen"] === request["frozen"]) && (!request["unused"] || !usedBy(d["id"]))),
      }),
    "Disk.Update": ({ request }) => redescribe(disk(request["disk"]), request),
    "Disk.Ready": async ({ request }) => {
      await settled(() => disk(request["disk"])["ready"] !== false || neverMade(request["disk"]) !== undefined);
      const never = neverMade(request["disk"]);
      return never === undefined ? disk(request["disk"]) : { ...disk(request["disk"]), failed: never };
    },
    "Disk.Remove": ({ request }) => {
      disk(request["disk"]);
      const user = usedBy(request["disk"]);
      if (user) throw new Failed("conflict", "a machine has the disk as a block", { disk: request["disk"], machine: user["id"] });
      state.disks.delete(request["disk"]);
      return { removed: request["disk"] };
    },

    // A net of a connected network is no different here: this control gives no net an address, so none is taken in a scope (AddressTaken), and it has no
    // fabric, so it places such a machine as any other rather than refuse it for want of an endpoint (NoRoom), which would leave every connected machine unplaceable.
    "Machine.Create": ({ request }) => {
      if (!request["start"]?.["from"]) throw new Failed("invalid", "the request leaves out start", { field: "start" }, "virtax.NotGiven");
      devicesWithin(request["devices"], (index) => `devices[${index}]`);
      limited(request["described"]);
      givenAddressesFit(request["devices"] ?? []);
      const start: W = request["start"];
      const m: W = {
        id: newId("mch"),
        on: request["on"] ?? "worker-1",
        phase: "PHASE_RUNNING",
        wanted: "PHASE_RUNNING",
        made: now(),
      };
      let bootDisk: string;
      if (start["from"] === "point") {
        const point = get("point", state.points, start["point"]["point"]);
        m["shape"] = { ...structuredClone(point["shape"]), devices: [] };
        m["inside"] = point["inside"];
        Object.assign(m, inherit(request, point));
        bootDisk = start["point"]["disk"];
        const names = new Set((request["devices"] ?? []).map((device: W) => (device["block"] ?? device["net"])["name"]));
        for (const device of point["shape"]["devices"]) {
          const name = (device["block"] ?? device["net"])["name"];
          if (name !== "boot" && !names.has(name)) throw new Failed("conflict", "the devices do not line up with the point the machine is to start from", { device: name });
        }
      } else {
        const from: W = start[start["from"]];
        bootDisk = from["disk"];
        const d = disk(bootDisk);
        m["shape"] = { cpus: from["size"]["cpus"], memory: from["size"]["memory"], most: from["size"]["most"] ?? { cpus: from["size"]["cpus"], memory: from["size"]["memory"] }, kind: start["from"] === "efi" ? "KIND_EFI" : "KIND_OCI", devices: [] };
        Object.assign(m, describedOf(request));
        if (start["from"] === "oci") {
          const inside: W = from["inside"] ?? {};
          const says: W = d["says"] ?? {};
          const run: W = inside["run"] ?? {};
          if (!(run["command"]?.length ?? 0) && !(says["command"]?.length ?? 0)) throw new Failed("invalid", "no command was given, and the boot disk was not made from an image that says what to run", { disk: bootDisk });
          for (const used of inside["services"] ?? []) {
            if (!["metrics"].includes(used["service"])) throw new Failed("missing", "the configuration has no such guest service", { service: used["service"] });
          }
          m["inside"] = {
            run: {
              command: run["command"]?.length ? run["command"] : says["command"],
              args: run["args"]?.length ? run["args"] : says["args"],
              ...(run["workdir"] ?? says["workdir"] ? { workdir: run["workdir"] ?? says["workdir"] } : {}),
              ...(run["user"] ?? says["user"] ? { user: run["user"] ?? says["user"] } : {}),
              ...(run["when_it_ends"] ? { when_it_ends: run["when_it_ends"] } : {}),
            },
            environment: inside["environment"] ?? { env: {}, env_from: [], files: [] },
            services: inside["services"] ?? [],
          };
          for (const name of inside["environment"]?.["env_from"] ?? []) store(name);
        }
      }
      plugDevice(m, { block: { name: "boot", disk: bootDisk } });
      for (const device of request["devices"] ?? []) {
        const name = (device["block"] ?? device["net"])["name"];
        if (m["shape"]["devices"].some((other: W) => (other["block"] ?? other["net"])["name"] === name)) throw new Failed("invalid", "two devices of a machine have the same name", { name });
        plugDevice(m, device);
      }
      state.machines.set(m["id"], m);
      happen({ machine_created: { machine: m["id"] } });
      return m;
    },
    "Machine.Get": ({ request }) => machine(request["machine"]),
    "Machine.List": ({ request }) => ({
      machines: listOf(state.machines, request, (m) =>
        (request["on"] === undefined || m["on"] === request["on"]) &&
        (request["phase"] === undefined || m["phase"] === request["phase"]) &&
        (request["kind"] === undefined || m["shape"]["kind"] === request["kind"]) &&
        (request["network"] === undefined || m["shape"]["devices"].some((d: W) => d["net"]?.["network"] === request["network"])) &&
        (request["disk"] === undefined || m["shape"]["devices"].some((d: W) => d["block"]?.["disk"] === request["disk"])),
      ),
    }),
    "Machine.Update": ({ request }) => redescribe(machine(request["machine"]), request),
    "Machine.Remove": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_STOPPED", "PHASE_HIBERNATED");
      const blocks = (m["shape"]["devices"] as W[]).filter((device) => device["block"]).map((device) => device["block"]);
      const left = [...blocks.filter((block) => block["name"] === "boot"), ...blocks.filter((block) => block["name"] !== "boot")].map((block) => block["disk"]);
      state.machines.delete(m["id"]);
      for (const p of state.ports.values()) if (p["to"]?.["machine"] === m["id"]) p["to"] = null;
      for (const h of state.hosts.values()) if (h["to"]?.["machine"] === m["id"]) h["to"] = null;
      for (const g of state.gateways.values()) if (g["to"] === m["id"]) delete g["to"];
      happen({ machine_removed: { machine: m["id"] } });
      return { removed: m["id"], left };
    },
    "Machine.Start": ({ request }) => {
      const m = machine(request["machine"]);
      inDoubt((m["shape"]["devices"] as W[]).filter((device) => device["block"]).map((device) => device["block"]["disk"]));
      running(m, "PHASE_STOPPED");
      return setPhase(m, "PHASE_RUNNING");
    },
    "Machine.Stop": ({ request }) => setPhase(machine(request["machine"]), "PHASE_STOPPED"),
    "Machine.Pause": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_RUNNING");
      return setPhase(m, "PHASE_PAUSED");
    },
    "Machine.Resume": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_PAUSED");
      return setPhase(m, "PHASE_RUNNING");
    },
    "Machine.Hibernate": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_RUNNING", "PHASE_PAUSED");
      delete m["on"];
      return setPhase(m, "PHASE_HIBERNATED");
    },
    "Machine.Wake": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_HIBERNATED");
      m["on"] = "worker-2";
      return setPhase(m, "PHASE_RUNNING");
    },
    "Machine.Capture": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_RUNNING", "PHASE_PAUSED", "PHASE_HIBERNATED");
      const { inside: _inside, ...point } = capture(m, request);
      return point;
    },
    "Machine.Move": ({ request }) => {
      const span = request["held_still_at_most"];
      if (span !== undefined && span !== null && Number(span) <= 0) throw new Failed("invalid", "the longest a machine may be held still is more than nothing", { held_still_at_most: Number(span) });
      const m = machine(request["machine"]);
      running(m, "PHASE_RUNNING");
      const to = request["to"] ?? (m["on"] === "worker-1" ? "worker-2" : "worker-1");
      happen({ machine_moved: { machine: m["id"], from: m["on"], to } });
      m["on"] = to;
      return m;
    },
    "Machine.Resize": ({ request }) => {
      const m = machine(request["machine"]);
      running(m, "PHASE_RUNNING");
      const cpus = request["cpus"] ?? m["shape"]["cpus"];
      const memory = request["memory"] ?? m["shape"]["memory"];
      if (cpus > m["shape"]["most"]["cpus"] || memory > m["shape"]["most"]["memory"]) throw new Failed("invalid", "more than the machine can be grown to", { most: m["shape"]["most"] });
      Object.assign(m["shape"], { cpus, memory });
      return m;
    },
    "Machine.Plug": ({ request }) => {
      devicesWithin([request["device"]], () => "device");
      givenAddressesFit([request["device"]]);
      const m = machine(request["machine"]);
      // A connected net may become a machine's first only while no host and no SSH gateway reaches the machine by it (cluster/src/apply.rs way_in_by_first_net).
      const net: W | undefined = request["device"]?.["net"];
      const reached = [...state.hosts.values()].some((h) => h["to"]?.["machine"] === m["id"]) || [...state.gateways.values()].some((g) => g["to"] === m["id"]);
      if (net !== undefined && onConnected(net) && reached && !m["shape"]["devices"].some((device: W) => device["net"])) throw netConnected(m, net);
      plugDevice(m, request["device"]);
      return m;
    },
    "Machine.Unplug": ({ request }) => {
      const m = machine(request["machine"]);
      if (request["name"] === "boot") throw new Failed("conflict", "a machine cannot lose the block it starts from", { block: "boot" });
      const index = m["shape"]["devices"].findIndex((d: W) => (d["block"] ?? d["net"])["name"] === request["name"]);
      if (index < 0) throw new Failed("missing", "the machine has no block or net of this name", { name: request["name"] });
      m["shape"]["devices"].splice(index, 1);
      return m;
    },
    "Machine.Egress": ({ request }) => {
      rulesWithin(request["egress"]);
      const m = machine(request["machine"]);
      const net = m["shape"]["devices"].find((d: W) => d["net"]?.["name"] === request["net"]);
      if (!net) throw new Failed("missing", "the machine has no block or net of this name", { name: request["net"] });
      net["net"]["egress"] = request["egress"];
      return m;
    },
    "Machine.Names": ({ request }) => {
      namesGiven(request["names"], "names");
      const names = namesWithin(request["names"]);
      const m = machine(request["machine"]);
      const net = m["shape"]["devices"].find((d: W) => d["net"]?.["name"] === request["net"]);
      if (!net) throw new Failed("missing", "the machine has no block or net of this name", { name: request["net"] });
      net["net"]["names"] = names;
      return m;
    },
    "Machine.Moving": (call) => {
      const m = machine(call.request["machine"]);
      if (!m["moving"]) throw new Failed("conflict", "the machine is not moving", { machine: m["id"] }, "virtax.machine.NotMoving");
      const going = { machine: m["id"], from: m["on"], to: m["moving"] };
      const memory = Number(m["shape"]["memory"]);
      call.write({ ...going, step: "STEP_PREPARING" });
      call.write({ ...going, step: "STEP_COPYING_MEMORY", round: 0, remaining: memory });
      call.write({ ...going, step: "STEP_COPYING_MEMORY", round: 1, remaining: memory / 64 });
      call.write({ ...going, step: "STEP_SWITCHING_OVER", round: 2, remaining: 0 });
      call.write({ ...going, step: "STEP_DONE", held_still: 40 });
    },
    "Machine.Console": (call) =>
      new Promise<void>((resolve, reject) => {
        call.sendMetadata(new grpc.Metadata());
        call.on("data", (request: W) => {
          if (request["machine"]) {
            try {
              machine(request["machine"]);
            } catch (error) {
              return reject(error);
            }
            call.write({ bytes: encoder.encode("login: ") });
          } else if (request["typed"]) call.write({ bytes: request["typed"]["bytes"] });
        });
        call.on("end", () => resolve());
        call.on("cancelled", () => resolve());
      }),

    "Point.Get": ({ request }) => {
      const { inside: _inside, ...point } = get("point", state.points, request["point"]);
      return point;
    },
    "Point.List": ({ request }) => ({
      points: listOf(state.points, request, (p) => request["of"] === undefined || p["of"] === request["of"]).map(({ inside: _inside, ...point }) => point),
    }),
    "Point.Update": ({ request }) => redescribe(get("point", state.points, request["point"]), request),
    "Point.Ready": async ({ request }) => {
      await settled(() => {
        const point = get("point", state.points, request["point"]);
        return point["ready"] !== false || point["failed"] !== undefined;
      });
      const { inside: _inside, ...point } = get("point", state.points, request["point"]);
      return point;
    },
    "Point.Remove": ({ request }) => {
      const point = get("point", state.points, request["point"]);
      for (const frozen of point["disks"]) state.disks.delete(frozen["disk"]);
      state.points.delete(request["point"]);
      return { removed: request["point"] };
    },

    "Secret.CreateStore": ({ request }) => {
      const made = { id: newId("sto"), secrets: Object.keys(request["secrets"] ?? {}), ...describedOf(request), made: now() };
      for (const [name, value] of Object.entries(request["secrets"] ?? {})) {
        state.values.set(`${made.id}/${name}`, value as Uint8Array);
        state.set.set(`${made.id}/${name}`, now());
      }
      state.stores.set(made.id, made);
      return made;
    },
    "Secret.GetStore": ({ request }) => store(request["store"]),
    "Secret.ListStores": ({ request }) => ({ stores: listOf(state.stores, request) }),
    "Secret.UpdateStore": ({ request }) => redescribe(store(request["store"]), request),
    "Secret.Set": ({ request }) => {
      const s = store(request["secret"]["store"]);
      if (!s["secrets"].includes(request["secret"]["name"])) s["secrets"].push(request["secret"]["name"]);
      state.values.set(`${s["id"]}/${request["secret"]["name"]}`, request["value"]);
      state.set.set(`${s["id"]}/${request["secret"]["name"]}`, now());
      return s;
    },
    "Secret.SetAll": ({ request }) => {
      const s = store(request["store"]);
      s["secrets"] = Object.keys(request["secrets"] ?? {});
      for (const name of s["secrets"]) state.set.set(`${s["id"]}/${name}`, now());
      return s;
    },
    "Secret.Remove": ({ request }) => {
      const s = store(request["secret"]["store"]);
      if (referred(s["id"], request["secret"]["name"])) throw new Failed("conflict", "something still refers to the secret", { secret: request["secret"] });
      if (!s["secrets"].includes(request["secret"]["name"])) throw new Failed("missing", "no such secret", { secret: request["secret"] });
      s["secrets"] = s["secrets"].filter((name: string) => name !== request["secret"]["name"]);
      return s;
    },
    "Secret.Get": ({ request }) => {
      const s = store(request["secret"]["store"]);
      if (!s["secrets"].includes(request["secret"]["name"])) throw new Failed("missing", "no such secret", { secret: request["secret"] });
      return seen(s["id"], request["secret"]["name"]);
    },
    "Secret.List": ({ request }) => {
      const s = store(request["store"]);
      return { secrets: s["secrets"].map((name: string) => seen(s["id"], name)) };
    },
    "Secret.RemoveStore": ({ request }) => {
      store(request["store"]);
      if (referred(request["store"])) throw new Failed("conflict", "something still refers to a secret in the store", { store: request["store"] });
      state.stores.delete(request["store"]);
      return { removed: request["store"] };
    },

    "RegistryCredential.Create": ({ request }) => {
      limited(request["described"]);
      if (request["secret"]) secretOf(request["secret"]);
      const made: W = { id: newId("rgc"), registry: registryNamed(request["registry"]), username: request["username"], ...describedOf(request), made: now() };
      if (request["secret"]) made["secret"] = { ...request["secret"] };
      state.credentials.set(made["id"], made);
      return made;
    },
    "RegistryCredential.Get": ({ request }) => credential(request["credential"]),
    "RegistryCredential.List": ({ request }) => ({
      credentials: listOf(state.credentials, request, (one) => !request["registry"] || one["registry"] === registryNamed(request["registry"])),
    }),
    "RegistryCredential.Update": ({ request }) => {
      const one = credential(request["credential"]);
      if (request["secret"]) secretOf(request["secret"]);
      if (request["username"]) one["username"] = request["username"];
      if (request["password"] === "secret") one["secret"] = { ...request["secret"] };
      if (request["password"] === "text") delete one["secret"];
      return redescribe(one, request);
    },
    "RegistryCredential.Remove": ({ request }) => {
      state.credentials.delete(request["credential"]);
      return { removed: request["credential"] };
    },

    "Inside.Exec": (call) =>
      new Promise<void>((resolve, reject) => {
        call.sendMetadata(new grpc.Metadata());
        call.once("data", (request: W) => {
          try {
            const m = machine(request["start"]["machine"]);
            oci(m);
            running(m, "PHASE_RUNNING");
          } catch (error) {
            return reject(error);
          }
          const exec: W = request["start"]["exec"];
          const named = exec["keep"] && exec["as"] ? `${request["start"]["machine"]}/${exec["as"]}` : undefined;
          if (named !== undefined) {
            if (kept.has(named)) {
              return reject(new Failed("conflict", "a command of that name runs in the machine already", { exec: exec["as"] }, "virtax.init.ExecNameTaken"));
            }
            kept.set(named, { call, command: exec["command"], terminal: Boolean(exec["terminal"]) });
            call.on("finish", () => {
              if (kept.get(named)?.call === call) kept.delete(named);
            });
          }
          if (scripted) run(call, request["start"]["machine"], exec);
          else shell(call, exec["command"], Boolean(exec["terminal"]));
          call.on("finish", () => resolve());
          call.on("cancelled", () => resolve());
        });
      }),
    "Inside.Join": (call) =>
      new Promise<void>((resolve, reject) => {
        call.sendMetadata(new grpc.Metadata());
        call.once("data", (request: W) => {
          const start: W = request["start"];
          try {
            const m = machine(start["machine"]);
            oci(m);
            running(m, "PHASE_RUNNING");
          } catch (error) {
            return reject(error);
          }
          const named = `${start["machine"]}/${start["exec"]}`;
          const had = kept.get(named);
          if (!had) return reject(new Failed("missing", "no command of that name is kept in the machine", { exec: start["exec"] }, "virtax.init.NoSuchExec"));
          had.call.write({ taken: {} });
          had.call.end();
          kept.set(named, { ...had, call });
          call.on("finish", () => {
            if (kept.get(named)?.call === call) kept.delete(named);
          });
          shell(call, had.command, true);
          call.on("finish", () => resolve());
          call.on("cancelled", () => resolve());
        });
      }),
    "Inside.Tunnel": (call) =>
      new Promise<void>((resolve, reject) => {
        call.sendMetadata(new grpc.Metadata());
        call.on("data", (request: W) => {
          if (request["start"]) {
            try {
              oci(machine(request["start"]["machine"]));
            } catch (error) {
              reject(error);
            }
          } else if (request["chunk"]) call.write({ bytes: request["chunk"]["bytes"] });
        });
        call.on("end", () => resolve());
        call.on("cancelled", () => resolve());
      }),
    "Inside.Logs": (call) => {
      const m = machine(call.request["machine"]);
      oci(m);
      const lines = ["starting", "listening on :8080", "ready"].slice(-(call.request["tail"] ?? 3));
      for (const line of lines) call.write({ at: now(), stream: "STREAM_OUTPUT", line });
    },
    "Inside.Call": (call) =>
      new Promise<void>((resolve) => {
        call.sendMetadata(new grpc.Metadata());
        const said: Uint8Array[] = [];
        call.on("data", (request: W) => {
          if (request["start"]) machine(request["start"]["machine"]);
          else if (request["chunk"]) said.push(request["chunk"]["bytes"]);
        });
        call.on("end", () => {
          call.write({ bytes: encoder.encode(`answer to ${said.reduce((sum, chunk) => sum + chunk.byteLength, 0)} bytes`) });
          resolve();
        });
      }),
    "Inside.Environment": ({ request }) => {
      const m = machine(request["machine"]);
      oci(m);
      for (const name of request["environment"]?.["env_from"] ?? []) store(name);
      m["inside"]["environment"] = request["environment"];
      return m;
    },
    "Inside.Services": ({ request }) => {
      const m = machine(request["machine"]);
      oci(m);
      for (const used of request["services"]) {
        if (used["service"] !== "metrics") throw new Failed("missing", "the configuration has no such guest service", { service: used["service"] });
      }
      m["inside"]["services"] = request["services"];
      return m;
    },

    "Fs.Write": (call) =>
      new Promise((resolve, reject) => {
        let start: W | undefined;
        const chunks: Uint8Array[] = [];
        call.on("data", (request: W) => {
          if (request["start"]) start = request["start"];
          else if (request["chunk"]) chunks.push(request["chunk"]["bytes"]);
        });
        call.on("end", () => {
          try {
            const m = machine(start!["machine"]);
            oci(m);
            const path = decoder.decode(start!["path"]);
            const bytes = Buffer.concat(chunks);
            const entry = { type: "ENTRY_TYPE_FILE", bytes, mode: start!["mode"] ?? 0o644, modified: now() };
            files(m["id"]).set(path, entry);
            resolve(entryOf(path, entry));
          } catch (error) {
            reject(error);
          }
        });
      }),
    "Fs.Read": (call) => {
      const path = decoder.decode(call.request["path"]);
      const entry = files(machine(call.request["machine"])["id"]).get(path);
      if (!entry) throw new Failed("missing", "nothing is at this path", { path: call.request["path"] });
      call.write({ entry: entryOf(path, entry) });
      call.write({ bytes: entry["bytes"] });
      call.write({ end: { sent: entry["bytes"].byteLength } });
    },
    "Fs.Stat": ({ request }) => {
      const path = decoder.decode(request["path"]);
      const entry = files(machine(request["machine"])["id"]).get(path);
      if (!entry) throw new Failed("missing", "nothing is at this path", { path: request["path"] });
      return entryOf(path, entry);
    },
    "Fs.List": (call) => {
      const dir = decoder.decode(call.request["path"]).replace(/\/$/, "");
      for (const [path, entry] of files(machine(call.request["machine"])["id"])) {
        if (path !== "/" && path.slice(0, path.lastIndexOf("/")) === dir) call.write(entryOf(path, entry));
      }
    },
    "Fs.Mkdir": ({ request }) => {
      const path = decoder.decode(request["path"]);
      const entry = { type: "ENTRY_TYPE_DIRECTORY", mode: request["mode"] ?? 0o755, modified: now() };
      files(machine(request["machine"])["id"]).set(path, entry);
      return entryOf(path, entry);
    },
    "Fs.Remove": ({ request }) => {
      files(machine(request["machine"])["id"]).delete(decoder.decode(request["path"]));
      return { removed: request["path"] };
    },
    "Fs.Rename": ({ request }) => {
      const all = files(machine(request["machine"])["id"]);
      const from = decoder.decode(request["from"]);
      const entry = all.get(from);
      if (!entry) throw new Failed("missing", "nothing is at this path", { path: request["from"] });
      all.delete(from);
      all.set(decoder.decode(request["to"]), entry);
      return entryOf(decoder.decode(request["to"]), entry);
    },
    "Fs.Realpath": ({ request }) => ({ path: request["path"] }),

    "Range.Get": ({ request }) => {
      const range = ranges.find((r) => r.name === request["range"]);
      if (!range) throw new Failed("missing", "no such range", { range: request["range"] });
      return range;
    },
    "Range.List": () => ({ ranges }),

    "Port.Allocate": ({ request }) => {
      askedAPort(request);
      pointedAPort(request["to"]);
      fromWithin(request);
      const from = blocksOf(request);
      const protocol = request["protocol"];
      const range = rangeOf(request);
      limited(request["described"]);
      const to = target(request["to"]);
      const { address, port } = allocate(range, request, protocol);
      const made = { id: newId("prt"), range: request["range"], address, port, protocol, to, from, ...describedOf(request), made: now() };
      state.ports.set(made.id, made);
      return made;
    },
    "Port.Get": ({ request }) => get("port", state.ports, request["port"]),
    "Port.List": ({ request }) => ({
      ports: listOf(state.ports, request, (p) => (request["range"] === undefined || p["range"] === request["range"]) && (request["machine"] === undefined || p["to"]?.["machine"] === request["machine"])),
    }),
    "Port.Update": ({ request }) => redescribe(get("port", state.ports, request["port"]), request),
    "Port.Point": ({ request }) => {
      pointedAPort(request["to"]);
      const p = get("port", state.ports, request["port"]);
      p["to"] = target(request["to"]);
      return p;
    },
    "Port.Allow": ({ request }) => {
      fromWithin(request);
      const from = blocksOf(request);
      const p = get("port", state.ports, request["port"]);
      p["from"] = from;
      return p;
    },
    "Port.Release": ({ request }) => {
      get("port", state.ports, request["port"]);
      state.ports.delete(request["port"]);
      return { released: request["port"] };
    },

    "Gateway.Create": ({ request }) => {
      askedAPort(request);
      fromWithin(request);
      blocksOf(request);
      const range = rangeOf(request);
      if ((request["keys"] ?? []).some((key: W) => !aKey(key["key"]))) throw notAKey();
      limited(request["described"]);
      if (request["to"]) {
        const m = machine(request["to"]);
        oci(m);
        firstNotConnected(m);
      }
      for (const key of request["keys"] ?? []) limited(key["name"] === undefined || key["name"] === null ? undefined : { name: key["name"] });
      const { address, port } = allocate(range, request, "PROTOCOL_TCP");
      const made = {
        id: newId("gtw"),
        range: request["range"],
        address,
        port,
        held: "ingress-1",
        ...(request["to"] ? { to: request["to"] } : {}),
        from: request["from"]?.["blocks"] ?? [],
        host_key: { key: "ssh-ed25519 AAAAfake", fingerprint: "SHA256:fake" },
        keys: (request["keys"] ?? []).map((key: W) => ({ id: newId("shk"), key: key["key"], fingerprint: "SHA256:key", users: key["users"], name: key["name"] ?? "", labels: {}, tags: [], made: now() })),
        ...describedOf(request),
        made: now(),
      };
      state.gateways.set(made.id, made);
      return made;
    },
    "Gateway.Get": ({ request }) => get("gateway", state.gateways, request["gateway"]),
    "Gateway.List": ({ request }) => {
      return {
        gateways: listOf(state.gateways, request, (g) => (request["range"] === undefined || g["range"] === request["range"]) && (request["machine"] === undefined || g["to"] === request["machine"])),
      };
    },
    "Gateway.Point": ({ request }) => {
      const g = get("gateway", state.gateways, request["gateway"]);
      if (request["to"]) {
        const m = machine(request["to"]);
        oci(m);
        firstNotConnected(m);
      }
      g["to"] = request["to"];
      return g;
    },
    "Gateway.Authorize": ({ request }) => {
      if (!aKey(request["key"])) throw notAKey();
      const g = get("gateway", state.gateways, request["gateway"]);
      const key = { id: newId("shk"), key: request["key"], fingerprint: "SHA256:key", users: request["users"], ...describedOf(request), made: now() };
      g["keys"].push(key);
      return key;
    },
    "Gateway.Revoke": ({ request }) => {
      const g = get("gateway", state.gateways, request["gateway"]);
      g["keys"] = g["keys"].filter((key: W) => key["id"] !== request["key"]);
      return { revoked: request["key"] };
    },
    "Gateway.Update": ({ request }) => redescribe(get("gateway", state.gateways, request["gateway"]), request),
    "Gateway.Allow": ({ request }) => {
      fromWithin(request);
      const from = blocksOf(request);
      const g = get("gateway", state.gateways, request["gateway"]);
      g["from"] = from;
      return g;
    },
    "Gateway.Remove": ({ request }) => {
      get("gateway", state.gateways, request["gateway"]);
      state.gateways.delete(request["gateway"]);
      return { removed: request["gateway"] };
    },

    "Host.Create": ({ request }) => {
      pointedAPort(request["to"]);
      fromWithin(request);
      const from = blocksOf(request);
      const mode = request["mode"] ?? "MODE_HTTP";
      const choice: W | null = request["certificate"];
      if (mode === "MODE_PASS" && choice) throw new Failed("invalid", "a host that passes TLS through has no certificate", {});
      const issuer: string | undefined = mode === "MODE_PASS" || choice?.["choice"] === "certificate" ? undefined : (choice?.["issuer"] ?? "letsencrypt-http");
      if (issuer !== undefined && !issuers.includes(issuer)) throw new Failed("missing", "the configuration has no such issuer", { issuer });
      limited(request["described"]);
      if ([...state.hosts.values()].some((h) => h["hostname"] === request["hostname"])) throw new Failed("conflict", "another host has this name in DNS", { hostname: request["hostname"] });
      if (request["to"]) {
        firstNotConnected(machine(request["to"]["machine"]));
        portNumber(request["to"]["port"]);
      }
      let certificate: string | undefined;
      if (issuer === undefined && choice?.["choice"] === "certificate") {
        const found = get("certificate", state.certificates, choice["certificate"]);
        if (!covers(found, request["hostname"])) throw new Failed("invalid", "the certificate does not cover the host's name in DNS", { certificate: found["id"], hostname: request["hostname"] });
        certificate = found["id"];
      } else if (issuer !== undefined) {
        const issued = certificateFor([request["hostname"]], issuer, {});
        issued["alone"] = true;
        certificate = issued["id"];
      }
      const made = {
        id: newId("hst"),
        hostname: request["hostname"],
        mode,
        to: request["to"] ?? null,
        ...(certificate ? { certificate } : {}),
        from,
        ...(request["proxy_protocol"] !== undefined ? { proxy_protocol: request["proxy_protocol"] } : {}),
        wakes: Boolean(request["wakes"]),
        ...hostDns(request["hostname"]),
        resolves: true,
        ready: true,
        ...describedOf(request),
        made: now(),
      };
      state.hosts.set(made.id, made);
      return made;
    },
    "Host.Get": ({ request }) => get("host", state.hosts, request["host"]),
    "Host.List": ({ request }) => ({
      hosts: listOf(state.hosts, request, (h) => (request["machine"] === undefined || h["to"]?.["machine"] === request["machine"]) && (request["certificate"] === undefined || h["certificate"] === request["certificate"])),
    }),
    "Host.Ready": ({ request }) => get("host", state.hosts, request["host"]),
    "Host.Point": ({ request }) => {
      pointedAPort(request["to"]);
      const h = get("host", state.hosts, request["host"]);
      if (request["to"]) {
        firstNotConnected(machine(request["to"]["machine"]));
        portNumber(request["to"]["port"]);
      }
      h["to"] = request["to"] ?? null;
      return h;
    },
    "Host.Allow": ({ request }) => {
      fromWithin(request);
      const from = blocksOf(request);
      const h = get("host", state.hosts, request["host"]);
      h["from"] = from;
      return h;
    },
    "Host.ProxyProtocol": ({ request }) => {
      const h = get("host", state.hosts, request["host"]);
      h["proxy_protocol"] = request["on"];
      return h;
    },
    "Host.Update": ({ request }) => redescribe(get("host", state.hosts, request["host"]), request),
    "Host.Certify": ({ request }) => {
      const h = get("host", state.hosts, request["host"]);
      const choice: W = request["certificate"];
      h["certificate"] = choice["choice"] === "certificate" ? get("certificate", state.certificates, choice["certificate"])["id"] : certificateFor([h["hostname"]], choice["issuer"], {})["id"];
      return h;
    },
    "Host.Remove": ({ request }) => {
      const host = get("host", state.hosts, request["host"]);
      if (host["certificate"] && state.certificates.get(host["certificate"])?.["alone"]) state.certificates.delete(host["certificate"]);
      state.hosts.delete(request["host"]);
      return { removed: request["host"] };
    },

    "Zone.Create": ({ request }) => {
      limited(request["described"]);
      const domain: string = request["domain"];
      const other = [...state.zones.values()].find((z) => domain === z["domain"] || domain.endsWith(`.${z["domain"]}`) || z["domain"].endsWith(`.${domain}`));
      if (other) throw new Failed("conflict", "another zone already covers this name, or a name under it", { zone: other["id"] });
      const made = { id: newId("zon"), domain, name_servers: ["ns1.virtax.example", "ns2.virtax.example"], delegated: false, records: [], ...describedOf(request), made: now() };
      state.zones.set(made.id, made);
      return made;
    },
    "Zone.Get": ({ request }) => get("zone", state.zones, request["zone"]),
    "Zone.List": ({ request }) => ({ zones: listOf(state.zones, request) }),
    "Zone.Set": ({ request }) => {
      const z = get("zone", state.zones, request["zone"]);
      z["records"] = z["records"].filter((r: W) => !(r["name"] === request["name"] && r["kind"] === request["kind"]));
      z["records"].push({ name: request["name"], kind: request["kind"], values: request["values"], ttl: request["ttl"], by: "BY_CALLER" });
      return z;
    },
    "Zone.Unset": ({ request }) => {
      const z = get("zone", state.zones, request["zone"]);
      const before = z["records"].length;
      z["records"] = z["records"].filter((r: W) => !(r["name"] === request["name"] && r["kind"] === request["kind"]));
      if (z["records"].length === before) throw new Failed("missing", "the zone has no such record", { name: request["name"], kind: request["kind"] });
      return z;
    },
    "Zone.Update": ({ request }) => redescribe(get("zone", state.zones, request["zone"]), request),
    "Zone.Remove": ({ request }) => {
      get("zone", state.zones, request["zone"]);
      state.zones.delete(request["zone"]);
      return { removed: request["zone"] };
    },

    "Issuer.List": () => ({
      issuers: [
        { ca: { name: "internal", certificate: "-----BEGIN CERTIFICATE-----", days: 90 } },
        { acme: { name: "letsencrypt-dns", directory: "https://acme-v02.api.letsencrypt.org/directory", challenges: ["CHALLENGE_DNS_01"] } },
        { acme: { name: "letsencrypt-http", directory: "https://acme-v02.api.letsencrypt.org/directory", challenges: ["CHALLENGE_HTTP_01"] } },
        { acme: { name: "letsencrypt", directory: "https://acme-v02.api.letsencrypt.org/directory", challenges: ["CHALLENGE_HTTP_01", "CHALLENGE_DNS_01"] } },
      ],
      default: "letsencrypt-http",
    }),
    "Issuer.Get": ({ request }) => {
      if (request["issuer"] !== "internal") throw new Failed("missing", "the configuration has no such issuer", { issuer: request["issuer"] });
      return { issuer: { ca: { name: "internal", certificate: "-----BEGIN CERTIFICATE-----", days: 90 } }, default: false };
    },

    "Certificate.Given": ({ request }) => {
      const read = readCertificate(secretValue(request["certificate"]), secretValue(request["key"]));
      if (read === undefined) throw new Failed("invalid", "the secrets do not hold a certificate and the key that goes with it", { certificate: request["certificate"], key: request["key"] });
      const made = { id: newId("crt"), hostnames: read.hostnames, secrets: { certificate: request["certificate"], key: request["key"] }, state: "STATE_ISSUED", expires: { seconds: read.expires, nanos: 0 }, ...describedOf(request), made: now() };
      state.certificates.set(made.id, made);
      return made;
    },
    "Certificate.Issue": ({ request }) => certificateFor(request["hostnames"], request["issuer"], request),
    "Certificate.Get": ({ request }) => get("certificate", state.certificates, request["certificate"]),
    "Certificate.Update": ({ request }) => redescribe(get("certificate", state.certificates, request["certificate"]), request),
    "Certificate.List": ({ request }) => ({
      certificates: listOf(state.certificates, request, (c) => (request["issuer"] === undefined || c["issuer"]?.["issuer"] === request["issuer"]) && (request["covering"] === undefined || covers(c, request["covering"]))),
    }),
    "Certificate.Ready": ({ request }) => get("certificate", state.certificates, request["certificate"]),
    "Certificate.Renew": ({ request }) => get("certificate", state.certificates, request["certificate"]),
    "Certificate.Remove": ({ request }) => {
      get("certificate", state.certificates, request["certificate"]);
      state.certificates.delete(request["certificate"]);
      return { removed: request["certificate"] };
    },

    "Access.Provider": () => ({ issuer: "https://accounts.virtax.example" }),
    "Access.Begin": () => {
      const attempt = newId("att");
      state.attempts.add(attempt);
      return { attempt, at: `https://accounts.virtax.example/auth?state=${attempt}` };
    },
    "Access.Finish": ({ request }) => {
      if (!state.attempts.delete(request["attempt"])) throw new Failed("missing", "no such sign-in is under way; it may have taken too long", {}, "virtax.control.access.NoSuchAttempt");
      if (!String(request["answer"]).includes("code=")) throw new Failed("invalid", "the provider's answer does not vouch for anyone", {}, "virtax.control.access.Refused");
      return { token: "session-token", person: { id: "person-1", email: "ada@example.com", name: "Ada" }, until: { seconds: Math.floor(Date.now() / 1000) + 30 * 86400, nanos: 0 } };
    },
    "Access.Pairing": (call) => {
      const proof = call.metadata.get("authorization")[0]?.toString();
      if (proof !== undefined && proof !== "Bearer session-token") throw new Failed("forbidden", "only a person who is signed in can do this, not an API key", {});
      if (call.request["code"] !== "ABCD-EFGH") throw new Failed("missing", "no program is waiting with this code; it may have taken too long", {}, "virtax.control.access.NoSuchPairing");
      return { what: "vx on build-7", since: now() };
    },
    "Access.GetKey": ({ request }) => {
      const key = state.keys.get(request["key"]);
      if (!key) throw new Failed("missing", "no such API key", { key: request["key"] }, "virtax.control.access.NoSuchKey");
      return key;
    },
    "Access.Pair": () => ({ pairing: "pairing-1", code: "ABCD-EFGH", at: "https://console.virtax.example/pair" }),
    "Access.Paired": () => ({ token: "session-token", person: { id: "person-1", email: "ada@example.com", name: "Ada" }, until: { seconds: Math.floor(Date.now() / 1000) + 30 * 86400, nanos: 0 } }),
    "Access.Me": (call) => {
      const proof = call.metadata.get("authorization")[0]?.toString() ?? "";
      if (proof === "") throw new Failed("forbidden", "the call does not prove who is calling", {});
      const person = { id: "person-1", email: "ada@example.com", name: "Ada" };
      return proof === "Bearer session-token" ? { person, session: true } : { person, key: "key_ofprogram" };
    },
    "Access.CreateKey": (call) => {
      const proof = call.metadata.get("authorization")[0]?.toString();
      if (proof !== undefined && proof !== "Bearer session-token") throw new Failed("forbidden", "only a person who is signed in can do this, not an API key", {});
      const key = { id: newId("key"), of: "person-1", made: now(), expires: call.request["expires"], ...describedOf(call.request) };
      state.keys.set(key.id, key);
      return { key, secret: `vx_${newId("vx")}` };
    },
    "Access.ListKeys": ({ request }) => ({ keys: listOf(state.keys, request) }),
    "Access.RevokeKey": ({ request }) => {
      if (!state.keys.delete(request["key"])) throw new Failed("missing", "no such API key", { key: request["key"] });
      return { revoked: request["key"] };
    },
    "Access.UpdateKey": ({ request }) => redescribe(get("key", state.keys, request["key"]), request),
    "Access.Approve": () => ({ approved: "person-1" }),
    "Access.SignOut": () => ({ signed_out: "person-1" }),

    "GuestService.Get": ({ request }) => {
      if (request["service"] !== "metrics") throw new Failed("missing", "the configuration has no such guest service", { service: request["service"] });
      return { name: "metrics", image: "registry.virtax.example/metrics:1", command: ["/metrics"], hooks: ["HOOK_BEFORE_CAPTURE", "HOOK_AFTER_START_FROM_POINT"], keeps: "/var/lib/metrics" };
    },
    "GuestService.List": () => ({ guest_services: [{ name: "metrics", image: "registry.virtax.example/metrics:1", command: ["/metrics"], hooks: [] }] }),
    "HostService.Get": ({ request }) => {
      if (request["service"] !== "metadata") throw new Failed("missing", "the configuration has no such host service", { service: request["service"] });
      return { name: "metadata", at: "169.254.169.254", image: "registry.virtax.example/metadata:1", command: [], args: [], config: JSON.stringify({ region: "eu" }), variables: { MODE: { text: "strict" } } };
    },
    "HostService.List": () => ({ host_services: [] }),
  };

  const guarded: Handlers = Object.fromEntries(
    Object.entries(handlers).map(([method, handler]) => [
      method,
      givenOrder[method] === undefined
        ? handler
        : (call: Parameters<typeof handler>[0]) => {
            if (call.request !== undefined) allGiven(method, call.request);
            return handler(call);
          },
    ]),
  );
  const server = await fake({ ...guarded, ...overrides }, at);
  return {
    server,
    state,
    files: (machine: string) => files(machine) as Map<string, FakeEntry>,
    async close() {
      for (const timer of settling) clearTimeout(timer);
      state.listeners.clear();
      await server.close();
    },
  };
}

function entryOf(path: string, entry: W): W {
  return {
    name: encoder.encode(path.slice(path.lastIndexOf("/") + 1)),
    path: encoder.encode(path),
    type: entry["type"],
    target: entry["type"],
    size: entry["bytes"]?.byteLength ?? 4096,
    mode: entry["mode"] ?? 0o644,
    modified: entry["modified"] ?? now(),
    uid: 1000,
    gid: 1000,
  };
}

/** The addresses the fake gives machines, as control's configuration names them. */
const ADDRESSES = "10.232.0.0/16";

function block(range: string): [number, number] {
  const [address = "", bits = "32"] = range.split("/");
  const start = address.split(".").reduce((all, part) => all * 256 + Number(part), 0);
  const size = 2 ** (32 - Number(bits));
  const first = start - (start % size);
  return [first, first + size - 1];
}

/** The addresses the cluster gives its own machines, as control has them when the configuration names none. */
const ownAddresses = "10.64.0.0/10";

/** A route target: a number up to 65535 and then one up to 4294967295, or a number up to 4294967295 and then one up to 65535. */
function isTarget(target: string): boolean {
  const parts = /^(\d+):(\d+)$/.exec(target);
  if (!parts) return false;
  const [one, other] = [Number(parts[1]), Number(parts[2])];
  return (one <= 65535 && other <= 4294967295) || (one <= 4294967295 && other <= 65535);
}

/** How many targets a list names, by value as control counts them (fabric.rs distinct): two spellings of one target, such as 65000:1 and 065000:1, are one; what is no target counts once for each way it is written. */
function distinctTargets(given: readonly string[]): number {
  return new Set(given.map((target) => (isTarget(target) ? target.split(":").map((part) => String(Number(part))).join(":") : `not ${target}`))).size;
}

/** What control refuses of one list of a connected network's targets (cluster/src/apply/fabric.rs targets): none, more than limits.targets, then the first that is not one. */
function targetsGiven(given: readonly string[], missing: "MISSING_IMPORT" | "MISSING_EXPORT"): void {
  if (given.length === 0) throw new Failed("invalid", "a connected network imports at least one route target and exports at least one", { missing }, "virtax.machine.NoTargets");
  if (distinctTargets(given) > limits.targets) throw overLimit("WHAT_TARGETS");
  const wrong = given.find((target) => !isTarget(target));
  if (wrong !== undefined) throw new Failed("invalid", "this is not a route target", { target: wrong }, "virtax.machine.NotATarget");
}

function overlap(one: string, other: string): boolean {
  const [a, b] = block(one);
  const [c, d] = block(other);
  return a <= d && c <= b;
}
