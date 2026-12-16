import * as grpc from "@grpc/grpc-js";
import * as loader from "@grpc/proto-loader";
import protobuf from "protobufjs";
import { asGiven } from "./given.js";
import { lookup } from "node:dns/promises";
import { connect as handshake } from "node:tls";
import { existsSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { VirtaxError, type FailureClass } from "../errors.js";
import { failure, type Detail } from "./failures.js";

export const apiPort = 7400;

export interface Dialer {
  resolve(name: string): Promise<string[]>;
  port: number;
}

const dns: Dialer = {
  async resolve(name) {
    return (await lookup(name, { all: true })).map((found) => found.address);
  },
  port: apiPort,
};

let dialer = dns;

export function dialWith(next: Dialer | undefined): void {
  dialer = next ?? dns;
}

export const outsidePort = 443;

export interface Outside {
  port: number;
  roots?: Buffer;
  /** Reach this address in place of the name, without TLS: only the testing fake sets it. */
  fake?: string;
}

const theWeb: Outside = { port: outsidePort };

let outside = theWeb;

export function outsideWith(next: Outside | undefined): void {
  outside = next ?? theWeb;
}

export function outsideNow(): Outside {
  return outside;
}

const https = "https://";

export function outsideHost(endpoint: string): string | undefined {
  if (!endpoint.startsWith(https)) return undefined;
  const host = endpoint.slice(https.length).replace(/\/$/, "");
  const label = /^(?!-)[A-Za-z0-9-]{1,63}(?<!-)$/;
  const labels = host.replace(/\.$/, "").split(".");
  const name = host.length > 0 && host.length <= 253 && labels.every((part) => label.test(part)) && !labels.every((part) => /^[0-9]+$/.test(part));
  if (!name) {
    throw new VirtaxError({ class: "invalid", code: "not-an-api", proposed: true, message: `${endpoint} is not https:// and a name in DNS, written without a port or a path` });
  }
  return host;
}

export interface Watcher {
  /** Called as any call begins, quiet ones too; it refuses the call by throwing, and may give options for it. */
  opening?(): grpc.CallOptions | undefined;
  sending?(operation: string, request: object): object;
  started(operation: string): void;
  answered(operation: string, answer: unknown): void;
  failed(operation: string, error: VirtaxError): void;
}

let watcher: Watcher | undefined;

export function watchWith(next: Watcher | undefined): void {
  watcher = next;
}

let standingProof: string | undefined;

export function proveWith(proof: string | undefined): void {
  standingProof = proof;
}

const packageRoot = fileURLToPath(new URL("../../", import.meta.url));
const repository = join(packageRoot, "..", "..");
const protoRoots = [
  join(repository, "control", "api", "proto"),
  join(repository, "machine", "proto"),
  join(repository, "cluster", "proto"),
  join(repository, "guest", "init", "proto"),
  join(packageRoot, "proto"),
].filter((root) => existsSync(root));

function resolve(target: string): string {
  const found = protoRoots.map((root) => join(root, target)).find((path) => existsSync(path));
  return found ?? join(protoRoots[0] ?? packageRoot, target);
}

function protoFiles(): string[] {
  const control = resolve(join("virtax", "control"));
  return [
    ...readdirSync(control)
      .filter((file) => file.endsWith(".proto"))
      .sort()
      .map((file) => `virtax/control/${file}`),
    "virtax/not_given.proto",
  ];
}

export const conversion = { longs: Number, enums: String, defaults: true, oneofs: true } as const;

function load(): { root: protobuf.Root; definition: loader.PackageDefinition } {
  const root = new protobuf.Root();
  root.resolvePath = (_origin, target) => resolve(target);
  root.loadSync(protoFiles(), { keepCase: true });
  root.resolveAll();
  return { root, definition: loader.fromJSON(root.toJSON(), { keepCase: true, ...conversion }) };
}

export function serviceIn(file: string, name: string): Record<string, Method> {
  const root = new protobuf.Root();
  root.resolvePath = (_origin, target) => resolve(target);
  root.loadSync([file], { keepCase: true });
  root.resolveAll();
  const definition = loader.fromJSON(root.toJSON(), { keepCase: true, ...conversion });
  const found = definition[name];
  if (found === undefined || "format" in found) throw notInApi(name);
  return found as unknown as Record<string, Method>;
}

let loaded: ReturnType<typeof load> | undefined;

export function protos(): ReturnType<typeof load> {
  loaded ??= load();
  return loaded;
}

export interface Method {
  readonly path: string;
  readonly requestStream: boolean;
  readonly responseStream: boolean;
  readonly requestSerialize: (value: unknown) => Buffer;
  readonly responseDeserialize: (bytes: Buffer) => unknown;
}

export function method(service: string, name: string): Method {
  const { definition } = protos();
  const full = Object.keys(definition).find((key) => key.startsWith("virtax.control.") && key.endsWith(`.${service}`) && !("format" in definition[key]!));
  const found = full === undefined ? undefined : (definition[full] as Record<string, Method>)[name];
  if (found === undefined) throw notInApi(`${service}.${name}`);
  return found;
}

export function notInApi(what: string): VirtaxError {
  return new VirtaxError({ class: "invalid", code: "not-in-api", proposed: true, message: `${what} is not in the control API yet` });
}

const classes: Partial<Record<grpc.status, FailureClass>> = {
  [grpc.status.INVALID_ARGUMENT]: "invalid",
  [grpc.status.PERMISSION_DENIED]: "forbidden",
  [grpc.status.NOT_FOUND]: "missing",
  [grpc.status.FAILED_PRECONDITION]: "conflict",
  [grpc.status.RESOURCE_EXHAUSTED]: "exhausted",
  [grpc.status.UNAVAILABLE]: "unavailable",
};

const statusType = protobuf.Root.fromJSON({
  nested: {
    google: {
      nested: {
        rpc: {
          nested: {
            Status: { fields: { code: { type: "int32", id: 1 }, message: { type: "string", id: 2 }, details: { rule: "repeated", type: "Any", id: 3 } } },
            Any: { fields: { type_url: { type: "string", id: 1 }, value: { type: "bytes", id: 2 } } },
          },
        },
      },
    },
  },
}).lookupType("google.rpc.Status");

function detailNamed(bytes: string | Buffer | undefined): string | undefined {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) return undefined;
  try {
    const status = statusType.toObject(statusType.decode(bytes)) as { details?: { type_url: string }[] };
    const first = status.details?.[0]?.type_url;
    return first === undefined ? undefined : first.slice(first.lastIndexOf("/") + 1);
  } catch {
    return undefined;
  }
}

export function failureOf(error: grpc.ServiceError): VirtaxError {
  const cls = classes[error.code];
  const bytes = error.metadata?.get("grpc-status-details-bin")[0];
  if (detailNamed(bytes) === "virtax.cluster.OutcomeUnknown") {
    return new VirtaxError({ class: "unavailable", code: "outcome-unknown", message: error.details || "the call may or may not have been carried out" });
  }
  const detail = detailOf(bytes);
  if (error.code === grpc.status.DEADLINE_EXCEEDED) {
    return new VirtaxError({ class: "unavailable", code: "timed-out", message: error.details || "the call took longer than it was given" });
  }
  if (error.code === grpc.status.UNIMPLEMENTED && (error.details === "" || error.details === "Not yet implemented")) {
    return new VirtaxError({ class: "unavailable", code: "not-in-api", proposed: true, message: "the API does not do this yet" });
  }
  if (error.code === grpc.status.CANCELLED) {
    return new VirtaxError({ class: "unavailable", code: "cancelled", message: error.details || "the call was cancelled" });
  }
  if (cls === undefined) {
    const code = (grpc.status[error.code] ?? "unknown").toLowerCase().replaceAll("_", "-");
    return new VirtaxError({ class: "unavailable", code, proposed: true, message: error.details || code });
  }
  return new VirtaxError(failure(cls, error.details, detail));
}

function words(type: protobuf.Type, value: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [name, field] of Object.entries(type.fields)) {
    const raw = value[name];
    const kind = field.resolve().resolvedType;
    if (kind instanceof protobuf.Enum && typeof raw === "string") {
      const names = Object.keys(kind.values);
      const shared = names.reduce((prefix, other) => {
        while (!other.startsWith(prefix)) prefix = prefix.slice(0, prefix.lastIndexOf("_", prefix.length - 2) + 1);
        return prefix;
      }, names[0] ?? "");
      out[name] = raw.slice(shared.length).toLowerCase().replaceAll("_", "-");
    } else if (kind instanceof protobuf.Type && raw && typeof raw === "object" && !(raw instanceof Uint8Array)) {
      out[name] = words(kind, raw as Record<string, unknown>);
    } else {
      out[name] = raw;
    }
  }
  return out;
}

/** A failure's type by its name; one of init's, which control passes on under init's name, by the same message the control API declares for it. */
export function lookedUp(root: protobuf.Root, name: string): protobuf.Type {
  try {
    return root.lookupType(name);
  } catch (missing) {
    if (!name.startsWith("virtax.init.")) throw missing;
    return root.lookupType(`virtax.control.inside.${name.slice("virtax.init.".length)}`);
  }
}

function detailOf(bytes: string | Buffer | undefined): Detail | undefined {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) return undefined;
  try {
    const status = statusType.toObject(statusType.decode(bytes)) as { details?: { type_url: string; value?: Uint8Array }[] };
    const { root } = protos();
    for (const any of status.details ?? []) {
      const name = any.type_url.slice(any.type_url.lastIndexOf("/") + 1);
      const type = lookedUp(root, name);
      const value = any.value ?? new Uint8Array();
      return { type: name, fields: words(type, type.toObject(type.decode(value), { longs: Number, enums: String, defaults: true, oneofs: false })) };
    }
  } catch {}
  return undefined;
}

export const leaderWait = 10_000;
let leaderWaitNow = leaderWait;

export function waitForLeaderUpTo(ms: number | undefined): void {
  leaderWaitNow = ms ?? leaderWait;
}

const firstPause = 200;
const longestPause = 1_000;

function noLeader(error: grpc.ServiceError): boolean {
  if (error.code !== grpc.status.UNAVAILABLE) return false;
  const bytes = error.metadata?.get("grpc-status-details-bin")[0];
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) return false;
  try {
    const status = statusType.toObject(statusType.decode(bytes)) as { details?: { type_url: string }[] };
    return (status.details ?? []).some((any) => any.type_url.slice(any.type_url.lastIndexOf("/") + 1) === "virtax.cluster.NoLeader");
  } catch {
    return false;
  }
}

class Waiting {
  readonly #started = Date.now();
  #pause = firstPause;

  left(): number {
    return this.#started + leaderWaitNow - Date.now();
  }

  again(error: grpc.ServiceError): number | undefined {
    if (!noLeader(error)) return undefined;
    if (this.left() < this.#pause) return undefined;
    const pause = this.#pause;
    this.#pause = Math.min(this.#pause * 2, longestPause);
    return pause;
  }
}

function pausing(ms: number, signal: AbortSignal | undefined): Promise<boolean> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve(false);
    const done = (going: boolean) => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", stop);
      resolve(going);
    };
    const stop = () => done(false);
    const timer = setTimeout(() => done(true), ms);
    signal?.addEventListener("abort", stop, { once: true });
  });
}

const untrustedCodes = new Set([
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "CERT_UNTRUSTED",
  "CERT_HAS_EXPIRED",
  "CERT_NOT_YET_VALID",
  "CERT_REVOKED",
  "CERT_SIGNATURE_FAILURE",
]);

function certificateOf(host: string, port: number, roots: Buffer | undefined): Promise<"untrusted" | "misnamed" | undefined> {
  return new Promise((resolve) => {
    const socket = handshake({ host, port, servername: host, ALPNProtocols: ["h2"], ...(roots === undefined ? {} : { ca: roots }) }, () => {
      socket.destroy();
      resolve(undefined);
    });
    socket.setTimeout(2_000, () => {
      socket.destroy();
      resolve(undefined);
    });
    socket.on("error", (error: NodeJS.ErrnoException) => {
      resolve(error.code === "ERR_TLS_CERT_ALTNAME_INVALID" ? "misnamed" : untrustedCodes.has(error.code ?? "") ? "untrusted" : undefined);
    });
  });
}

export const flowWindow = 32 << 20;
const channelOptions: grpc.ChannelOptions = { "grpc-node.flow_control_window": flowWindow };

// These are resolved IP addresses. A private address behind a port forward
// might belong to another machine on the client's own network.
export function canFollow(known: readonly string[], leader: string): boolean {
  const loopback = (address: string) => address === "::1" || address.startsWith("127.");
  return loopback(leader) || !known.every(loopback);
}

function hostPort(address: string, port: number): string {
  return address.includes(":") ? `[${address}]:${port}` : `${address}:${port}`;
}

export interface Cancel {
  signal?: AbortSignal | undefined;
}

export class Wire {
  // Keep both name resolution and the port chosen when this client opened,
  // including when a test cluster goes away and resets the default dialer.
  readonly #dialer = dialer;
  readonly #endpoint: string;
  readonly #outside: string | undefined;
  readonly #metadata: grpc.Metadata;
  readonly #clients = new Map<string, grpc.Client>();
  readonly #streams = new Set<grpc.Call>();
  #known: string[] = [];
  #next = 0;
  #leader: string | undefined;
  #closed = false;

  constructor(endpoint: string, proof: string | undefined) {
    this.#endpoint = endpoint;
    this.#outside = outsideHost(endpoint);
    this.#metadata = new grpc.Metadata();
    proof ??= standingProof;
    if (proof !== undefined) this.#metadata.set("authorization", `Bearer ${proof}`);
  }

  async open(): Promise<void> {
    if (this.#outside !== undefined) {
      if (outside.fake !== undefined) return;
      const found = await lookup(this.#outside, { all: true }).catch(() => []);
      if (found.length === 0) {
        throw new VirtaxError({ class: "unavailable", code: "no-address", proposed: true, message: `${this.#endpoint} has no address` });
      }
      return;
    }
    this.#known = await this.#dialer.resolve(this.#endpoint);
    if (this.#known.length === 0) {
      throw new VirtaxError({ class: "unavailable", code: "no-address", proposed: true, message: `${this.#endpoint} has no address` });
    }
    await this.findLeader();
  }

  async findLeader(): Promise<void> {
    if (this.#outside !== undefined) return;
    try {
      const nodes = (await this.unary("Cluster", "Nodes", {}, undefined, true)) as { controls?: { name: string; at: string }[]; leader?: string };
      const leader = nodes.controls?.find((control) => control.name === nodes.leader);
      const at = leader === undefined ? undefined : (await this.#dialer.resolve(leader.at))[0];
      // A leader at an address of its own is followed only once it answers there: from behind a tunnel or a proxy
      // its own address may not be reachable, and calls then keep going through the node that answered.
      this.#leader = at !== undefined && canFollow(this.#known, at) && (this.#known.includes(at) || (await this.#reachable(at, 1_000))) ? at : undefined;
    } catch {
      this.#leader = undefined;
    }
  }

  async #reachable(address: string, within: number): Promise<boolean> {
    const target = hostPort(address, this.#dialer.port);
    let client = this.#clients.get(target);
    if (client === undefined) {
      client = new grpc.Client(target, grpc.credentials.createInsecure(), channelOptions);
      this.#clients.set(target, client);
    }
    const probed = client;
    return new Promise<boolean>((resolve) => probed.waitForReady(Date.now() + within, (error) => resolve(!error)));
  }

  #client(): grpc.Client {
    if (this.#outside !== undefined) return this.#outsideClient(this.#outside);
    const address = this.#leader ?? this.#known[this.#next % this.#known.length];
    if (address === undefined) throw new VirtaxError({ class: "unavailable", code: "not-connected", proposed: true, message: "the client is not connected" });
    const target = hostPort(address, this.#dialer.port);
    let client = this.#clients.get(target);
    if (client === undefined) {
      client = new grpc.Client(target, grpc.credentials.createInsecure(), channelOptions);
      this.#clients.set(target, client);
    }
    return client;
  }

  #outsideClient(host: string): grpc.Client {
    const target = outside.fake !== undefined ? hostPort(outside.fake, outside.port) : outside.port === outsidePort ? host : `${host}:${outside.port}`;
    let client = this.#clients.get(target);
    if (client === undefined) {
      const credentials = outside.fake !== undefined ? grpc.credentials.createInsecure() : grpc.credentials.createSsl(outside.roots ?? null);
      client = new grpc.Client(target, credentials, channelOptions);
      this.#clients.set(target, client);
    }
    return client;
  }

  async #ready(waiting: Waiting, signal: AbortSignal | undefined): Promise<grpc.Client> {
    let probed = false;
    for (;;) {
      const client = this.#client();
      const slice = Math.min(waiting.left(), 1_000);
      const ready = slice > 0 && (await new Promise<boolean>((resolve) => client.waitForReady(Date.now() + slice, (error) => resolve(!error))));
      if (ready) return client;
      if (this.#outside !== undefined && outside.fake === undefined && !probed) {
        probed = true;
        const refused = await certificateOf(this.#outside, outside.port, outside.roots);
        if (refused !== undefined) throw this.#plain(refused);
      }
      if (signal?.aborted) throw signal.reason;
      if (this.#closed || waiting.left() <= 0) throw this.#plain("does-not-answer");
      if (this.#outside === undefined) {
        if (this.#leader !== undefined) this.#leader = undefined;
        else this.#next += 1;
      }
    }
  }

  #plain(what: "does-not-answer" | "broke" | "untrusted" | "misnamed"): VirtaxError {
    const at = this.#outside === undefined ? undefined : `the API at ${this.#outside}`;
    const messages = {
      "does-not-answer": at === undefined ? "no control node of the API answers" : `${at} does not answer`,
      broke: at === undefined ? "the connection to a control node broke before it answered" : `the connection to ${at} broke before it answered`,
      untrusted: `${at} shows a certificate that is not trusted here`,
      misnamed: `${at} shows a certificate for another name`,
    };
    const codes = { "does-not-answer": "api-unreachable", broke: "connection-lost", untrusted: "certificate-refused", misnamed: "certificate-refused" } as const;
    return new VirtaxError({ class: "unavailable", code: codes[what], message: messages[what] });
  }

  #failed(error: grpc.ServiceError): VirtaxError {
    const local = error.code === grpc.status.UNAVAILABLE && !error.metadata?.get("content-type").length;
    if (this.#outside === undefined && error.code === grpc.status.UNAVAILABLE && !error.metadata?.get("grpc-status-details-bin").length) {
      if (this.#leader !== undefined) this.#leader = undefined;
      else this.#next += 1;
      if (!this.#closed) void this.findLeader();
    }
    return local ? this.#plain("broke") : failureOf(error);
  }

  #options(cancel?: Cancel): { call: grpc.CallOptions; signal: AbortSignal | undefined } {
    if (this.#closed) throw new VirtaxError({ class: "unavailable", code: "closed", message: "the client is closed" });
    return { call: watcher?.opening?.() ?? {}, signal: cancel?.signal };
  }

  unary(service: string, name: string, request: object, cancel?: Cancel, quiet = false): Promise<any> {
    const found = method(service, name);
    const { call: options, signal } = this.#options(cancel);
    const operation = `${service}.${name}`;
    const watching = quiet ? undefined : watcher;
    request = watching?.sending?.(operation, request) ?? request;
    try {
      asGiven(protos().root, found.path, request);
    } catch (refusal) {
      return Promise.reject(refusal);
    }
    watching?.started(operation);
    const waiting = new Waiting();
    return new Promise((resolve, reject) => {
      const attempt = async () => {
        let client: grpc.Client;
        try {
          client = await this.#ready(waiting, signal);
        } catch (failure) {
          watching?.failed(operation, failure as VirtaxError);
          return reject(failure);
        }
        const call = client.makeUnaryRequest(found.path, found.requestSerialize, found.responseDeserialize, request, this.#metadata, options, (error, answer) => {
          signal?.removeEventListener("abort", abort);
          const pause = error ? waiting.again(error) : undefined;
          if (error && pause !== undefined && !this.#closed) {
            void pausing(pause, signal).then((going) => (going && !this.#closed ? void attempt() : give(error)));
          } else if (error) {
            give(error);
          } else {
            watching?.answered(operation, answer);
            resolve(answer);
          }
        });
        const abort = () => call.cancel();
        signal?.addEventListener("abort", abort, { once: true });
      };
      const give = (error: grpc.ServiceError) => {
        if (signal?.aborted) return reject(signal.reason);
        const failure = this.#failed(error);
        watching?.failed(operation, failure);
        reject(failure);
      };
      void attempt();
    });
  }

  async upload(service: string, name: string, requests: AsyncIterable<object> | Iterable<object>, cancel?: Cancel): Promise<any> {
    const found = method(service, name);
    const each = Symbol.asyncIterator in requests ? requests[Symbol.asyncIterator]() : requests[Symbol.iterator]();
    const first = await each.next();
    if (!first.done) asGiven(protos().root, found.path, first.value);
    const rest = (async function* () {
      if (first.done) return;
      yield first.value;
      for (let next = await each.next(); !next.done; next = await each.next()) yield next.value;
    })();
    return this.#upload(found, service, name, rest, cancel);
  }

  #upload(found: Method, service: string, name: string, requests: AsyncIterable<object>, cancel?: Cancel): Promise<any> {
    const { call: options, signal } = this.#options(cancel);
    const operation = `${service}.${name}`;
    const watching = watcher;
    watching?.started(operation);
    return new Promise((resolve, reject) => {
      void this.#ready(new Waiting(), signal).then(
        (client) => this.#uploading(client, found, options, signal, operation, watching, requests, resolve, reject),
        (failure: VirtaxError) => {
          watching?.failed(operation, failure);
          reject(failure);
        },
      );
    });
  }

  #uploading(
    client: grpc.Client,
    found: Method,
    options: grpc.CallOptions,
    signal: AbortSignal | undefined,
    operation: string,
    watching: Watcher | undefined,
    requests: AsyncIterable<object> | Iterable<object>,
    resolve: (answer: unknown) => void,
    reject: (error: unknown) => void,
  ): void {
    {
      const call = this.#held(client.makeClientStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, this.#metadata, options, (error, answer) => {
        signal?.removeEventListener("abort", abort);
        if (error) {
          const failure = this.#failed(error);
          watching?.failed(operation, failure);
          reject(failure);
        } else {
          watching?.answered(operation, answer);
          resolve(answer);
        }
      }));
      const abort = () => call.cancel();
      signal?.addEventListener("abort", abort, { once: true });
      void (async () => {
        try {
          for await (const request of requests) {
            asGiven(protos().root, found.path, request);
            if (!call.write(request)) await new Promise((drained) => call.once("drain", drained));
          }
          call.end();
        } catch (error) {
          call.cancel();
          reject(error);
        }
      })();
    }
  }

  stream(service: string, name: string, request: object, cancel?: Cancel): AsyncIterable<any> {
    const found = method(service, name);
    try {
      asGiven(protos().root, found.path, request);
    } catch (refusal) {
      return (async function* () {
        throw refusal;
      })();
    }
    const { call: options, signal } = this.#options(cancel);
    const waiting = new Waiting();
    const open = async () => {
      const client = await this.#ready(waiting, signal);
      const call = this.#held(client.makeServerStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, request, this.#metadata, options));
      call.on("error", () => {});
      return call;
    };
    return this.#answers(`${service}.${name}`, open, signal, waiting, true);
  }

  /** Opens a server stream and answers once the server has started it, so that what happens from then on is in it. */
  async follow(service: string, name: string, request: object, cancel?: Cancel): Promise<AsyncIterable<any>> {
    const found = method(service, name);
    asGiven(protos().root, found.path, request);
    const { call: options, signal } = this.#options(cancel);
    const waiting = new Waiting();
    const client = await this.#ready(waiting, signal);
    const call = this.#held(client.makeServerStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, request, this.#metadata, options));
    call.on("error", () => {});
    if (signal?.aborted) call.cancel();
    else signal?.addEventListener("abort", () => call.cancel(), { once: true });
    // The operation waits at most 250 ms for the stream to have started; a stream that starts later is followed all
    // the same, and the caller reads the machine again once it has.
    await new Promise<void>((resolve, reject) => {
      const done = () => {
        clearTimeout(timer);
        call.off("metadata", started);
        call.off("error", failed);
      };
      const started = () => {
        done();
        resolve();
      };
      const failed = (error: grpc.ServiceError) => {
        done();
        reject(this.#failed(error));
      };
      const timer = setTimeout(() => {
        done();
        resolve();
      }, 250);
      call.once("metadata", started);
      call.once("error", failed);
    });
    return this.#answers(`${service}.${name}`, async () => call, signal, waiting, false);
  }

  duplex(service: string, name: string, cancel?: Cancel): Duplex {
    const found = method(service, name);
    const { call: options, signal } = this.#options(cancel);
    let call: grpc.ClientDuplexStream<unknown, unknown> | undefined;
    let written = false;
    let headers: () => void = () => {};
    const answered = new Promise<void>((resolve) => {
      headers = resolve;
    });
    const opened = () => {
      if (call === undefined) {
        call = this.#held(this.#client().makeBidiStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, this.#metadata, options));
        call.on("error", () => {});
        call.once("metadata", () => headers());
        call.once("status", (status: grpc.StatusObject) => {
          if (status.code === grpc.status.OK) headers();
        });
      }
      return call;
    };
    return {
      answers: this.#answers(`${service}.${name}`, async () => opened(), signal, new Waiting(), false),
      send: (request) =>
        new Promise<void>((resolve, reject) => {
          try {
            asGiven(protos().root, found.path, request);
          } catch (refused) {
            if (!written) call?.cancel();
            throw refused;
          }
          written = true;
          opened().write(request, (error: Error | null | undefined) => (error ? reject(error) : resolve()));
        }),
      end: async () => {
        opened().end();
      },
      cancel: () => call?.cancel(),
      answered,
    };
  }

  async *#answers(
    operation: string,
    open: () => Promise<grpc.ClientReadableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown>>,
    signal: AbortSignal | undefined,
    waiting: Waiting,
    again: boolean,
  ): AsyncGenerator<any> {
    let call: grpc.ClientReadableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown> | undefined;
    const abort = () => call?.cancel();
    signal?.addEventListener("abort", abort, { once: true });
    const watching = watcher;
    watching?.started(operation);
    let failed = false;
    try {
      call = await open();
      for (;;) {
        let answered = false;
        try {
          for await (const answer of call) {
            answered = true;
            yield answer;
          }
          break;
        } catch (error) {
          const pause = again && !answered && !signal?.aborted ? waiting.again(error as grpc.ServiceError) : undefined;
          if (pause === undefined || !(await pausing(pause, signal)) || this.#closed) throw error;
          call = await open();
        }
      }
    } catch (error) {
      if (error instanceof VirtaxError) {
        failed = true;
        watching?.failed(operation, error);
        throw error;
      }
      if (signal?.aborted && (error as grpc.ServiceError).code === grpc.status.CANCELLED) return;
      const failure = this.#failed(error as grpc.ServiceError);
      failed = true;
      watching?.failed(operation, failure);
      throw failure;
    } finally {
      if (!failed) watching?.answered(operation, undefined);
      signal?.removeEventListener("abort", abort);
      call?.cancel();
    }
  }

  /** A stream call, remembered until it ends, so that closing the client ends it: closing a channel lets calls already open go on. */
  #held<T extends grpc.Call>(call: T): T {
    this.#streams.add(call);
    call.on("status", () => this.#streams.delete(call));
    return call;
  }

  close(): void {
    this.#closed = true;
    for (const call of this.#streams) call.cancel();
    this.#streams.clear();
    for (const client of this.#clients.values()) client.close();
    this.#clients.clear();
  }
}

export interface Duplex {
  readonly answers: AsyncIterable<any>;
  send(request: object): Promise<void>;
  end(): Promise<void>;
  cancel(): void;
  /** Settles once the server has answered the call's headers, or the call has ended without them. */
  readonly answered: Promise<void>;
}
