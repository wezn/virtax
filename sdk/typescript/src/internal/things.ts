import type { Cancel, Bytes, Described, DiskId, Matching, Ref, SecretName } from "../common.js";
import type { Disk, Disks } from "../disk.js";
import type { Waiting } from "../machine.js";
import type { EfiImage, EfiResume, Images, OciImage, OciResume } from "../image.js";
import type { Extern, ExternChange, ExternSeen, Network, Networks } from "../network.js";
import type { EfiPoint, OciPoint } from "../point.js";
import type { RegistryCredential } from "../registry.js";
import type { Secret, SecretRef, SecretStore, Secrets } from "../secret.js";
import { VirtaxError } from "../errors.js";
import { bytes, describing, described, matching, present, ref, time } from "./convert.js";
import { inward, outward } from "./ids.js";
import type { Points$ } from "./points.js";
import { mac, secretRefIn, type Machines$ } from "./machines.js";
import { passwordIn } from "./registries.js";
import type { Wire } from "./wire.js";

type W = Record<string, any>;

export function networkOut(wire: W): Network {
  const connected = externOut(wire["extern"]);
  return {
    ...described(wire),
    id: outward("network", wire["id"]),
    ...(present(wire, "range") && wire["range"] ? { range: wire["range"] } : {}),
    ...(connected ? { extern: connected } : {}),
  };
}

function externOut(wire: W | null | undefined): ExternSeen | undefined {
  if (wire === null || wire === undefined) return undefined;
  const evpn: W | undefined = wire["kind"] === "evpn" ? wire["evpn"] : undefined;
  if (!evpn) return { kind: "unknown" };
  return {
    kind: "evpn",
    evpn: {
      vni: evpn["vni"] ?? 0,
      import: evpn["import"] ?? [],
      export: evpn["export"] ?? [],
      routes: { learned: Number(evpn["routes"]?.["learned"] ?? 0), announced: Number(evpn["routes"]?.["announced"] ?? 0) },
      sessions: { up: evpn["sessions"]?.["up"] ?? 0, of: evpn["sessions"]?.["of"] ?? 0 },
      ...(present(evpn, "said") ? { said: time(evpn["said"]) } : {}),
    },
  };
}

function externIn(to: Extern): W {
  return { evpn: { vni: to.evpn.vni, import: [...to.evpn.import], export: [...to.evpn.export] } };
}

function externChangeIn(change: ExternChange): W {
  const targets = (list: readonly string[] | undefined) => (list === undefined ? {} : { targets: [...list] });
  return {
    evpn: {
      ...(change.evpn.import !== undefined ? { import: targets(change.evpn.import) } : {}),
      ...(change.evpn.export !== undefined ? { export: targets(change.evpn.export) } : {}),
    },
  };
}

export class Networks$ implements Networks {
  constructor(
    private readonly wire: Wire,
    private readonly machines: Machines$,
  ) {}

  async create(options: { range?: string; extern?: Extern } & Described = {}): Promise<Network> {
    return networkOut(
      await this.wire.unary("Network", "Create", {
        ...describing(options),
        ...(options.range !== undefined ? { range: options.range } : {}),
        ...(options.extern !== undefined ? { extern: externIn(options.extern) } : {}),
      }),
    );
  }

  async get(network: Ref<Network>): Promise<Network> {
    return networkOut(await this.wire.unary("Network", "Get", { network: inward("network", ref(network)) }));
  }

  async list(options: Matching = {}): Promise<Network[]> {
    return ((await this.wire.unary("Network", "List", matching(options)))["networks"] ?? []).map(networkOut);
  }

  update = async (network: Ref<Network>, as: Described & { extern?: ExternChange }): Promise<Network> =>
    networkOut(
      await this.wire.unary("Network", "Update", {
        network: inward("network", ref(network)),
        ...describing(as),
        ...(as.extern !== undefined ? { extern: externChangeIn(as.extern) } : {}),
      }),
    );

  async members(network: Ref<Network>): Promise<{ machine: `mch_${string}`; net: string; ip: string; mac: string }[]> {
    const id = ref(network);
    const members: { machine: `mch_${string}`; net: string; ip: string; mac: string }[] = [];
    for (const machine of await this.machines.list({ network: id })) {
      for (const device of machine.shape.devices) {
        if (device.kind === "net" && device.network === id && device.ip !== undefined) {
          members.push({ machine: machine.id, net: device.name, ip: device.ip, mac: mac(device.ip) });
        }
      }
    }
    return members;
  }

  async remove(network: Ref<Network>): Promise<void> {
    await this.wire.unary("Network", "Remove", { network: inward("network", ref(network)) });
  }
}

export function diskOut(wire: W): Disk {
  return {
    ...described(wire),
    id: outward("disk", wire["id"]),
    size: wire["size"] as Bytes,
    ready: Boolean(wire["ready"]),
    frozen: Boolean(wire["frozen"]),
    ...(present(wire, "waiting") && wire["waiting"] !== "" ? { waiting: wire["waiting"] } : {}),
    ...(present(wire, "doubtful") && wire["doubtful"] !== "" ? { doubtful: wire["doubtful"] } : {}),
  };
}

function unmade(wire: W): void {
  if (present(wire, "failed") && wire["failed"] !== "") {
    throw new VirtaxError({ class: "unavailable", code: "not-made", proposed: true, message: wire["failed"] });
  }
}

export class Disks$ implements Disks {
  constructor(private readonly wire: Wire) {}

  async create(options: { size: Bytes } & Described, waiting?: Waiting): Promise<Disk> {
    return this.#waited(await this.wire.unary("Disk", "Create", { size: options.size, ...describing(options) }), waiting);
  }

  async copy(disk: Ref<Disk>, options: Described = {}, waiting?: Waiting): Promise<Disk> {
    return this.#waited(await this.wire.unary("Disk", "Copy", { disk: inward("disk", ref(disk)), ...describing(options) }), waiting);
  }

  async fromImage(image: string, options: { credentials?: Ref<RegistryCredential> | { username: string; password: string | SecretRef } } & Described = {}, waiting?: Waiting): Promise<Disk> {
    return this.#waited(await this.wire.unary("Disk", "FromImage", fromImageRequest(image, options)), waiting);
  }

  async fromUrl(url: string, options: Described = {}, waiting?: Waiting): Promise<Disk> {
    return this.#waited(await this.wire.unary("Disk", "FromUrl", { url, ...describing(options) }), waiting);
  }

  async #waited(made: W, waiting?: Waiting): Promise<Disk> {
    if (!waiting?.wait) return diskOut(made);
    return diskOut(await this.readyRaw(outward("disk", made["id"]), waiting));
  }

  async grow(disk: Ref<Disk>, options: { size: Bytes }): Promise<Disk> {
    return diskOut(await this.wire.unary("Disk", "Grow", { disk: inward("disk", ref(disk)), size: options.size }));
  }

  async get(disk: Ref<Disk>): Promise<Disk> {
    return diskOut(await this.wire.unary("Disk", "Get", { disk: inward("disk", ref(disk)) }));
  }

  async list(options: { frozen?: boolean; unused?: boolean } & Matching = {}): Promise<Disk[]> {
    const request: W = matching(options);
    if (options.frozen !== undefined) request["frozen"] = options.frozen;
    if (options.unused !== undefined) request["unused"] = options.unused;
    return ((await this.wire.unary("Disk", "List", request))["disks"] ?? []).map(diskOut);
  }

  update = async (disk: Ref<Disk>, as: Described): Promise<Disk> =>
    diskOut(await this.wire.unary("Disk", "Update", { disk: inward("disk", ref(disk)), ...describing(as) }));

  async remove(disk: Ref<Disk>): Promise<void> {
    await this.wire.unary("Disk", "Remove", { disk: inward("disk", ref(disk)) });
  }

  async readyRaw(disk: DiskId, cancel: Cancel = {}): Promise<W> {
    const raw = await this.wire.unary("Disk", "Ready", { disk: inward("disk", disk) }, cancel);
    unmade(raw);
    return raw;
  }
}

function fromImageRequest(image: string, options: { credentials?: Ref<RegistryCredential> | { username: string; password: string | SecretRef } } & Described): W {
  const request: W = { image, ...describing(options) };
  const credentials = options.credentials;
  if (typeof credentials === "string" || (credentials !== undefined && "id" in credentials)) {
    request["credential"] = inward("credential", ref(credentials));
  } else if (credentials !== undefined) {
    request["credentials"] = { username: credentials.username, ...passwordIn(credentials.password) };
  }
  return request;
}

function ociImage(raw: W): OciImage {
  const says: W = raw["says"] ?? {};
  const defaults: { command: string[]; args: string[]; env: Record<string, string>; workdir?: string; user?: string; stopSignal?: string } = {
    command: says["command"] ?? [],
    args: says["args"] ?? [],
    env: { ...(says["env"] ?? {}) },
  };
  if (present(says, "workdir")) defaults.workdir = says["workdir"];
  if (present(says, "user")) defaults.user = says["user"];
  if (present(says, "stop_signal") && says["stop_signal"]) defaults.stopSignal = says["stop_signal"];
  const image: { kind: "oci"; disk: DiskId; reference?: string; digest?: string; defaults: typeof defaults } = { kind: "oci", disk: outward("disk", raw["id"]), defaults };
  if (present(says, "image") && says["image"] !== "") image.reference = says["image"];
  if (present(says, "digest") && says["digest"] !== "") image.digest = says["digest"];
  return image;
}

export class Images$ implements Images {
  constructor(
    private readonly wire: Wire,
    private readonly disks: Disks$,
    private readonly points: Points$,
  ) {}

  oci(reference: string, options?: { credentials?: Ref<RegistryCredential> | { username: string; password: string | SecretRef } } & Described & Cancel): Promise<OciImage>;
  oci(disk: Ref<Disk>, options?: Cancel): Promise<OciImage>;
  async oci(from: string | Ref<Disk>, options: { credentials?: Ref<RegistryCredential> | { username: string; password: string | SecretRef } } & Described & Cancel = {}): Promise<OciImage> {
    const cancel: Cancel = options.signal !== undefined ? { signal: options.signal } : {};
    if (typeof from === "string" && !from.startsWith("dsk_")) {
      const made = await this.wire.unary("Disk", "FromImage", fromImageRequest(from, options), cancel);
      return ociImage(await this.disks.readyRaw(outward("disk", made["id"]), cancel));
    }
    return ociImage(await this.disks.readyRaw(ref(from as Ref<Disk>), cancel));
  }

  efi(disk: Ref<Disk>): Promise<EfiImage>;
  efi(from: { url: string }, options?: Described & Cancel): Promise<EfiImage>;
  async efi(from: Ref<Disk> | { url: string }, options: Described & Cancel = {}): Promise<EfiImage> {
    if (typeof from === "object" && "url" in from) {
      const cancel: Cancel = options.signal !== undefined ? { signal: options.signal } : {};
      const made = await this.wire.unary("Disk", "FromUrl", { url: from.url, ...describing(options) }, cancel);
      const ready = await this.disks.readyRaw(outward("disk", made["id"]), cancel);
      return { kind: "efi", disk: outward("disk", ready["id"]) };
    }
    return { kind: "efi", disk: ref(from) };
  }

  point(point: OciPoint, options?: { disk?: Ref<Disk> } & Cancel): Promise<OciResume>;
  point(point: EfiPoint, options?: { disk?: Ref<Disk> } & Cancel): Promise<EfiResume>;
  async point(point: OciPoint | EfiPoint, options: { disk?: Ref<Disk> } & Cancel = {}): Promise<OciResume | EfiResume> {
    const cancel: Cancel = options.signal !== undefined ? { signal: options.signal } : {};
    await this.points.ready(point, cancel);
    let disk: DiskId;
    if (options.disk !== undefined) {
      disk = ref(options.disk);
    } else {
      const boot = point.disks["boot"];
      if (boot === undefined) throw new VirtaxError({ class: "missing", code: "no-such-device", name: "boot", message: "the point has no boot disk" });
      const copy = await this.wire.unary("Disk", "Copy", { disk: inward("disk", boot) }, cancel);
      disk = outward("disk", (await this.disks.readyRaw(outward("disk", copy["id"]), cancel))["id"]);
    }
    return { kind: point.kind, point: point.id, disk } as OciResume | EfiResume;
  }
}

function secretOut(wire: W): Secret {
  return {
    store: outward("store", wire["store"]),
    name: wire["name"],
    ...(present(wire, "set") && wire["set"] ? { set: time(wire["set"]) } : {}),
    usedBy: wire["used_by"] ?? [],
  };
}

export function storeOut(wire: W): SecretStore {
  return { ...described(wire), id: outward("store", wire["id"]), secrets: [...(wire["secrets"] ?? [])] };
}

function secretsIn(secrets: Readonly<Record<SecretName, string | Uint8Array>>): Record<string, Uint8Array> {
  const out: Record<string, Uint8Array> = {};
  for (const [name, value] of Object.entries(secrets)) out[name] = bytes(value);
  return out;
}

export class Secrets$ implements Secrets {
  constructor(private readonly wire: Wire) {}

  async createStore(options: { secrets?: Readonly<Record<SecretName, string>> } & Described = {}): Promise<SecretStore> {
    const request: W = describing(options);
    if (options.secrets !== undefined) request["secrets"] = secretsIn(options.secrets);
    return storeOut(await this.wire.unary("Secret", "CreateStore", request));
  }

  async getStore(store: Ref<SecretStore>): Promise<SecretStore> {
    return storeOut(await this.wire.unary("Secret", "GetStore", { store: inward("store", ref(store)) }));
  }

  async listStores(options: Matching = {}): Promise<SecretStore[]> {
    return ((await this.wire.unary("Secret", "ListStores", matching(options)))["stores"] ?? []).map(storeOut);
  }

  updateStore = async (store: Ref<SecretStore>, as: Described): Promise<SecretStore> =>
    storeOut(await this.wire.unary("Secret", "UpdateStore", { store: inward("store", ref(store)), ...describing(as) }));

  async removeStore(store: Ref<SecretStore>): Promise<void> {
    await this.wire.unary("Secret", "RemoveStore", { store: inward("store", ref(store)) });
  }

  async set(store: Ref<SecretStore>, name: SecretName, value: string | Uint8Array): Promise<SecretStore> {
    return storeOut(await this.wire.unary("Secret", "Set", { secret: secretRefIn({ store: ref(store), name }), value: bytes(value) }));
  }

  async setAll(store: Ref<SecretStore>, secrets: Readonly<Record<SecretName, string>>): Promise<SecretStore> {
    return storeOut(await this.wire.unary("Secret", "SetAll", { store: inward("store", ref(store)), secrets: secretsIn(secrets) }));
  }


  async remove(secret: SecretRef): Promise<void> {
    await this.wire.unary("Secret", "Remove", { secret: secretRefIn(secret) });
  }

  async get(secret: SecretRef): Promise<Secret> {
    return secretOut(await this.wire.unary("Secret", "Get", { secret: secretRefIn(secret) }));
  }

  async list(store: Ref<SecretStore>): Promise<Secret[]> {
    return ((await this.wire.unary("Secret", "List", { store: inward("store", ref(store)) }))["secrets"] ?? []).map(secretOut);
  }

  ref(store: Ref<SecretStore>, name: SecretName): SecretRef {
    return { store: ref(store), name };
  }
}

