import type { ApiKey, Person, PersonId } from "../types/access";
import type { Certificate, CertificateId, IssuerName, IssuerSeen } from "../types/certificates";
import type { Control, Member, NodeName, Placed } from "../types/cluster";
import type { Event } from "../types/control";
import type { Gateway } from "../types/gateways";
import type { PublicPort, Range } from "../types/ingress";
import type { Line } from "../types/init";
import type { ClusterId, Licensed } from "../types/license";
import type { MachineId, Phase } from "../types/machine";
import type { Described, Disk, Matching, Network, Point, SecretName, SecretStore, StoreId, RegistryCredential } from "../types/model";
import type { Host, HostId, Zone } from "../types/names";
import type { GuestService, HostService } from "../types/services";
import type { Tree } from "./tree";

export type Pairing = { code: string; pairing: string; what?: string; since: string; approved?: PersonId; answered?: boolean };

export type World = {
  controls: Control[];
  leader?: NodeName;
  members: Member[];
  machines: Placed[];
  networks: Network[];
  disks: Disk[];
  points: Point[];
  ranges: Range[];
  ports: PublicPort[];
  gateways: Gateway[];
  hosts: Host[];
  zones: Zone[];
  issuers: IssuerSeen[];
  defaultIssuer?: IssuerName;
  certificates: Certificate[];
  stores: SecretStore[];
  credentials: RegistryCredential[];
  values: Map<StoreId, Map<SecretName, Uint8Array>>;
  keys: ApiKey[];
  hostServices: HostService[];
  guestServices: GuestService[];
  person: Person;
  provider?: string;
  events: Event[];
  position: number;
  heard: Set<(event: Event) => void>;
  led: Set<(leader: Control) => void>;
  forHost: Map<CertificateId, HostId>;
  trees: Map<MachineId, Tree>;
  logs: Map<MachineId, Line[]>;
  logged: Set<(machine: MachineId, line: Line) => void>;
  pairings: Pairing[];
  attempts: Set<string>;
  moving: Map<MachineId, ReturnType<typeof setTimeout>>;
  cluster?: ClusterId;
  license: Licensed;
  reportsOff: boolean;
  lastReport?: string;
  rules: number;
  reserved: { vnis: number[]; targets: string[] };
};

export function emptyWorld(person: Person): World {
  return {
    controls: [],
    members: [],
    machines: [],
    networks: [],
    rules: 7,
    reserved: { vnis: [], targets: [] },
    disks: [],
    points: [],
    ranges: [],
    ports: [],
    gateways: [],
    hosts: [],
    zones: [],
    issuers: [],
    certificates: [],
    stores: [],
    credentials: [],
    values: new Map(),
    keys: [],
    hostServices: [],
    guestServices: [],
    person,
    provider: "https://accounts.google.com",
    events: [],
    position: 1,
    heard: new Set(),
    led: new Set(),
    forHost: new Map(),
    trees: new Map(),
    logs: new Map(),
    logged: new Set(),
    pairings: [],
    attempts: new Set(),
    moving: new Map(),
    license: { state: "none" },
    reportsOff: false,
  };
}

type Body<E> = E extends unknown ? Omit<E, "at" | "time"> : never;
export type EventBody = Body<Event>;

export function emit(world: World, body: EventBody, time: Date = new Date()): Event {
  world.position += 1 + Math.floor(Math.random() * 3);
  const event = { ...body, at: world.position, time: time.toISOString() } as Event;
  world.events.push(event);
  if (world.events.length > 2000) world.events.splice(0, world.events.length - 2000);
  for (const hear of world.heard) hear(event);
  return event;
}

export function changed(world: World, of: Extract<Event, { what: "changed" }>["of"], id: string, gone?: true): void {
  emit(world, gone ? { what: "changed", of, id, gone } : { what: "changed", of, id });
}

const alphabet = "0123456789abcdefghjkmnpqrstvwxyz";

export function id(prefix: string): string {
  let out = "";
  for (let index = 0; index < 14; index++) out += alphabet[Math.floor(Math.random() * alphabet.length)];
  return `${prefix}_${out}`;
}

export function now(): string {
  return new Date().toISOString();
}

export function ago(seconds: number): string {
  return new Date(Date.now() - seconds * 1000).toISOString();
}

export function ahead(seconds: number): string {
  return new Date(Date.now() + seconds * 1000).toISOString();
}

export function between(low: number, high: number): number {
  return low + Math.floor(Math.random() * (high - low + 1));
}

export function pick<T>(from: readonly T[]): T {
  return from[Math.floor(Math.random() * from.length)];
}

export function later(low: number, high: number, then: () => void): ReturnType<typeof setTimeout> {
  return setTimeout(then, between(low, high));
}

export function matches(thing: Described, by: Matching): boolean {
  if (by.name !== undefined && by.name !== "" && thing.name !== by.name) return false;
  for (const [key, value] of Object.entries(by.labels ?? {})) if (thing.labels?.[key] !== value) return false;
  for (const tag of by.tags ?? []) if (!thing.tags?.includes(tag)) return false;
  return true;
}

export function describe<Thing extends Described>(thing: Thing, as: Described): Thing {
  if (as.name !== undefined) {
    if (as.name === "") delete thing.name;
    else thing.name = as.name;
  }
  if (as.labels !== undefined) {
    if (Object.keys(as.labels).length === 0) delete thing.labels;
    else thing.labels = { ...as.labels };
  }
  if (as.tags !== undefined) {
    if (as.tags.length === 0) delete thing.tags;
    else thing.tags = [...new Set(as.tags)];
  }
  return thing;
}

export function described(as: Described, inherit?: Described): Described {
  const out: Described = {};
  if (as.name) out.name = as.name;
  const labels = as.labels ?? inherit?.labels;
  if (labels && Object.keys(labels).length > 0) out.labels = { ...labels };
  const tags = as.tags ?? inherit?.tags;
  if (tags && tags.length > 0) out.tags = [...new Set(tags)];
  return out;
}

export function phaseOf(world: World, machine: MachineId): Phase | undefined {
  return world.machines.find((each) => each.id === machine)?.phase;
}

export function copy<T>(value: T): T {
  return structuredClone(value);
}

export function seeded<T>(seed: number, make: () => T): T {
  const real = Math.random;
  let state = seed >>> 0;
  Math.random = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
  try {
    return make();
  } finally {
    Math.random = real;
  }
}
