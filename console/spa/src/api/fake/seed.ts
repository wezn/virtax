import type { ApiKey, Person } from "../types/access";
import type { Certificate } from "../types/certificates";
import type { Control, Member, Placed } from "../types/cluster";
import type { Gateway, SshKey } from "../types/gateways";
import type { PublicPort, Range } from "../types/ingress";
import type { Device, Disk, ImageSays, Inside, Network, Point, SecretStore } from "../types/model";
import type { Host, Zone } from "../types/names";
import { seedLogs } from "./logs";
import { settle } from "./phases";
import { ago, ahead, between, emit, emptyWorld, id, seeded, type EventBody, type World } from "./state";

const fakeNames: Record<string, string[]> = { "postgres-main": ["db", "db.backend.internal"], "api-1": ["api"], "api-2": ["api"], "redis-cache": ["cache"] };

export const person: Person = { id: "112093847561029384756", email: "laur@boxd.sh", name: "Laurentiu Ciobanu" };

const GiB = 1024 ** 3;
const MiB = 1024 ** 2;

export const images: Record<string, Omit<ImageSays, "image">> = {
  "nginx:1.27": { command: ["/docker-entrypoint.sh"], args: ["nginx", "-g", "daemon off;"], env: { PATH: "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin", NGINX_VERSION: "1.27.3" } },
  "ghcr.io/acme/api:2.14.0": { command: ["/app/server"], args: ["--config", "/app/config.yaml"], env: { PATH: "/usr/local/bin:/usr/bin" }, workdir: "/app", user: "app" },
  "postgres:17": { command: ["docker-entrypoint.sh"], args: ["postgres"], env: { PGDATA: "/var/lib/postgresql/data", PG_MAJOR: "17" }, user: "postgres", stopSignal: "INT" },
  "redis:7.4": { command: ["docker-entrypoint.sh"], args: ["redis-server", "/usr/local/etc/redis.conf"], env: { REDIS_VERSION: "7.4.1" }, workdir: "/data" },
  "ghcr.io/acme/build-runner:4.2": { command: ["/usr/local/bin/runner"], args: ["--queue", "acme/default"], env: { RUNNER_WORKDIR: "/workspace" }, workdir: "/workspace", user: "runner" },
  "python:3.13-slim": { command: ["python3"], args: [], env: { PYTHON_VERSION: "3.13.1", LANG: "C.UTF-8" } },
  "ubuntu:24.04": { command: ["/bin/bash"], args: [], env: { PATH: "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" } },
  "node:22-alpine": { command: ["docker-entrypoint.sh"], args: ["node"], env: { NODE_VERSION: "22.12.0" } },
  "debian:12": { command: ["bash"], args: [], env: {} },
  "alpine:3.21": { command: ["/bin/sh"], args: [], env: {} },
};

export function says(image: string): ImageSays {
  const known = images[image] ?? { command: ["/bin/sh"], args: [], env: {} };
  return { image, ...structuredClone(known) };
}

const controls: Control[] = [
  { kind: "control", name: "ctl-0", at: "10.0.0.10" },
  { kind: "control", name: "ctl-1", at: "10.0.0.11" },
  { kind: "control", name: "ctl-2", at: "10.0.0.12" },
];

export function seedEmpty(): World {
  const world = emptyWorld(person);
  world.controls = structuredClone(controls);
  world.leader = "ctl-1";
  return world;
}

type Plan = {
  name: string;
  image?: string;
  efi?: string;
  cpus: number;
  memory: number;
  on?: string;
  phase: Placed["phase"];
  wanted?: Placed["phase"];
  waiting?: string;
  network: string;
  labels?: Record<string, string>;
  tags?: string[];
  inside?: Inside;
  extra?: (world: World) => Device[];
  ended?: Placed["ended"];
  age: number;
};

export function seedRows(): World {
  return seeded(20261201, seedWorld);
}

function seedWorld(): World {
  const world = seedEmpty();
  world.provider = "https://accounts.google.com";
  world.cluster = "0f3c9a7e5b2d4c81a6e9f0b1c2d3e4f5";
  world.lastReport = ago(60 * 23);
  const history: { body: EventBody; secondsAgo: number }[] = [];
  const happened = (secondsAgo: number, body: EventBody): void => {
    history.push({ body, secondsAgo });
  };

  const members: Member[] = [
    { kind: "worker", name: "wrk-0", at: "10.0.1.10", membership: "serving", placement: "included", health: "alive", cpus: 32, memoryTotal: 128 * GiB, memoryInUse: 61 * GiB, memoryReclaimable: 23 * GiB, memoryGiven: 180 * GiB, overcommit: 2, pool: 1.8 * 1024 * GiB, poolFree: 0.2 * 1024 * GiB, disk: 1.75 * 1024 * GiB, diskUsed: 610 * GiB, diskUnpushed: 12 * GiB, diskCached: 540 * GiB, memoryPutAway: 6 * GiB, putAwayRoom: 250 * GiB, endpoint: { as: 4200001021, endpoint: "10.255.0.10", links: [{ link: "ens6f0np0", up: true }, { link: "ens6f1np1", up: true }] } },
    { kind: "worker", name: "wrk-1", at: "10.0.1.11", membership: "serving", placement: "included", health: "alive", cpus: 32, memoryTotal: 128 * GiB, memoryInUse: 44 * GiB, memoryReclaimable: 31 * GiB, memoryGiven: 96 * GiB, overcommit: "disabled", pool: 1.8 * 1024 * GiB, poolFree: 0.3 * 1024 * GiB, disk: 1.75 * 1024 * GiB, diskUsed: 1.2 * 1024 * GiB, diskUnpushed: 140 * GiB, diskCached: 960 * GiB, memoryPutAway: 0, putAwayRoom: 256 * GiB, endpoint: { as: 4200001022, endpoint: "10.255.0.11", links: [{ link: "ens6f0np0", up: true }, { link: "ens6f1np1", up: false }] } },
    { kind: "worker", name: "wrk-2", at: "10.0.1.12", membership: "serving", placement: "excluded", health: "alive", cpus: 16, memoryTotal: 64 * GiB, memoryInUse: 9 * GiB, memoryGiven: 12 * GiB, overcommit: 1.5, pool: 0.9 * 1024 * GiB, poolFree: 0.2 * 1024 * GiB, disk: 900 * GiB, diskUsed: 120 * GiB, diskUnpushed: 0, diskCached: 90 * GiB },
    { kind: "worker", name: "wrk-3", at: "10.0.1.13", membership: "draining", placement: "included", health: "alive" },
    { kind: "ingress", name: "ing-0", at: "10.0.2.10", membership: "serving", health: "alive" },
    { kind: "ingress", name: "ing-1", at: "10.0.2.11", membership: "serving", health: "alive" },
  ];
  world.members = members;

  const networks: Network[] = [
    { id: id("net"), name: "prod", labels: { env: "prod" }, made: ago(86400 * 41) },
    { id: id("net"), name: "staging", labels: { env: "staging" }, tags: ["preview"], made: ago(86400 * 33) },
    { id: id("net"), name: "build", labels: { team: "ci" }, made: ago(86400 * 12) },
    {
      id: id("net"),
      name: "tenant-fabric",
      labels: { team: "platform" },
      made: ago(86400 * 4),
      range: "10.50.8.0/24",
      extern: {
        kind: "evpn",
        evpn: {
          vni: 10042,
          import: ["65000:10042"],
          export: ["65000:10042"],
          routes: { learned: 12, announced: 3 },
          sessions: { up: 3, of: 4 },
          said: ago(7),
        },
      },
    },
  ];
  world.networks = networks;
  const network = (name: string): string => networks.find((each) => each.name === name)!.id;
  for (const each of networks) happened(Math.floor((Date.now() - Date.parse(each.made)) / 1000), { what: "network-created", network: each.id });

  const disk = (made: Partial<Disk> & { size: number; age: number }): Disk => {
    const { age, ...rest } = made;
    const out: Disk = { id: id("dsk"), ready: true, frozen: false, made: ago(age), ...rest };
    world.disks.push(out);
    return out;
  };

  let octet = 10;
  const address = (): string => `10.20.${Math.floor(octet / 250)}.${(octet++ % 250) + 2}`;

  const plans: Plan[] = [
    { name: "web-1", image: "nginx:1.27", cpus: 2, memory: 2 * GiB, on: "wrk-0", phase: "running", network: "prod", labels: { team: "web", env: "prod" }, tags: ["frontend"], age: 86400 * 20 },
    { name: "web-2", image: "nginx:1.27", cpus: 2, memory: 2 * GiB, on: "wrk-1", phase: "running", network: "prod", labels: { team: "web", env: "prod" }, tags: ["frontend"], age: 86400 * 20 },
    {
      name: "api-1",
      image: "ghcr.io/acme/api:2.14.0",
      cpus: 4,
      memory: 8 * GiB,
      on: "wrk-0",
      phase: "running",
      network: "prod",
      labels: { team: "platform", env: "prod" },
      tags: ["api"],
      inside: { whenItEnds: "restart-on-failure" },
      age: 86400 * 9,
    },
    {
      name: "api-2",
      image: "ghcr.io/acme/api:2.14.0",
      cpus: 4,
      memory: 8 * GiB,
      on: "wrk-1",
      phase: "running",
      wanted: "stopped",
      network: "prod",
      labels: { team: "platform", env: "prod" },
      tags: ["api"],
      inside: { whenItEnds: "restart-on-failure" },
      age: 86400 * 9,
    },
    {
      name: "postgres-main",
      image: "postgres:17",
      cpus: 8,
      memory: 32 * GiB,
      on: "wrk-1",
      phase: "running",
      network: "prod",
      labels: { team: "storage", env: "prod" },
      tags: ["database", "critical"],
      extra: () => [{ kind: "block", name: "data", disk: disk({ name: "postgres-main-data", size: 200 * GiB, labels: { team: "storage", env: "prod" }, tags: ["database"], age: 86400 * 40 }).id, mountAt: "/var/lib/postgresql/data" }],
      age: 86400 * 40,
    },
    { name: "redis-cache", image: "redis:7.4", cpus: 1, memory: 4 * GiB, on: "wrk-2", phase: "paused", network: "prod", labels: { team: "platform", env: "prod" }, age: 86400 * 30 },
    { name: "build-runner-1", image: "ghcr.io/acme/build-runner:4.2", cpus: 8, memory: 16 * GiB, on: "wrk-3", phase: "running", network: "build", labels: { team: "ci" }, tags: ["runner"], age: 86400 * 6 },
    {
      name: "build-runner-2",
      image: "ghcr.io/acme/build-runner:4.2",
      cpus: 8,
      memory: 16 * GiB,
      phase: "hibernated",
      network: "build",
      labels: { team: "ci" },
      tags: ["runner"],
      age: 86400 * 6,
    },
    { name: "build-runner-3", image: "ghcr.io/acme/build-runner:4.2", cpus: 8, memory: 16 * GiB, phase: "stopped", wanted: "running", waiting: "a worker with room for 8 processors and 16 GiB", network: "build", labels: { team: "ci" }, tags: ["runner"], age: 86400 * 2 },
    {
      name: "worker-queue",
      image: "python:3.13-slim",
      cpus: 2,
      memory: 4 * GiB,
      on: "wrk-2",
      phase: "running",
      network: "staging",
      labels: { team: "platform", env: "staging" },
      inside: { command: ["python3"], args: ["/app/worker.py"], workdir: "/app", whenItEnds: "restart" },
      age: 86400 * 15,
    },
    { name: "windows-dev", efi: "https://images.acme.dev/windows-server-2025.raw", cpus: 4, memory: 16 * GiB, on: "wrk-1", phase: "running", network: "staging", labels: { team: "desktop" }, age: 86400 * 4 },
    { name: "debian-vm", efi: "https://cloud.debian.org/images/cloud/bookworm/latest/debian-12-nocloud-amd64.raw", cpus: 2, memory: 4 * GiB, on: "wrk-0", phase: "stopped", network: "staging", labels: { team: "desktop" }, tags: ["sandbox"], age: 86400 * 3 },
    {
      name: "staging-api",
      image: "ghcr.io/acme/api:2.14.0",
      cpus: 2,
      memory: 4 * GiB,
      phase: "hibernated",
      wanted: "running",
      network: "staging",
      labels: { team: "platform", env: "staging" },
      age: 86400 * 8,
    },
    {
      name: "preview-pr-482",
      image: "node:22-alpine",
      cpus: 1,
      memory: 2 * GiB,
      on: "wrk-2",
      phase: "stopped",
      network: "staging",
      labels: { env: "preview", pr: "482" },
      tags: ["preview"],
      inside: { command: ["node"], args: ["server.js"], whenItEnds: "stop" },
      ended: { code: 1 },
      age: 3600 * 5,
    },
  ];

  const machines: Placed[] = [];
  for (const plan of plans) {
    const boot = plan.efi
      ? disk({ name: `${plan.name}-boot`, size: 64 * GiB, labels: plan.labels, age: plan.age + 300 })
      : disk({ name: `${plan.name}-boot`, size: 20 * GiB, says: says(plan.image!), labels: plan.labels, age: plan.age + 120 });
    happened(plan.age + 300, { what: "disk-created", disk: boot.id });
    happened(plan.age + 200, { what: "disk-ready", disk: boot.id });
    const devices: Device[] = [
      { kind: "block", name: "boot", disk: boot.id },
      ...(plan.extra?.(world) ?? []),
      { kind: "net", name: "eth0", network: network(plan.network), address: address(), egress: plan.name.startsWith("build") ? [{ action: "deny", to: "10.0.0.0/8" }, { action: "allow", to: "0.0.0.0/0", protocol: "tcp", ports: [443, 80, 22] }] : true, ...(fakeNames[plan.name] ? { names: fakeNames[plan.name] } : {}) },
    ];
    const machine: Placed = {
      id: id("mch"),
      name: plan.name,
      shape: { cpus: plan.cpus, memory: plan.memory, most: { cpus: plan.cpus * 2, memory: plan.memory * 2 }, kind: plan.efi ? "efi" : "oci", devices },
      phase: plan.phase,
      wanted: plan.wanted ?? plan.phase,
      ...(plan.waiting ? { waiting: plan.waiting } : {}),
      ...(plan.name === "redis-cache" ? { calledOff: { doing: "hibernation" as const, why: "its worker could not write its memory to the pool in time", at: new Date(Date.now() - 1000 * 60 * 42).toISOString() } } : {}),
      ...(plan.name === "preview-pr-482" ? { calledOff: { doing: "start" as const, why: "the point it was to start from could not be kept", at: new Date(Date.now() - 1000 * 60 * 18).toISOString() } } : {}),
      made: ago(plan.age),
    };
    if (plan.labels) machine.labels = { ...plan.labels };
    if (plan.tags) machine.tags = [...plan.tags];
    if (plan.on) machine.on = plan.on;
    if (plan.ended) machine.ended = plan.ended;
    if (!plan.efi) {
      const image = says(plan.image!);
      machine.inside = { command: image.command, args: image.args, ...(image.workdir ? { workdir: image.workdir } : {}), ...(image.user ? { user: image.user } : {}), ...(image.stopSignal ? { stopSignal: image.stopSignal } : {}), ...plan.inside };
    }
    machines.push(machine);
    happened(plan.age, { what: "machine-created", machine: machine.id });
    happened(plan.age - 4, { what: "machine-phase", machine: machine.id, from: "stopped", to: "running" });
  }
  world.machines = machines;
  const machine = (name: string): Placed => machines.find((each) => each.name === name)!;

  const stores: SecretStore[] = [
    { id: id("sto"), name: "prod-db", secrets: ["POSTGRES_PASSWORD", "REPLICATION_PASSWORD"], labels: { team: "storage", env: "prod" }, made: ago(86400 * 40) },
    { id: id("sto"), name: "api", secrets: ["DATABASE_URL", "SESSION_SECRET", "STRIPE_KEY"], labels: { team: "platform", env: "prod" }, made: ago(86400 * 9) },
    { id: id("sto"), name: "tls-legacy", secrets: ["cert", "key"], made: ago(86400 * 120) },
    { id: id("sto"), name: "registry", secrets: ["ghcr-token"], tags: ["ci"], made: ago(86400 * 12) },
  ];
  world.stores = stores;
  world.credentials = [
    { id: id("rcr"), registry: "ghcr.io", username: "acme-ci", secret: { store: stores.find((each) => each.name === "registry")!.id, name: "ghcr-token" }, name: "acme on GitHub", tags: ["ci"], made: ago(86400 * 11) },
    { id: id("rcr"), registry: "docker.io", username: "acmeops", made: ago(86400 * 3) },
  ];
  for (const store of stores) world.values.set(store.id, new Map(store.secrets.map((name) => [name, new TextEncoder().encode(`${name}-value`)])));
  const store = (name: string): string => stores.find((each) => each.name === name)!.id;

  const postgres = machine("postgres-main");
  postgres.inside = { ...postgres.inside, env: { POSTGRES_PASSWORD: { store: store("prod-db"), name: "POSTGRES_PASSWORD" }, POSTGRES_DB: "acme" }, services: [{ service: "backup-agent", config: { bucket: "s3://acme-backups/postgres", every: "6h" } }] };
  for (const name of ["api-1", "api-2"]) {
    const api = machine(name);
    api.inside = { ...api.inside, env: { LOG_LEVEL: "info", DATABASE_URL: { store: store("api"), name: "DATABASE_URL" } }, envFrom: [store("api")], files: [{ path: "/run/secrets/session", secret: { store: store("api"), name: "SESSION_SECRET" }, mode: 0o400, user: "app" }] };
  }

  world.guestServices = [
    { name: "backup-agent", image: "ghcr.io/acme/backup-agent:0.9", command: ["/virtax/services/backup-agent/bin/agent"], hooks: ["before-capture", "after-start-from-point"], keeps: "/var/lib/backup-agent" },
    { name: "clock-sync", image: "ghcr.io/acme/clock-sync:1.1", command: ["/virtax/services/clock-sync/clock-sync"], hooks: ["after-wake", "after-start-from-point"] },
  ];
  world.hostServices = [
    { name: "metadata", at: "169.254.169.254", image: "ghcr.io/acme/metadata:1.3", args: ["--log-level", "info"], config: { region: "fra", tags: true } },
    { name: "metrics", at: "169.254.169.250", image: "ghcr.io/acme/metrics-agent:2.0", command: ["/metrics-agent"], config: { scrape: "15s" }, variables: { REMOTE_WRITE_TOKEN: { store: store("registry"), name: "ghcr-token" }, CLUSTER: "acme-fra" } },
  ];

  disk({ name: "ubuntu-24.04", size: 10 * GiB, says: says("ubuntu:24.04"), tags: ["template"], age: 86400 * 25 });
  disk({ name: "scratch", size: 20 * GiB, labels: { team: "ci" }, age: 86400 * 1 });
  disk({ name: "api-rc", size: 20 * GiB, ready: false, says: says("ghcr.io/acme/api:2.15.0-rc1"), failed: "manifest unknown: ghcr.io/acme/api:2.15.0-rc1 was not found in the registry", labels: { team: "platform" }, age: 3600 * 2 });
  const making = disk({ name: "ubuntu-24.04-fresh", size: 10 * GiB, ready: false, says: says("ubuntu:24.04"), age: 40 });
  setTimeout(() => {
    making.ready = true;
    emit(world, { what: "disk-ready", disk: making.id });
  }, 25_000);

  const point = (of: Placed, name: string, age: number, ready = true): Point => {
    const disks = of.shape.devices.flatMap((device) => {
      if (device.kind !== "block") return [];
      const source = world.disks.find((each) => each.id === device.disk)!;
      const frozen = disk({ size: source.size, frozen: true, says: source.says, labels: of.labels, age });
      return [{ name: device.name, disk: frozen.id }];
    });
    const out: Point = { id: id("pnt"), name, of: of.id, shape: structuredClone(of.shape), disks, ready, made: ago(age) };
    if (of.labels) out.labels = { ...of.labels };
    if (of.tags) out.tags = [...of.tags];
    world.points.push(out);
    happened(age, { what: "point-captured", point: out.id, of: of.id });
    if (ready) happened(age - 20, { what: "point-ready", point: out.id, of: of.id });
    return out;
  };
  point(postgres, "before-upgrade-17.2", 86400 * 12);
  point(postgres, "nightly-2026-11-30", 86400 + 3600 * 3);
  point(machine("web-1"), "golden", 86400 * 18);
  point(machine("build-runner-1"), "warm-cache", 86400 * 5);
  point(machine("api-1"), "release-2.14.0", 86400 * 9 - 600);
  point(machine("windows-dev"), "fresh-install", 86400 * 4 - 3600);
  point(machine("staging-api"), "pre-migration", 86400 * 2);
  const reviewed = machine("preview-pr-482");
  const lost = point(reviewed, "before-review", 60 * 25, false);
  lost.failed = "its machine stopped before all of the point was kept";
  happened(60 * 24, { what: "point-failed", point: lost.id, of: lost.of, why: lost.failed });
  happened(60 * 18, { what: "machine-called-off", machine: reviewed.id, doing: "start", why: "the point it was to start from could not be kept" });
  const nightly = point(postgres, "nightly-2026-12-01", 30, false);
  setTimeout(() => {
    nightly.ready = true;
    emit(world, { what: "point-ready", point: nightly.id, of: nightly.of });
  }, 9000);

  const ranges: Range[] = [
    {
      name: "public",
      use: "ports",
      blocks: ["203.0.113.16/29"],
      held: [16, 17, 18, 19, 20, 21, 22, 23].map((last, index) => ({ address: `203.0.113.${last}`, by: index < 4 ? "ing-0" : "ing-1" })),
    },
    { name: "web", use: "hosts", blocks: ["203.0.113.8/30"], held: [8, 9, 10, 11].map((last, index) => ({ address: `203.0.113.${last}`, by: index < 2 ? "ing-0" : "ing-1" })) },
    { name: "office", use: "ports", blocks: ["198.51.100.40/31"], only: [{ from: 3389, to: 3389 }, { from: 40000, to: 40999 }], held: [{ address: "198.51.100.40", by: "ing-1" }] },
  ];
  world.ranges = ranges;
  const hostAddresses = ranges[1].held.map((held) => held.address);

  const ports: PublicPort[] = [
    { id: id("prt"), name: "postgres", range: "public", address: "203.0.113.16", port: 5432, protocol: "tcp", to: { machine: postgres.id, net: "eth0", port: 5432 }, from: ["198.51.100.0/24", "192.0.2.17"], labels: { team: "storage" }, made: ago(86400 * 30) },
    { id: id("prt"), name: "api-direct", range: "public", address: "203.0.113.17", port: 8080, protocol: "tcp", to: { machine: machine("api-1").id, net: "eth0", port: 8080 }, made: ago(86400 * 8) },
    { id: id("prt"), name: "wireguard", range: "public", address: "203.0.113.20", port: 51820, protocol: "udp", to: { machine: machine("worker-queue").id, net: "eth0", port: 51820 }, tags: ["vpn"], made: ago(86400 * 14) },
    { id: id("prt"), name: "rdp", range: "office", address: "198.51.100.40", port: 3389, protocol: "tcp", to: { machine: machine("windows-dev").id, net: "eth0", port: 3389 }, from: ["198.51.100.0/24"], labels: { team: "desktop" }, made: ago(86400 * 4) },
    { id: id("prt"), name: "redis", range: "public", address: "203.0.113.18", port: 6379, protocol: "tcp", to: { machine: machine("redis-cache").id, net: "eth0", port: 6379 }, from: ["10.0.0.0/8"], made: ago(86400 * 20) },
    { id: id("prt"), range: "public", address: "203.0.113.21", port: 9000, protocol: "tcp", made: ago(86400 * 2) },
  ];
  world.ports = ports;
  for (const each of ports) happened(Math.floor((Date.now() - Date.parse(each.made)) / 1000), { what: "changed", of: "port", id: each.id });

  const sshKey = (name: string, key: string, users?: string[], age = 86400 * 5): SshKey => {
    const out: SshKey = { id: id("shk"), name, key, fingerprint: fingerprint(key), made: ago(age) };
    if (users) out.users = users;
    return out;
  };
  const gateways: Gateway[] = [
    {
      id: id("gtw"),
      name: "runner-ssh",
      range: "public",
      address: "203.0.113.17",
      port: 2222,
      held: "ing-0",
      to: machine("build-runner-1").id,
      hostKey: hostKey(),
      keys: [
        sshKey("laur's laptop", "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIK3mY9cXq0n6c9a1QfJ1oP4WkXbqv2s9xH7yVt3uL0dR laur@mbp"),
        sshKey("ci deploy", "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGq8w2xZp5r1Lk7mN0bV9cT4yH3sD6fJ8aQ2eW1uR5tK deploy@ci", ["runner"]),
      ],
      labels: { team: "ci" },
      made: ago(86400 * 6),
    },
    {
      id: id("gtw"),
      name: "db-admin",
      range: "public",
      address: "203.0.113.19",
      port: 2200,
      held: "ing-0",
      to: postgres.id,
      from: ["198.51.100.0/24"],
      hostKey: hostKey(),
      keys: [sshKey("dba", "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBEm3rL0pQ7xT2v dba@acme", ["postgres", "root"], 86400 * 30)],
      labels: { team: "storage" },
      made: ago(86400 * 30),
    },
    { id: id("gtw"), name: "spare", range: "public", address: "203.0.113.22", port: 2022, held: "ing-1", hostKey: hostKey(), keys: [], made: ago(86400) },
  ];
  world.gateways = gateways;

  world.issuers = [
    { name: "letsencrypt", kind: "acme", directory: "https://acme-v02.api.letsencrypt.org/directory", email: "ops@acme.dev", challenges: ["http-01", "dns-01"] },
    { name: "letsencrypt-dns", kind: "acme", directory: "https://acme-v02.api.letsencrypt.org/directory", email: "ops@acme.dev", challenges: ["dns-01"], account: { keyId: "acct-2208113" } },
    {
      name: "acme-internal",
      kind: "ca",
      certificate: "-----BEGIN CERTIFICATE-----\nMIIBszCCAVmgAwIBAgIUQm9vdHN0cmFwIEFjbWUgSW50ZXJuYWwgQ0EwCgYIKoZI\nzj0EAwIwHzEdMBsGA1UEAwwUQWNtZSBJbnRlcm5hbCBSb290IENBMB4XDTI2MDEw\n-----END CERTIFICATE-----\n",
      days: 30,
    },
  ];
  world.defaultIssuer = "letsencrypt";

  const nameServers = ["ns1.virtax.acme.net", "ns2.virtax.acme.net"];
  const zones: Zone[] = [
    {
      id: id("zon"),
      domain: "apps.acme.dev",
      nameServers,
      delegated: true,
      records: [
        { name: "apps.acme.dev", kind: "txt", values: ["v=spf1 -all"], ttl: 3600, by: "caller" },
        { name: "apps.acme.dev", kind: "caa", values: ['0 issue "letsencrypt.org"'], ttl: 3600, by: "caller" },
        { name: "status.apps.acme.dev", kind: "cname", values: ["acme.statuspage.io"], ttl: 300, by: "caller" },
      ],
      labels: { env: "prod" },
      made: ago(86400 * 35),
    },
    { id: id("zon"), domain: "acme.internal", nameServers, delegated: true, records: [{ name: "vpn.acme.internal", kind: "a", values: ["203.0.113.20"], ttl: 300, by: "caller" }], made: ago(86400 * 28) },
    { id: id("zon"), domain: "preview.acme.dev", nameServers, delegated: false, records: [], tags: ["preview"], made: ago(3600 * 6) },
  ];
  world.zones = zones;

  const certificate = (made: Omit<Certificate, "id" | "made"> & { age: number }): Certificate => {
    const { age, ...rest } = made;
    const out: Certificate = { id: id("crt"), made: ago(age), ...rest };
    world.certificates.push(out);
    return out;
  };
  const www = certificate({ hostnames: ["www.acme.dev", "acme.dev"], source: { kind: "issuer", issuer: "letsencrypt" }, state: "issued", expires: ahead(86400 * 61), age: 86400 * 29 });
  const apiCert = certificate({ hostnames: ["api.apps.acme.dev"], source: { kind: "issuer", issuer: "letsencrypt-dns" }, state: "issued", expires: ahead(86400 * 74), age: 86400 * 16 });
  const preview = certificate({ hostnames: ["*.preview.acme.dev"], source: { kind: "issuer", issuer: "letsencrypt-dns" }, state: "pending", age: 3600 * 5 });
  const grafana = certificate({ hostnames: ["grafana.acme.internal"], source: { kind: "issuer", issuer: "acme-internal" }, state: "issued", expires: ahead(86400 * 22), age: 86400 * 8 });
  const legacy = certificate({
    name: "legacy wildcard",
    hostnames: ["legacy.acme.dev", "*.legacy.acme.dev"],
    source: { kind: "secrets", certificate: { store: store("tls-legacy"), name: "cert" }, key: { store: store("tls-legacy"), name: "key" } },
    state: "issued",
    expires: ahead(86400 * 203),
    labels: { team: "platform" },
    age: 86400 * 120,
  });
  certificate({ name: "old marketing", hostnames: ["old.acme.dev"], source: { kind: "issuer", issuer: "letsencrypt" }, state: "expired", expires: ago(86400 * 3), age: 86400 * 400 });
  const shop = certificate({
    hostnames: ["shop.acme.dev"],
    source: { kind: "issuer", issuer: "letsencrypt" },
    state: "failed",
    why: "urn:ietf:params:acme:error:dns :: DNS problem: NXDOMAIN looking up A for shop.acme.dev - check that a DNS record exists for this domain",
    age: 3600 * 20,
  });

  const host = (made: Omit<Host, "id" | "made"> & { age: number }): Host => {
    const { age, ...rest } = made;
    const out: Host = { id: id("hst"), made: ago(age), ...rest };
    world.hosts.push(out);
    if (out.certificate && out.certificate !== legacy.id) world.forHost.set(out.certificate, out.id);
    return out;
  };
  host({ name: "website", hostname: "www.acme.dev", mode: "http", to: { machine: machine("web-1").id, port: 80 }, certificate: www.id, dns: { by: "owner", addresses: hostAddresses }, resolves: true, ready: true, labels: { team: "web" }, age: 86400 * 29 });
  const apiHost = host({ hostname: "api.apps.acme.dev", mode: "http", to: { machine: machine("api-1").id, port: 8080 }, certificate: apiCert.id, dns: { by: "cluster", zone: zones[0].id }, resolves: true, ready: true, labels: { team: "platform" }, age: 86400 * 16 });
  const previewHost = host({ hostname: "*.preview.acme.dev", mode: "http", to: { machine: machine("preview-pr-482").id, port: 3000 }, certificate: preview.id, dns: { by: "cluster", zone: zones[2].id }, resolves: false, ready: false, tags: ["preview"], age: 3600 * 5 });
  const grafanaHost = host({ hostname: "grafana.acme.internal", mode: "http", to: { machine: machine("worker-queue").id, port: 3000 }, certificate: grafana.id, from: ["198.51.100.0/24"], dns: { by: "cluster", zone: zones[1].id }, resolves: true, ready: true, age: 86400 * 8 });
  host({ name: "database", hostname: "db.acme.dev", mode: "pass", to: { machine: postgres.id, port: 5432 }, proxyProtocol: true, dns: { by: "owner", addresses: hostAddresses }, resolves: true, ready: true, labels: { team: "storage" }, age: 86400 * 25 });
  host({ hostname: "shop.acme.dev", mode: "http", to: { machine: machine("web-2").id, port: 80 }, certificate: shop.id, dns: { by: "owner", addresses: hostAddresses }, resolves: false, ready: false, age: 3600 * 20 });
  host({ name: "old demo", hostname: "demo.acme.dev", mode: "http", dns: { by: "owner", addresses: hostAddresses }, resolves: true, ready: true, tags: ["demo"], age: 86400 * 40 });
  host({ name: "legacy", hostname: "legacy.acme.dev", mode: "tls", to: { machine: machine("api-2").id, port: 8443 }, certificate: legacy.id, dns: { by: "owner", addresses: hostAddresses }, resolves: true, ready: true, age: 86400 * 100 });
  for (const [each, zone] of [[apiHost, zones[0]], [previewHost, zones[2]], [grafanaHost, zones[1]]] as const) {
    zone.records.push({ name: each.hostname, kind: "a", values: hostAddresses, ttl: 60, by: "cluster" });
  }
  for (const each of world.hosts) happened(Math.floor((Date.now() - Date.parse(each.made)) / 1000), { what: "changed", of: "host", id: each.id });
  for (const each of world.certificates) happened(Math.floor((Date.now() - Date.parse(each.made)) / 1000), { what: "changed", of: "certificate", id: each.id });

  const keys: ApiKey[] = [
    { id: id("key"), of: person.id, name: "ci deploy", labels: { team: "ci" }, made: ago(86400 * 40), used: ago(3600 * 2) },
    { id: id("key"), of: person.id, name: "terraform", expires: ahead(86400 * 90), made: ago(86400 * 10), used: ago(86400 * 3) },
    { id: id("key"), of: person.id, name: "laptop sdk", made: ago(3600 * 30) },
  ];
  world.keys = keys;

  world.pairings.push({ code: "QK7-4PZ", pairing: id("pair"), what: "vx on the computer build-7", since: ago(40) });

  happened(86400 * 45, { what: "leader-elected", node: "ctl-0" });
  for (const member of members) happened(86400 * 44, { what: "node-joined", node: member.name });
  happened(86400 * 2 + 600, { what: "leader-elected", node: "ctl-1" });
  happened(3600 * 9, { what: "node-placement", node: "wrk-2", to: "excluded" });
  happened(3600 * 7, { what: "node-health", node: "ing-1", to: "dead" });
  happened(3600 * 7 - 95, { what: "node-health", node: "ing-1", to: "alive" });
  happened(3600 * 3, { what: "node-membership", node: "wrk-3", to: "draining" });
  happened(3600 * 3 - 40, { what: "machine-moved", machine: machine("worker-queue").id, from: "wrk-3", to: "wrk-2" });
  happened(3600 * 3 - 70, { what: "machine-moved", machine: machine("web-2").id, from: "wrk-3", to: "wrk-1" });
  happened(3600 * 2, { what: "machine-phase", machine: machine("build-runner-2").id, from: "running", to: "hibernated" });
  happened(3600 * 1 + 500, { what: "machine-phase", machine: machine("redis-cache").id, from: "running", to: "paused" });
  happened(3600 * 5 - 30, { what: "machine-phase", machine: machine("preview-pr-482").id, from: "running", to: "stopped" });
  happened(1800, { what: "changed", of: "machine", id: machine("api-1").id });
  happened(1500, { what: "machine-phase", machine: machine("staging-api").id, from: "running", to: "hibernated" });
  happened(900, { what: "changed", of: "store", id: store("api") });
  happened(600, { what: "machine-phase", machine: machine("debian-vm").id, from: "running", to: "stopped" });
  happened(120, { what: "disk-created", disk: making.id });
  happened(60, { what: "changed", of: "machine", id: machine("build-runner-3").id });
  happened(20, { what: "changed", of: "machine", id: machine("api-2").id });
  happened(20, { what: "changed", of: "machine", id: machine("staging-api").id });

  history.sort((a, b) => b.secondsAgo - a.secondsAgo);
  const kept = history.slice(-62);
  world.position = 18240;
  for (const each of kept) emit(world, each.body, new Date(Date.now() - each.secondsAgo * 1000));

  for (const each of machines) if (each.shape.kind === "oci" && each.phase !== "stopped") seedLogs(world, each, 400);
  for (const each of machines) if (each.shape.kind === "oci" && each.phase === "stopped") seedLogs(world, each, 30);

  for (const each of machines) if (each.phase !== each.wanted) settle(world, each, 6000, 14000);
  return world;
}


export function fingerprint(key: string): string {
  let hash = 2166136261;
  let out = "";
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  for (let round = 0; round < 43; round++) {
    for (const char of key) hash = Math.imul(hash ^ char.charCodeAt(0), 16777619) >>> 0;
    hash = Math.imul(hash ^ round, 16777619) >>> 0;
    out += alphabet[hash % 64];
  }
  return `SHA256:${out}`;
}

export function hostKey(): { key: string; fingerprint: string } {
  let body = "AAAAC3NzaC1lZDI1NTE5AAAAI";
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  for (let index = 0; index < 43; index++) body += alphabet[between(0, 63)];
  const key = `ssh-ed25519 ${body}`;
  return { key, fingerprint: fingerprint(key) };
}

export { GiB, MiB };
