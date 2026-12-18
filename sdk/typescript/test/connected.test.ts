import { afterEach, expect, test } from "bun:test";
import { connect, GiB, VirtaxError, type Client, type Evpn, type EvpnSeen, type Extern, type Network } from "virtax";
import { control, type Control } from "../src/testing/control.js";

let cluster: Control | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await cluster?.close();
  cluster = undefined;
  client = undefined;
});

async function serve(handlers: Parameters<typeof control>[0] = {}): Promise<Client> {
  cluster = await control(handlers);
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  return client;
}

async function refusal(promise: Promise<unknown>): Promise<VirtaxError["failure"]> {
  const error = await promise.then(
    () => undefined,
    (caught: unknown) => caught,
  );
  expect(error).toBeInstanceOf(VirtaxError);
  return (error as VirtaxError).failure;
}

const fabric: Extern = { kind: "evpn", evpn: { vni: 10042, import: ["65000:10042", "65000:1"], export: ["65000:10042"] } };

/** The kind's own object, once the kind is known: the only way to it. */
function evpnOf(network: Network): EvpnSeen {
  if (network.extern?.kind !== "evpn") throw new Error("not connected to an EVPN fabric");
  return network.extern.evpn;
}

test("a connected network is made with its fabric, read back with what its hosts said, and its targets changed", async () => {
  const c = await serve();
  const made = await c.network.create({ name: "fabric", range: "10.200.0.0/24", extern: fabric });
  expect(made.range).toBe("10.200.0.0/24");
  expect(made.extern).toEqual({
    kind: "evpn",
    evpn: { vni: 10042, import: ["65000:10042", "65000:1"], export: ["65000:10042"], routes: { learned: 0, announced: 0 }, sessions: { up: 0, of: 0 } },
  });
  expect("said" in evpnOf(made)).toBe(false);
  expect(evpnOf(await c.network.get(made))).toEqual(evpnOf(made));
  expect((await c.network.list()).map((one) => one.extern?.kind)).toEqual(["evpn"]);

  const changed = await c.network.update(made, { extern: { kind: "evpn", evpn: { export: ["65000:7"] } } });
  expect(evpnOf(changed).import).toEqual(["65000:10042", "65000:1"]);
  expect(evpnOf(changed).export).toEqual(["65000:7"]);

  const own = await c.network.create({ name: "own" });
  expect("extern" in own).toBe(false);
  expect(await refusal(c.network.update(own, { extern: { kind: "evpn", evpn: { import: ["65000:1"] } } }))).toEqual({
    class: "conflict",
    code: "not-connected",
    network: own.id,
    message: "the network is not connected to anything outside the cluster",
  });
});

test("what a connected network is refused, as control refuses it", async () => {
  const c = await serve();
  expect((await refusal(c.network.create({ extern: fabric }))).code).toBe("no-range-given");
  expect(await refusal(c.network.create({ range: "10.64.4.0/24", extern: fabric }))).toMatchObject({ code: "in-own-addresses", range: "10.64.4.0/24", addresses: "10.64.0.0/10" });
  expect(await refusal(c.network.create({ range: "10.200.0.0/24", extern: { kind: "evpn", evpn: { ...fabric.evpn, vni: 16777216 } } }))).toMatchObject({ code: "not-a-vni", vni: 16777216 });
  expect(await refusal(c.network.create({ range: "10.200.0.0/24", extern: { kind: "evpn", evpn: { ...fabric.evpn, export: ["65536:4294967296"] } } }))).toMatchObject({
    code: "not-a-target",
    target: "65536:4294967296",
  });
  expect(await refusal(c.network.create({ range: "10.200.0.0/24", extern: { kind: "evpn", evpn: { ...fabric.evpn, import: [] } } }))).toMatchObject({ code: "no-targets", missing: "import" });

  // Two routed networks are two scopes: the very same range is no hindrance, and within one it is.
  await c.network.create({ range: "10.200.0.0/24", extern: fabric });
  await c.network.create({ range: "10.200.0.0/24", extern: { kind: "evpn", evpn: { ...fabric.evpn, vni: 20000 } } });
  expect((await refusal(c.network.create({ range: "10.200.0.0/25", extern: fabric }))).code).toBe("range-taken");
});

test("what only the cluster can know cannot be sent: a network read back is no network to make", () => {
  const seen: EvpnSeen = { ...fabric.evpn, routes: { learned: 1, announced: 1 }, sessions: { up: 1, of: 1 } };
  // @ts-expect-error an EvpnSeen carries what the cluster has seen, and an Evpn cannot
  const sent: Evpn = seen;
  expect(sent).toBeDefined();
});

test("a worker's endpoint in a fabric is read with each link's session", async () => {
  const endpoint = { as: 4200001021, endpoint: "192.0.2.21", links: [{ link: "ens6f0np0", up: true }, { link: "ens6f1np1", up: false }] };
  const c = await serve({
    handlers: {
      "Cluster.Node": () => ({
        member: { node: { worker: { name: "w-1", at: "10.0.0.1" } }, membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE", endpoint },
      }),
    },
  });
  expect((await c.node.get("w-1")).endpoint).toEqual(endpoint);
});

test("a network connected by a kind this SDK does not know reads as unknown, never as connected to nothing", async () => {
  // A newer cluster's extern decodes here with no member this build knows: the extern is there, its kind is not.
  const c = await serve({ handlers: { "Network.Get": () => ({ id: "net_n", range: "10.200.0.0/24", extern: {} }), "Network.List": () => ({ networks: [{ id: "net_n", extern: {} }, { id: "net_o" }] }) } });
  const read = await c.network.get("net_n");
  expect(read.extern).toEqual({ kind: "unknown" });
  expect((await c.network.list()).map((one) => one.extern)).toEqual([{ kind: "unknown" }, undefined]);
});

test("a reader narrows by kind before it reads a kind's own object, and a network read back is no change to send", async () => {
  const c = await serve();
  const network = await c.network.create({ range: "10.200.0.0/24", extern: fabric });
  // @ts-expect-error with a kind this SDK does not know beside evpn, evpn is there only once the kind says so
  expect(network.extern?.evpn.vni).toBe(10042);
  if (network.extern?.kind === "evpn") expect(network.extern.evpn.vni).toBe(10042);
  const seen = network.extern;
  if (seen?.kind !== "evpn") throw new Error("connected to evpn");
  // @ts-expect-error what the cluster has seen of a network is not what of it can be said anew
  await c.network.update(network, { extern: seen }).catch(() => undefined);
});

test("a connected network is judged in control's order: its form, its range given, free in its scope, then clear of the cluster's own", async () => {
  const c = await serve();
  const evpn = (over: Partial<Evpn>): Extern => ({ kind: "evpn", evpn: { ...fabric.evpn, ...over } });
  const seventeen = Array.from({ length: 17 }, (_, at) => `65000:${at}`);
  // The form before the range: no range given, and still the number is what is said.
  expect((await refusal(c.network.create({ extern: evpn({ vni: 0 }) }))).code).toBe("not-a-vni");
  // Each list on its own, import first: empty, then over its limit, then the first that is no target.
  expect(await refusal(c.network.create({ extern: evpn({ import: ["bad"], export: [] }) }))).toMatchObject({ code: "not-a-target", target: "bad" });
  expect(await refusal(c.network.create({ extern: evpn({ import: [], export: ["bad"] }) }))).toMatchObject({ code: "no-targets", missing: "import" });
  expect(await refusal(c.network.create({ extern: evpn({ import: seventeen }) }))).toMatchObject({ code: "over-limit", what: "targets" });
  expect(await refusal(c.network.create({ extern: evpn({ export: seventeen }) }))).toMatchObject({ code: "over-limit", what: "targets" });
  await c.network.create({ range: "10.200.0.0/24", extern: evpn({ import: seventeen.slice(1) }) });
  // A range taken in the scope is said before one in the cluster's own addresses.
  await c.network.create({ range: "10.64.4.0/24" });
  expect((await refusal(c.network.create({ range: "10.200.0.0/25", extern: fabric }))).code).toBe("range-taken");
  expect((await refusal(c.network.create({ range: "10.64.4.0/24", extern: fabric }))).code).toBe("in-own-addresses");

  const made = await c.network.list().then((all) => all.find((one) => one.range === "10.200.0.0/24")!);
  expect(await refusal(c.network.update(made, { extern: { kind: "evpn", evpn: { export: seventeen } } }))).toMatchObject({ code: "over-limit", what: "targets" });
  expect(await refusal(c.network.update(made, { extern: { kind: "evpn", evpn: { import: [] } } }))).toMatchObject({ code: "no-targets", missing: "import" });
});

test("nothing of the cluster's ingress side is pointed at a net of a connected network", async () => {
  const c = await serve();
  const connected = await c.network.create({ range: "10.200.0.0/24", extern: fabric });
  const own = await c.network.create({ name: "own" });
  const image = () => c.image.oci("docker.io/library/alpine:3");
  const only = await c.machine.create({ cpus: 1, memory: GiB(1), from: await image(), devices: [c.machine.device.net({ network: connected, name: "fabric" })] });
  const refusedAs = (machine: string, net: string) => ({ class: "conflict", code: "net-connected", machine, net });

  // A port by the net it names; a host and an SSH gateway by the machine's first net.
  expect(await refusal(c.port.allocate({ range: "public", protocol: "tcp", to: { machine: only.id, net: "fabric", port: 80 } }))).toMatchObject(refusedAs(only.id, "fabric"));
  expect(await refusal(c.host.create({ hostname: "a.example.com", to: { machine: only.id, port: 80 } }))).toMatchObject(refusedAs(only.id, "fabric"));
  expect(await refusal(c.gateway.create({ range: "public", to: only.id }))).toMatchObject(refusedAs(only.id, "fabric"));
  const port = await c.port.allocate({ range: "public", protocol: "tcp" });
  expect(await refusal(c.port.point(port, { machine: only.id, net: "fabric", port: 80 }))).toMatchObject(refusedAs(only.id, "fabric"));

  // A machine reached both ways has a second net, of the cluster's own, first, and the way in points at that one.
  const both = await c.machine.create({ cpus: 1, memory: GiB(1), from: await image(), devices: [c.machine.device.net({ network: own, name: "main" }), c.machine.device.net({ network: connected, name: "fabric" })] });
  await c.host.create({ hostname: "b.example.com", to: { machine: both.id, port: 80 } });
  await c.port.point(port, { machine: both.id, net: "main", port: 80 });
  expect(await refusal(c.port.point(port, { machine: both.id, net: "fabric", port: 80 }))).toMatchObject(refusedAs(both.id, "fabric"));

  // A connected net does not become the first of a machine a host reaches.
  const bare = await c.machine.create({ cpus: 1, memory: GiB(1), from: await image(), devices: [] });
  await c.host.create({ hostname: "c.example.com", to: { machine: bare.id, port: 80 } });
  expect(await refusal(c.machine.addDevice(bare, c.machine.device.net({ network: connected, name: "fabric" })))).toMatchObject(refusedAs(bare.id, "fabric"));
  await c.machine.addDevice(bare, c.machine.device.net({ network: own, name: "main" }));
  await c.machine.addDevice(bare, c.machine.device.net({ network: connected, name: "fabric" }));
});

test("the routed network's form is judged before the network and its name, labels and tags, as control's door is before the change", async () => {
  const c = await serve();
  const long = "n".repeat(129);
  // Create: the form, then the limits, then the range given.
  expect((await refusal(c.network.create({ name: long, extern: { kind: "evpn", evpn: { ...fabric.evpn, vni: 0 } } }))).code).toBe("not-a-vni");
  expect(await refusal(c.network.create({ name: long, extern: fabric }))).toMatchObject({ code: "over-limit", what: "name" });
  expect((await refusal(c.network.create({ extern: fabric }))).code).toBe("no-range-given");
  // Update: the targets' form, then the network, then the limits, then whether it is connected.
  const nothing = { kind: "evpn", evpn: { import: [] } } as const;
  expect(await refusal(c.network.update("net_none", { extern: nothing }))).toMatchObject({ code: "no-targets", missing: "import" });
  expect((await refusal(c.network.update("net_none", { name: long, extern: { kind: "evpn", evpn: { import: ["65000:1"] } } }))).code).toBe("no-such-network");
  const own = await c.network.create({ name: "own" });
  expect(await refusal(c.network.update(own, { name: long, extern: { kind: "evpn", evpn: { import: ["65000:1"] } } }))).toMatchObject({ code: "over-limit", what: "name" });
  expect((await refusal(c.network.update(own, { extern: { kind: "evpn", evpn: { import: ["65000:1"] } } }))).code).toBe("not-connected");
});

test("route targets are counted by value, as control counts them: two spellings of one target are one", async () => {
  const c = await serve();
  const sixteen = Array.from({ length: 16 }, (_, at) => `65000:${at}`);
  const seventeenSpellings = [...sixteen, "065000:0"];
  const made = await c.network.create({ range: "10.200.0.0/24", extern: { kind: "evpn", evpn: { ...fabric.evpn, import: seventeenSpellings, export: seventeenSpellings } } });
  expect(made.extern?.kind).toBe("evpn");
  await c.network.update(made, { extern: { kind: "evpn", evpn: { import: seventeenSpellings } } });
  const seventeen = [...sixteen, "65000:16"];
  expect(await refusal(c.network.update(made, { extern: { kind: "evpn", evpn: { export: seventeen } } }))).toMatchObject({ code: "over-limit", what: "targets" });
});
