import { afterEach, expect, test } from "bun:test";
import { connect, failed, VirtaxError, type Client } from "virtax";
import { fake, Failed, type Fake } from "../src/testing/fake.js";
import { canFollow } from "../src/internal/wire.js";

const open: Fake[] = [];
const clients: Client[] = [];

afterEach(async () => {
  for (const client of clients.splice(0)) await client.close();
  for (const server of open.splice(0)) await server.close();
});

async function serve(handlers: Parameters<typeof fake>[0], at?: Parameters<typeof fake>[1]): Promise<Fake> {
  const server = await fake(handlers, at);
  open.push(server);
  return server;
}

async function client(options: { apiKey?: string; session?: string } = {}): Promise<Client> {
  const made = await connect({ endpoint: "api.virtax.example", ...options });
  clients.push(made);
  return made;
}

const network = { id: "net_n1", name: "office", labels: { team: "a" }, tags: [], made: { seconds: 1, nanos: 0 } };

test("every call carries the API key as a bearer", async () => {
  const server = await serve({ "Network.Get": () => network });
  const c = await client({ apiKey: "secret-1" });
  const got = await c.network.get("net_n1");
  expect(got).toEqual({ id: "net_n1", name: "office", labels: { team: "a" } });
  const calls = server.calls.filter((call) => call.method === "Network.Get");
  expect(calls.map((call) => call.authorization)).toEqual(["Bearer secret-1"]);
  expect(calls[0]?.request).toMatchObject({ network: "net_n1" });
});

test("a session's token is carried the same way, and no proof carries nothing", async () => {
  const server = await serve({ "Network.Get": () => network });
  await (await client({ session: "token-1" })).network.get("net_n1");
  await (await client()).network.get("net_n1");
  expect(server.calls.filter((call) => call.method === "Network.Get").map((call) => call.authorization)).toEqual(["Bearer token-1", undefined]);
});

test("a failure's detail message, found by its reason, gives its class, its code and its fields", async () => {
  await serve({
    "Machine.Get": () => {
      throw new Failed("missing", "no such machine", { machine: "mch_m9" });
    },
  });
  const error = await (await client()).machine.get("mch_m9").catch((caught: unknown) => caught);
  expect(failed(error, "missing")).toBe(true);
  expect((error as VirtaxError).failure).toEqual({ class: "missing", code: "no-such-machine", machine: "mch_m9", message: "no such machine" });
});

test("a failure's detail message named by the server gives its code", async () => {
  await serve({
    "Disk.Remove": () => {
      throw new Failed("conflict", "a point still has the disk", { disk: "dsk_d1", point: "pnt_p1" }, "virtax.machine.DiskHeld");
    },
  });
  const error = await (await client()).disk.remove("dsk_d1").catch((caught: unknown) => caught);
  expect(failed(error, "conflict")).toBe(true);
  expect((error as VirtaxError).failure).toEqual({ class: "conflict", code: "disk-held-by-point", disk: "dsk_d1", point: "pnt_p1", message: "a point still has the disk" });
});

test("a disk another worker has not let go of names that worker", async () => {
  await serve({
    "Machine.Plug": () => {
      throw new Failed("conflict", "another worker has not let the disk go yet", { disk: "dsk_d1", worker: "worker-1" }, "virtax.machine.DiskNotLetGo");
    },
  });
  const machines = (await client()).machine;
  const error = await machines
    .addDevice("mch_m1", machines.device.block({ disk: "dsk_d1", name: "extra" }))
    .catch((caught: unknown) => caught);
  expect(failed(error, "conflict")).toBe(true);
  expect((error as VirtaxError).failure).toEqual({
    class: "conflict",
    code: "disk-not-let-go",
    disk: "dsk_d1",
    worker: "worker-1",
    message: "another worker has not let the disk go yet",
  });
});

test("a failure without details takes its code from its reason", async () => {
  await serve({
    "Machine.Wake": () => {
      throw new Failed("exhausted", "no worker has room for the machine");
    },
  });
  const error = await (await client()).machine.wake("mch_m1").catch((caught: unknown) => caught);
  expect((error as VirtaxError).failure).toMatchObject({ class: "exhausted", code: "no-room" });
});

test("an operation the server does not answer yet is unavailable", async () => {
  await serve({});
  const error = await (await client()).network.list().catch((caught: unknown) => caught);
  expect(failed(error, "unavailable")).toBe(true);
  expect((error as VirtaxError).failure.code as string).toBe("unimplemented");
});

test("an id goes to the API exactly as it is given", async () => {
  const server = await serve({});
  const c = await client();
  await c.machine.get("dsk_x" as `mch_${string}`).catch(() => undefined);
  expect(server.calls.filter((call) => call.method === "Machine.Get").map((call) => call.request)).toEqual([{ machine: "dsk_x" }]);
});

test("a loopback-only connection stays on loopback", () => {
  expect(canFollow(["127.0.0.1", "::1"], "10.79.0.10")).toBe(false);
  expect(canFollow(["127.0.0.1"], "127.0.0.2")).toBe(true);
  expect(canFollow(["127.0.0.2"], "::1")).toBe(true);
  expect(canFollow(["127.0.0.1", "10.79.0.10"], "10.79.0.10")).toBe(true);
});

test("a second cluster's dialer cannot redirect a client that is already open", async () => {
  const first = await serve({ "Network.Get": () => network });
  const a = await client();
  const second = await serve({ "Network.Get": () => network });
  const b = await client();
  await a.network.get("net_n1");
  await b.network.get("net_n1");
  for (const server of [first, second]) {
    expect(server.calls.filter((call) => call.method === "Network.Get")).toHaveLength(1);
  }
});

test("calls go to the leader once it is known", async () => {
  const twoAddresses = async (): Promise<[Fake, Fake]> => {
    for (;;) {
      const leader = await serve({ "Network.Get": () => network }, { address: "127.0.0.1", dial: false });
      const other = await serve(
        {
          "Cluster.Nodes": () => ({ controls: [{ name: "c1", at: "127.0.0.1" }, { name: "c2", at: "127.0.0.2" }], members: [], leader: "c1" }),
          "Network.Get": () => network,
        },
        { address: "127.0.0.2", port: leader.port },
      ).catch(() => undefined);
      if (other) return [leader, other];
    }
  };
  const [leader, other] = await twoAddresses();
  const c = await client();
  await c.network.get("net_n1");
  expect(leader.calls.map((call) => call.method)).toContain("Network.Get");
  expect(other.calls.map((call) => call.method)).toEqual(["Cluster.Nodes"]);
});

test("a stream of events arrives as the sketch's events", async () => {
  await serve({
    "Cluster.Events": (call) => {
      call.write({ at: 1, time: { seconds: 10, nanos: 0 }, machine_phase: { machine: "mch_m1", from: "PHASE_STOPPED", to: "PHASE_RUNNING" } });
      call.write({ at: 2, time: { seconds: 11, nanos: 0 }, changed: { of: "OF_HOST", id: "hst_h1", gone: false } });
      call.write({ at: 3, time: { seconds: 12, nanos: 0 }, node_health: { node: "w1", to: "TO_DEAD" } });
      call.write({ at: 4, time: { seconds: 13, nanos: 0 }, machine_called_off: { machine: "mch_m1", doing: "DOING_MOVE", why: "the other worker has no room" } });
      call.write({ at: 5, time: { seconds: 14, nanos: 0 }, point_failed: { point: "pnt_p1", of: "mch_m1", why: "its machine stopped before all of the point was kept" } });
    },
  });
  const events = [];
  for await (const event of (await client()).events.watch({ after: 0 })) events.push(event);
  expect(events).toEqual([
    { at: 1, time: new Date(10_000), what: "machine-phase", machine: "mch_m1", from: "stopped", to: "running" },
    { at: 3, time: new Date(12_000), what: "node-health", node: "w1", health: "dead" },
    { at: 4, time: new Date(13_000), what: "machine-called-off", machine: "mch_m1", doing: "move", why: "the other worker has no room" },
    { at: 5, time: new Date(14_000), what: "point-failed", point: "pnt_p1", of: "mch_m1", why: "its machine stopped before all of the point was kept" },
  ]);
});

test("a command runs inside with its input, and its output and exit come back", async () => {
  const server = await serve({
    "Inside.Exec": (call) =>
      new Promise<void>((resolve) => {
        let typed = "";
        call.on("data", (request: any) => {
          if (request.start) call.write({ output: Buffer.from(`ran ${request.start.exec.command.join(" ")}\n`) });
          else if (request.typed?.bytes) typed += Buffer.from(request.typed.bytes).toString();
          else if (request.typed?.end) {
            call.write({ errors: Buffer.from(typed) });
            call.write({ exited: { code: 3 } });
            resolve();
          }
        });
      }),
  });
  const result = await (await client()).machine.exec("mch_m1", ["uname", "-a"], { input: "hello", timeout: 5 });
  expect(new TextDecoder().decode(result.output)).toBe("ran uname -a\n");
  expect(new TextDecoder().decode(result.errors)).toBe("hello");
  expect(result.code).toBe(3);
  expect(server.calls.find((call) => call.method === "Inside.Exec")).toBeDefined();
});

test("a machine says what it is waiting for, when it is", async () => {
  const placed = (waiting?: string) => ({
    id: "mch_m1",
    shape: { cpus: 1, memory: 1 << 30, kind: "KIND_OCI", devices: [] },
    phase: "PHASE_STOPPED",
    wanted: "PHASE_RUNNING",
    ...(waiting ? { waiting } : {}),
  });
  await serve({ "Machine.Get": ({ request }) => placed(request.machine === "mch_m1" ? "no worker has room for it" : undefined), "Port.List": () => ({ ports: [] }), "Host.List": () => ({ hosts: [] }) });
  const c = await client();
  expect((await c.machine.get("mch_m1")).waiting).toBe("no worker has room for it");
  expect((await c.machine.get("mch_m2")).waiting).toBeUndefined();
});

test("the cluster says its build and which nodes run another; a node and a range carry theirs", async () => {
  await serve({
    "Cluster.Version": () => ({ build: "3f2c1ab", differing: ["worker-2"], rules: 1, raise: { to: 2, waits_for: [{ node: "worker-2", applies: { from: 1, to: 1 } }, { node: "ingress-1" }] } }),
    "Cluster.Nodes": () => ({
      controls: [{ name: "control-1", at: "10.0.0.1", build: "3f2c1ab", applies: { from: 1, to: 2 } }],
      members: [{ node: { worker: { name: "worker-2", at: "10.0.0.12" } }, membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE", build: "9e8d7c6", applies: { from: 1, to: 1 } }],
      leader: "control-1",
    }),
    "Range.Get": () => ({ name: "ports", use: "RANGE_USE_PORTS", blocks: ["192.0.2.10/32"], only: [{ from: 20000, to: 20999 }, { from: 443, to: 443 }], held: [] }),
  });
  const c = await client();
  expect(await c.cluster.version()).toEqual({
    build: "3f2c1ab",
    differing: ["worker-2"],
    rules: 1,
    raise: { to: 2, waitsFor: [{ node: "worker-2", applies: { from: 1, to: 1 } }, { node: "ingress-1" }] },
  });
  expect((await c.node.list()).map((node) => [node.name, node.build, node.applies])).toEqual([
    ["control-1", "3f2c1ab", { from: 1, to: 2 }],
    ["worker-2", "9e8d7c6", { from: 1, to: 1 }],
  ]);
  expect((await c.range.get("ports")).only).toEqual([
    { from: 20000, to: 20999 },
    { from: 443, to: 443 },
  ]);
});

test("the SDK says its own version, the one in its package.json", async () => {
  const { sdkVersion } = await import("virtax");
  const manifest = await Bun.file(new URL("../package.json", import.meta.url)).json();
  expect(sdkVersion).toBe(manifest.version);
});

test("a machine's stop signal is sent when it is made and read back, and an image says its own", async () => {
  let made: any;
  await serve({
    "Disk.FromImage": () => ({ id: "dsk_i1" }),
    "Disk.Ready": () => ({ id: "dsk_i1", ready: true, says: { image: "docker.io/library/debian:13", command: ["/sbin/init"], args: [], env: {}, stop_signal: "RTMIN+3" } }),
    "Machine.Create": ({ request }) => {
      made = request;
      return { id: "mch_m1", shape: { cpus: 1, memory: 2 ** 30, kind: "KIND_OCI", devices: [] }, inside: { run: request.start.oci.inside.run }, phase: "PHASE_STOPPED", wanted: "PHASE_RUNNING" };
    },
    "Port.List": () => ({ ports: [] }),
    "Host.List": () => ({ hosts: [] }),
  });
  const c = await client();
  const image = await c.image.oci("docker.io/library/debian:13");
  expect(image.defaults.stopSignal).toBe("RTMIN+3");
  const machine = await c.machine.create({ cpus: 1, memory: 2 ** 30, from: image, stopSignal: "RTMIN+3", user: "1000" });
  expect(made.start.oci.inside.run).toMatchObject({ stop_signal: "RTMIN+3", user: "1000" });
  expect(machine).toMatchObject({ stopSignal: "RTMIN+3", user: "1000" });
});

test("a write is sent in chunks of at most a mebibyte, whatever it is given as", async () => {
  const sizes: number[] = [];
  await serve({
    "Fs.Write": (call: any) =>
      new Promise((resolve) => {
        call.on("data", (request: any) => {
          if (request["chunk"]) sizes.push(request["chunk"]["bytes"].byteLength);
        });
        call.on("end", () => resolve({}));
      }),
  });
  const c = await client();
  await c.machine.fs.write("mch_m1", "/big", new Uint8Array(3.5 * 2 ** 20));
  expect(sizes).toEqual([2 ** 20, 2 ** 20, 2 ** 20, 2 ** 19]);
  sizes.length = 0;
  await c.machine.fs.write("mch_m1", "/parts", [new Uint8Array(2 ** 20 + 10), new Uint8Array(5)]);
  expect(sizes).toEqual([2 ** 20, 10, 5]);
});

test("an issuer says the ways it proves a name, and an older answer with one way still reads as a list", async () => {
  await serve({
    "Issuer.Get": ({ request }) =>
      request.issuer === "both"
        ? { issuer: { acme: { name: "both", directory: "https://acme.example/directory", challenges: ["CHALLENGE_HTTP_01", "CHALLENGE_DNS_01"] } }, default: true }
        : { issuer: { acme: { name: "older", directory: "https://acme.example/directory", challenge: "CHALLENGE_DNS_01" } }, default: false },
  });
  const c = await client();
  expect(await c.issuer.get("both")).toMatchObject({ kind: "acme", challenges: ["http-01", "dns-01"] });
  expect(await c.issuer.get("older")).toMatchObject({ kind: "acme", challenges: ["dns-01"] });
});

test("a machine to bring back says which worker it moved to and whether that worker answered", async () => {
  const sent: ["conflict" | "unavailable", string, string, Record<string, string>, string][] = [
    ["conflict", "runs-there", "the worker the machine moved to runs it", { machine: "mch_m1", on: "worker-1" }, "virtax.cluster.RunsThere"],
    ["conflict", "not-heard", "the worker the machine moved to has not said whether it runs the machine", { machine: "mch_m1", on: "worker-1" }, "virtax.control.machine.NotHeard"],
    ["unavailable", "not-settled", "the worker the machine moved to answers and cannot say yet whether it runs the machine", { machine: "mch_m1", on: "worker-1" }, "virtax.control.machine.NotSettled"],
    ["conflict", "not-arriving", "the machine is not between two workers", { machine: "mch_m1" }, "virtax.cluster.NotArriving"],
    ["conflict", "not-arriving", "the machine is not between two workers", { machine: "mch_m1" }, "virtax.control.machine.NotArriving"],
  ];
  for (const [cls, code, message, fields, name] of sent) {
    await serve({
      "Machine.Back": () => {
        throw new Failed(cls, message, fields, name);
      },
    });
    const error = await (await client()).machine.back("mch_m1", { silent: true }).catch((caught: unknown) => caught);
    expect(failed(error, cls)).toBe(true);
    const expected: Record<string, unknown> = { class: cls, code, ...fields, message };
    expect((error as VirtaxError).failure as unknown).toEqual(expected);
  }
});

test("a host that points nowhere reads with no target, as the control API answers it", async () => {
  const nowhere = { id: "hst_h1", hostname: "a.example.com", mode: "MODE_HTTP", to: null, from: [], wakes: false, dns: "owner", owner: { addresses: [] }, ready: true, labels: {}, tags: [], made: { seconds: 1, nanos: 0 } };
  const somewhere = { ...nowhere, id: "hst_h2", hostname: "b.example.com", to: { machine: "mch_m1", port: 80 } };
  const { to: _, ...absent } = { ...nowhere, id: "hst_h3", hostname: "c.example.com" };
  await serve({
    "Host.List": () => ({ hosts: [nowhere, somewhere, absent] }),
    "Host.Get": () => nowhere,
    "Host.Point": () => nowhere,
  });
  const c = await client();
  const hosts = await c.host.list();
  expect(hosts.map((host) => host.to)).toEqual([undefined, { machine: "mch_m1", port: 80 }, undefined]);
  expect((await c.host.get("hst_h1")).to).toBeUndefined();
  expect((await c.host.point("hst_h1", undefined)).to).toBeUndefined();
});

test("a host reads whether its name resolves and when it was made, as the control API answers it", async () => {
  const waiting = { id: "hst_h1", hostname: "a.example.com", mode: "MODE_HTTP", to: { machine: "mch_m1", port: 80 }, from: [], wakes: false, dns: "owner", owner: { addresses: ["192.0.2.1"] }, resolves: false, ready: false, labels: {}, tags: [], made: { seconds: 1796900000, nanos: 500000000 } };
  const resolved = { ...waiting, id: "hst_h2", hostname: "b.example.com", resolves: true };
  await serve({
    "Host.List": () => ({ hosts: [waiting, resolved] }),
    "Host.Get": () => resolved,
  });
  const c = await client();
  const hosts = await c.host.list();
  expect(hosts.map((host) => [host.resolves, host.ready, host.made.getTime()])).toEqual([
    [false, false, 1796900000500],
    [true, false, 1796900000500],
  ]);
  expect((await c.host.get("hst_h2")).resolves).toBe(true);
});

test("a net's rule that cannot be read and a request that leaves out a field are typed failures, as the control API answers them", async () => {
  const answers = [
    new Failed("invalid", "a part of a rule cannot be read", { rule: 1, what: "WHAT_PORTS" }, "virtax.machine.RuleNotRead"),
    new Failed("invalid", "a part of a rule cannot be read", { rule: 0, what: "WHAT_ACTION" }, "virtax.machine.RuleNotRead"),
    new Failed("invalid", "the request leaves out egress", { field: "egress" }, "virtax.NotGiven"),
  ];
  await serve({
    "Machine.Egress": () => {
      throw answers.shift();
    },
  });
  const c = await client();
  const failure = async () => ((await c.machine.setEgress("mch_m1", "eth0", [{ action: "allow", to: "10.0.0.0/8" }]).catch((caught: unknown) => caught)) as VirtaxError).failure as unknown;
  expect(await failure()).toEqual({ class: "invalid", code: "rule-not-read", rule: 1, what: "ports", message: "a part of a rule cannot be read" });
  expect(await failure()).toEqual({ class: "invalid", code: "rule-not-read", rule: 0, what: "action", message: "a part of a rule cannot be read" });
  expect(await failure()).toEqual({ class: "invalid", code: "not-given", field: "egress", message: "the request leaves out egress" });
});

test("a net whose kept egress says nothing reads as letting nothing out, as a worker carries it out", async () => {
  const net = (name: string, egress: unknown) => ({ net: { name, network: "net_n1", address: "10.64.0.2", egress, names: [] } });
  await serve({
    "Machine.Get": () => ({
      id: "mch_m1",
      shape: { cpus: 1, memory: 1 << 30, kind: "KIND_OCI", devices: [net("said-nothing", {}), net("all", { everything: true }), net("none", { everything: false })] },
      phase: "PHASE_RUNNING",
      wanted: "PHASE_RUNNING",
    }),
  });
  const machine = await (await client()).machine.get("mch_m1");
  expect(machine.devices.map((device) => (device.kind === "net" ? [device.name, device.egress] : []))).toEqual([
    ["said-nothing", false],
    ["all", true],
    ["none", false],
  ]);
});
