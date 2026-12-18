import { afterEach, beforeAll, describe, expect, test } from "bun:test";
import type { Api } from "../src/api/api";
import type { Member } from "../src/api/types/cluster";
import type { Network } from "../src/api/types/model";

type Kit = {
  React: typeof import("react");
  act: typeof import("react").act;
  createRoot: typeof import("react-dom/client").createRoot;
  NetworkSheet: typeof import("../src/console/networks/sheet").NetworkSheet;
  Networks: typeof import("../src/console/networks/networks").Networks;
  NewNetwork: typeof import("../src/console/networks/new").NewNetwork;
  ready: typeof import("../src/console/networks/new").ready;
  NodeSheet: typeof import("../src/console/cluster/node-sheet").NodeSheet;
  evpnOf: typeof import("../src/api/types/model").evpnOf;
  fakeApi: typeof import("../src/api/fake").fakeApi;
  api: Api;
};

let kit: Kit;

beforeAll(async () => {
  const React = await import("react");
  const { createRoot } = await import("react-dom/client");
  const { NetworkSheet } = await import("../src/console/networks/sheet");
  const { Networks } = await import("../src/console/networks/networks");
  const { NewNetwork, ready } = await import("../src/console/networks/new");
  const { NodeSheet } = await import("../src/console/cluster/node-sheet");
  const { evpnOf } = await import("../src/api/types/model");
  const { fakeApi } = await import("../src/api/fake");
  const { api } = await import("../src/console/console");
  kit = { React, act: React.act, createRoot, NetworkSheet, Networks, NewNetwork, ready, NodeSheet, evpnOf, fakeApi, api };
});

const made = "2026-12-12T09:00:00Z";

function connected(seen: { learned: number; announced: number; up: number; of: number; said?: string }): Network {
  return {
    id: "net_fabric",
    name: "tenant-fabric",
    made,
    range: "10.50.8.0/24",
    extern: {
      kind: "evpn",
      evpn: {
        vni: 10042,
        import: ["65000:10042"],
        export: ["65000:10042", "65000:1"],
        routes: { learned: seen.learned, announced: seen.announced },
        sessions: { up: seen.up, of: seen.of },
        ...(seen.said !== undefined ? { said: seen.said } : {}),
      },
    },
  };
}

const own: Network = { id: "net_own", name: "prod", made };

const kept: Partial<Record<keyof Api, unknown>> = {};

function answering(area: keyof Api, calls: Record<string, (request: never) => Promise<unknown>>): void {
  kept[area] ??= { ...(kit.api[area] as object) };
  Object.assign(kit.api[area] as object, calls);
}

afterEach(() => {
  for (const [area, calls] of Object.entries(kept)) Object.assign(kit.api[area as keyof Api] as object, calls);
  document.body.innerHTML = "";
});

async function shown(element: import("react").ReactElement): Promise<{ page: HTMLElement; done: () => Promise<void> }> {
  const { act, createRoot } = kit;
  const page = document.createElement("div");
  document.body.appendChild(page);
  const root = createRoot(page);
  await act(async () => root.render(element));
  await act(async () => new Promise((later) => setTimeout(later, 20)));
  return { page, done: async () => act(async () => root.unmount()) };
}

function words(): string {
  return (document.body.textContent ?? "").replace(/\s+/g, " ");
}

describe("a network's sheet", () => {
  test("shows what a connected network has learned, under the spec's words", async () => {
    answering("network", { get: async () => connected({ learned: 12, announced: 3, up: 3, of: 4, said: new Date(Date.now() - 7000).toISOString() }) });
    answering("machine", { list: async () => ({ machines: [] }) });
    const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_fabric" }));
    const said = words();
    for (const word of [
      "10.50.8.0/24",
      "Connected to a fabric",
      "This network is part of a routed network of an EVPN fabric.",
      "Kind",
      "EVPN",
      "Number in the fabric (VNI)",
      "10042",
      "Imports route targets",
      "65000:10042",
      "Exports route targets",
      "65000:10042, 65000:1",
      "Routes learned",
      "Routes announced",
      "3 of 4 up",
      "Last said",
      "Addresses are unique among the networks connected to the same routed network.",
    ]) {
      expect(said).toContain(word);
    }
    expect(said).not.toContain("No host has a session with the fabric up");
    expect(said).not.toContain("Nothing learned from the fabric yet");
    await done();
  });

  test("says when no session is up, and when sessions are up and nothing is learned", async () => {
    answering("machine", { list: async () => ({ machines: [] }) });
    answering("network", { get: async () => connected({ learned: 0, announced: 0, up: 0, of: 4 }) });
    let sheet = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_fabric" }));
    expect(words()).toContain("No host has a session with the fabric up");
    expect(words()).toContain("Nothing is learned or announced until a session is up. The nodes page shows each worker's links.");
    expect(words()).toContain("Not yet");
    await sheet.done();

    answering("network", { get: async () => connected({ learned: 0, announced: 2, up: 4, of: 4 }) });
    sheet = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_fabric" }));
    expect(words()).toContain("Nothing learned from the fabric yet");
    expect(words()).not.toContain("No host has a session with the fabric up");
    await sheet.done();
  });

  test("a network of the cluster's own shows nothing outside the cluster", async () => {
    answering("network", { get: async () => own });
    answering("machine", { list: async () => ({ machines: [] }) });
    const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_own" }));
    expect(words()).not.toContain("Connected outside the cluster");
    expect(words()).not.toContain("Connected to a fabric");
    expect(words()).toContain("Addresses are unique across the whole cluster.");
    await done();
  });

  test("a network of a kind this page does not know is connected, and nothing breaks", async () => {
    const later = { ...own, extern: { kind: "other", other: { id: 7 } } } as unknown as Network;
    expect(kit.evpnOf(later)).toBeUndefined();
    answering("network", { get: async () => later });
    answering("machine", { list: async () => ({ machines: [] }) });
    const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_own" }));
    expect(words()).toContain("prod");
    expect(words()).not.toContain("Connected to a fabric");
    expect(words()).toContain("Connected outside the cluster");
    expect(words()).toContain("This network is connected to something outside the cluster, of a kind this console does not know. A console of the cluster's own release shows what it has learned.");
    expect(words()).toContain("Kind");
    expect(words()).toContain("other");
    expect(words()).not.toContain("No host has a session with the fabric up");
    expect(words()).toContain("Addresses are unique among the networks connected to the same routed network.");
    expect(words()).not.toContain("Addresses are unique across the whole cluster.");
    await done();
  });

  test("a kind the console's program cannot name, or an older program's empty answer, is connected with Kind a dash", async () => {
    for (const extern of [{ kind: "unknown" }, {}]) {
      const later = { ...own, extern } as unknown as Network;
      expect(kit.evpnOf(later)).toBeUndefined();
      answering("network", { get: async () => later });
      answering("machine", { list: async () => ({ machines: [] }) });
      const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_own" }));
      expect(words()).toContain("Connected outside the cluster");
      const kind = [...document.querySelectorAll("dt")].find((each) => each.textContent === "Kind");
      expect(kind?.nextElementSibling?.textContent).toBe("—");
      expect(words()).not.toContain("unknown");
      expect(words()).toContain("Addresses are unique among the networks connected to the same routed network.");
      await done();
    }
  });

  test("a connected network is asked again every ten seconds, only while the page is seen", async () => {
    let asked = 0;
    answering("network", {
      get: async () => {
        asked++;
        return connected({ learned: 1, announced: 1, up: 1, of: 1 });
      },
    });
    answering("machine", { list: async () => ({ machines: [] }) });
    const timers: { every: number; then: () => void }[] = [];
    const before = window.setInterval;
    window.setInterval = ((then: () => void, every: number) => {
      timers.push({ every, then });
      return 0;
    }) as typeof window.setInterval;
    const seen = Object.getOwnPropertyDescriptor(Document.prototype, "visibilityState");
    let state: DocumentVisibilityState = "visible";
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => state });
    try {
      const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_fabric" }));
      const timer = timers.find((one) => one.every === 10000);
      expect(timer).toBeDefined();
      const first = asked;
      await kit.act(async () => timer!.then());
      await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
      expect(asked).toBe(first + 1);
      state = "hidden";
      await kit.act(async () => timer!.then());
      await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
      expect(asked).toBe(first + 1);
      state = "visible";
      await kit.act(async () => timer!.then());
      await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
      expect(asked).toBe(first + 2);
      await done();
    } finally {
      window.setInterval = before;
      delete (document as unknown as Record<string, unknown>).visibilityState;
      if (seen) Object.defineProperty(Document.prototype, "visibilityState", seen);
    }
  });

  test("a network of the cluster's own is not asked again on a timer", async () => {
    answering("network", { get: async () => own });
    answering("machine", { list: async () => ({ machines: [] }) });
    const timers: number[] = [];
    const before = window.setInterval;
    window.setInterval = ((_: () => void, every: number) => {
      timers.push(every);
      return 0;
    }) as typeof window.setInterval;
    try {
      const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_own" }));
      expect(timers).not.toContain(10000);
      await done();
    } finally {
      window.setInterval = before;
    }
  });

  test("an EVPN network that says no routes or sessions shows what nothing said yet shows", async () => {
    const bare = { ...own, range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { vni: 10042, import: ["65000:1"], export: ["65000:1"] } } } as unknown as Network;
    answering("network", { get: async () => bare });
    answering("machine", { list: async () => ({ machines: [] }) });
    const { done } = await shown(kit.React.createElement(kit.NetworkSheet, { id: "net_own" }));
    expect(words()).toContain("Connected to a fabric");
    expect(words()).toContain("0 of 0 up");
    expect(words()).toContain("No host has a session with the fabric up");
    expect(words()).toContain("Not yet");
    await done();
    answering("network", { list: async () => ({ networks: [bare] }) });
    const list = await shown(kit.React.createElement(kit.Networks, { place: { at: "networks" } }));
    expect(words()).toContain("EVPN 10042");
    await list.done();
  });
});

describe("the networks' list", () => {
  test("names what each network is connected to and how many routes it learned", async () => {
    answering("network", { list: async () => ({ networks: [connected({ learned: 12, announced: 3, up: 3, of: 4 }), own] }) });
    answering("machine", { list: async () => ({ machines: [] }) });
    const { done } = await shown(kit.React.createElement(kit.Networks, { place: { at: "networks" } }));
    const said = words();
    expect(said).toContain("Connected to");
    expect(said).toContain("Routes learned");
    expect(said).toContain("EVPN 10042");
    await done();
  });

  test("a network of a kind this page does not know reads Connected, with no routes", async () => {
    const later = { ...own, id: "net_later", name: "later", extern: { kind: "other", other: { id: 7 } } } as unknown as Network;
    answering("network", { list: async () => ({ networks: [later, own] }) });
    answering("machine", { list: async () => ({ machines: [] }) });
    const { page, done } = await shown(kit.React.createElement(kit.Networks, { place: { at: "networks" } }));
    const row = [...page.querySelectorAll("tr")].find((each) => each.textContent?.includes("later"));
    expect(row?.textContent).toContain("Connected");
    expect(row?.textContent).not.toContain("EVPN");
    await done();
  });
});

describe("a new network", () => {
  test("is ready to send as the spec says, field by field", () => {
    expect(kit.ready("nothing", "", undefined, [], [])).toBe(true);
    expect(kit.ready("evpn", "", 10042, ["65000:1"], ["65000:1"])).toBe("Type the range");
    expect(kit.ready("evpn", "10.50.8.0/24", undefined, ["65000:1"], ["65000:1"])).toBe("Type the number in the fabric");
    expect(kit.ready("evpn", "10.50.8.0/24", 10042, [], ["65000:1"])).toBe("Add a route target to import");
    expect(kit.ready("evpn", "10.50.8.0/24", 10042, ["65000:1"], [])).toBe("Add a route target to export");
    expect(kit.ready("evpn", "10.50.8.0/24", 10042, ["65000:1"], ["65000:1"])).toBe(true);
  });

  test("offers to connect it, and asks for the routed network only then", async () => {
    const { done } = await shown(kit.React.createElement(kit.NewNetwork, { made: () => {}, close: () => {} }));
    expect(words()).toContain("Nothing outside the cluster");
    expect(words()).toContain("An EVPN fabric");
    expect(words()).toContain("It becomes part of a routed network of your fabric. This cannot be changed afterwards.");
    expect(words()).not.toContain("The routed network");
    await done();
  });

  test("a failure of the cluster is shown in its own words", async () => {
    const asked: unknown[] = [];
    answering("network", {
      create: async (request: never) => {
        asked.push(request);
        return { failure: "invalid", reason: "a connected network needs a range of its own" };
      },
    });
    const { done } = await shown(kit.React.createElement(kit.NewNetwork, { made: () => {}, close: () => {} }));
    const send = [...document.querySelectorAll("button")].find((each) => each.textContent?.trim() === "Create network")!;
    await kit.act(async () => send.click());
    await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
    expect(asked).toEqual([{}]);
    expect(words()).toContain("a connected network needs a range of its own");
    await done();
  });
});

describe("a node's sheet", () => {
  const worker: Member = {
    kind: "worker",
    name: "wrk-0",
    at: "10.0.1.10",
    membership: "serving",
    placement: "included",
    health: "alive",
    endpoint: { as: 4200001021, endpoint: "10.255.0.10", links: [{ link: "ens6f0np0", up: true }, { link: "ens6f1np1", up: false }] },
  };

  test("shows a worker's endpoint with each link's session", async () => {
    answering("cluster", { node: async () => worker });
    const { done } = await shown(kit.React.createElement(kit.NodeSheet, { name: "wrk-0" }));
    const said = words();
    for (const word of ["Endpoint in the fabric", "From this worker's own configuration; it cannot be changed here.", "Endpoint address", "10.255.0.10", "AS number", "4200001021", "ens6f0np0", "Session up", "ens6f1np1", "Session down"]) {
      expect(said).toContain(word);
    }
    await done();
  });

  test("a worker without an endpoint shows no such section", async () => {
    const { endpoint: _, ...without } = worker as Member & { endpoint?: unknown };
    answering("cluster", { node: async () => without as Member });
    const { done } = await shown(kit.React.createElement(kit.NodeSheet, { name: "wrk-0" }));
    expect(words()).not.toContain("Endpoint in the fabric");
    await done();
  });
});

describe("the fake control plane's connected networks", () => {
  const evpn = { vni: 10042, import: ["65000:10042"], export: ["65000:10042"] };
  const many = Array.from({ length: 17 }, (_, at) => `65000:${at + 1}`);

  async function refusals(): Promise<Record<string, unknown>> {
    const fake = kit.fakeApi(() => "rows", { reserved: { vnis: [4000], targets: ["65000:9"] } }).network;
    const below = kit.fakeApi(() => "rows", { rules: 6 }).network;
    return {
      "no range": await fake.create({ extern: { kind: "evpn", evpn } }),
      "not a vni": await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, vni: 0 } } }),
      "not a target": await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, import: ["65000"] } } }),
      "no targets": await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, export: [] } } }),
      "own addresses": await fake.create({ range: "10.64.1.0/24", extern: { kind: "evpn", evpn } }),
      "over the limit": await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, import: many } } }),
      reserved: await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, vni: 4000, export: ["65000:9"] } } }),
      "range taken": await fake.create({ range: "10.50.8.128/25", extern: { kind: "evpn", evpn } }),
      "rules not agreed": await below.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn } }),
    };
  }

  test("refuse each as control does, with the failure's fields", async () => {
    const got = await refusals();
    expect(got["over the limit"]).toMatchObject({ failure: "invalid", what: "targets" });
    expect(got.reserved).toMatchObject({ failure: "forbidden", vni: 4000, targets: ["65000:9"] });
    expect(got["range taken"]).toMatchObject({ failure: "conflict", range: "10.50.8.128/25" });
    expect(got["rules not agreed"]).toMatchObject({ failure: "unavailable", needs: 7, agreed: 6 });
    const fake = kit.fakeApi(() => "rows").network;
    expect(await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, vni: 20042 } } })).toHaveProperty("id");
  }, 30000);

  test("the new network's form shows each of them in the API's own words", async () => {
    for (const [what, answer] of Object.entries(await refusals())) {
      answering("network", { create: async () => answer });
      const { done } = await shown(kit.React.createElement(kit.NewNetwork, { made: () => {}, close: () => {} }));
      const send = [...document.querySelectorAll("button")].find((each) => each.textContent?.trim() === "Create network")!;
      await kit.act(async () => send.click());
      await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
      expect(words(), what).toContain((answer as { reason: string }).reason);
      await done();
    }
  }, 30000);

  test("refuse what control refuses, and say nothing seen yet of a new one", async () => {
    const fake = kit.fakeApi(() => "rows").network;
    const evpn = { vni: 10042, import: ["65000:10042"], export: ["65000:10042"] };
    expect(await fake.create({ extern: { kind: "evpn", evpn } })).toMatchObject({ reason: "a connected network needs a range of its own" });
    expect(await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, vni: 0 } } })).toMatchObject({ vni: 0 });
    expect(await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, import: ["65000"] } } })).toMatchObject({ target: "65000" });
    expect(await fake.create({ range: "10.50.8.0/24", extern: { kind: "evpn", evpn: { ...evpn, export: [] } } })).toMatchObject({ missing: "export" });
    expect(await fake.create({ range: "10.64.1.0/24", extern: { kind: "evpn", evpn } })).toMatchObject({ addresses: "10.64.0.0/10" });
    const made = (await fake.create({ name: "new", range: "10.50.9.0/24", extern: { kind: "evpn", evpn } })) as Network;
    expect(made.extern?.evpn.routes).toEqual({ learned: 0, announced: 0 });
    expect(made.extern?.evpn.said).toBeUndefined();
    const changed = (await fake.update({ network: made.id, extern: { kind: "evpn", evpn: { export: ["65000:7"] } } })) as Network;
    expect(changed.extern?.evpn.import).toEqual(["65000:10042"]);
    expect(changed.extern?.evpn.export).toEqual(["65000:7"]);
  }, 20000);
});
