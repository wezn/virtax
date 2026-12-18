import { useEffect, useState } from "react";
import type { Placed } from "@/api/types/cluster";
import { connected as isConnected, evpnOf, kindOf, type EvpnSeen, type NetDevice, type Network, type NetworkId } from "@/api/types/model";
import { Callout } from "@/ui/callout";
import { CopyText } from "@/ui/copy";
import { Details } from "@/ui/details";
import { Labels } from "@/ui/labels";
import { Moment } from "@/ui/moment";
import { StatusMark } from "@/ui/status";
import { ActionMenu } from "@/ui/menu";
import { Problem } from "@/ui/problem";
import { Section } from "@/ui/section";
import { Sheet } from "@/ui/sheet";
import { DataTable, type Order } from "@/ui/table";
import { api } from "../console";
import { Behind, askAgainEvery, useKept } from "../current";
import { about } from "../about";
import { Describe } from "../describe";
import { PhaseMark } from "../marks";
import { close, go } from "../places";
import { called } from "../words";
import { networkActions } from "./actions";

type Joined = { machine: Placed; net: NetDevice };

let asked: NetworkId | undefined;

export function describeOn(id: NetworkId): void {
  asked = id;
}

function taken(id: NetworkId): boolean {
  const it = asked === id;
  asked = undefined;
  return it;
}

export function NetworkSheet({ id }: { id: NetworkId }) {
  const network = useKept(() => api.network.get({ network: id }), [...about.oneNetwork, { changed: "node" }], [id]);
  const [describing, setDescribing] = useState<boolean>(() => taken(id));
  const machines = useKept(
    () => api.machine.list({ network: id }),
    about.machine,
    [id],
  );
  const joined: Joined[] =
    machines.state === "ready"
      ? machines.value.machines.flatMap((machine) =>
          machine.shape.devices.flatMap((device) => (device.kind === "net" && device.network === id ? [{ machine, net: device }] : [])),
        )
      : [];
  const [order, setOrder] = useState<Order>({ by: "Machine", going: "up" });
  const connected = network.state === "ready" && isConnected(network.value);
  const { refresh } = network;
  useEffect(() => {
    if (!connected) return;
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") refresh();
    }, askAgainEvery * 1000);
    return () => window.clearInterval(timer);
  }, [connected, refresh]);

  if (network.state === "failed") {
    return (
      <Sheet title="Network" id={<CopyText value={id} />} close={close}>
        <Callout tone="problem" title="This network could not be loaded">
          <Problem of={network.failure} />
        </Callout>
      </Sheet>
    );
  }
  const shown: Network | undefined = network.state === "ready" ? network.value : undefined;
  const evpn: EvpnSeen | undefined = shown && evpnOf(shown);

  return (
    <Sheet
      title={shown ? called(shown, id) : "Network"}
      id={<CopyText value={id} />}
      labels={shown && <Labels labels={shown.labels} tags={shown.tags} fit="all" />}
      actions={shown && <ActionMenu actions={networkActions(shown, () => setDescribing(true))} />}
      close={close}
    >
      <div className="flex flex-col gap-xl">
        <Behind since={network.behind} />
        <div className="flex flex-col gap-xl">
          <Section title="Network">
            <Details<Network>
              of={shown}
              fields={{
                Id: (one) => <CopyText value={one.id} />,
                Range: (one) => one.range && <CopyText value={one.range} />,
                Machines: () => (machines.state === "ready" ? machines.value.machines.length : undefined),
              }}
            />
          </Section>
          {evpn && (
            <Section
              title="Connected to a fabric"
              says="This network is part of a routed network of an EVPN fabric. Its machines reach what that routed network reaches, and are reached from there, under their own addresses. The number and the targets were given when the network was made; nothing checks them against the fabric."
            >
              <div className="flex flex-col gap-l">
                {evpn.sessions.up === 0 ? (
                  <Callout tone="problem" title="No host has a session with the fabric up">
                    Nothing is learned or announced until a session is up. The nodes page shows each worker's links.
                  </Callout>
                ) : (
                  evpn.routes.learned === 0 && (
                    <Callout tone="warning" title="Nothing learned from the fabric yet">
                      Sessions are up and no route carries one of this network's import targets. If the routed network has anything in it, check the number and the targets.
                    </Callout>
                  )
                )}
                <Details<EvpnSeen>
                  of={evpn}
                  fields={{
                    Kind: () => "EVPN",
                    "Number in the fabric (VNI)": (one) => <CopyText value={String(one.vni)} />,
                    "Imports route targets": (one) => one.import.join(", "),
                    "Exports route targets": (one) => one.export.join(", "),
                    "Routes learned": (one) => one.routes.learned,
                    "Routes announced": (one) => one.routes.announced,
                    Sessions: (one) => (
                      <StatusMark
                        tone={one.sessions.up === 0 ? "bad" : one.sessions.up < one.sessions.of ? "warning" : "good"}
                        label={`${one.sessions.up} of ${one.sessions.of} up`}
                      />
                    ),
                    "Last said": (one) => (one.said !== undefined ? <Moment at={new Date(one.said)} form="ago" /> : "Not yet"),
                  }}
                />
              </div>
            </Section>
          )}
          {shown && !evpn && isConnected(shown) && (
            <Section
              title="Connected outside the cluster"
              says="This network is connected to something outside the cluster, of a kind this console does not know. A console of the cluster's own release shows what it has learned."
            >
              <Details<Network> of={shown} fields={{ Kind: (one) => kindOf(one) }} />
            </Section>
          )}
          <Section
            title="Machines on it"
            says={
              shown && isConnected(shown)
                ? "Each machine's net on this network, with its address. Addresses are unique among the networks connected to the same routed network."
                : "Each machine's net on this network, with its address. Addresses are unique across the whole cluster."
            }
          >
            <DataTable<Joined>
              rows={machines.state === "ready" ? { ...machines, value: joined } : machines}
              noun={["net", "nets"]}
              id={(row) => `${row.machine.id}/${row.net.name}`}
              columns={[
                { heading: "Machine", shows: (row) => called(row.machine, row.machine.id), sorts: (row) => called(row.machine, row.machine.id), waits: "word" },
                { heading: "Phase", shows: (row) => <PhaseMark machine={row.machine} />, waits: "mark" },
                { heading: "Net", shows: (row) => row.net.name, sorts: (row) => row.net.name, waits: "word", mono: true },
                { heading: "Address", shows: (row) => row.net.address && <CopyText value={row.net.address} />, sorts: (row) => row.net.address ?? "", waits: "id", mono: true },
              ]}
              order={order}
              sort={setOrder}
              open={(row) => go({ at: "machines", open: row.machine.id, tab: "devices" })}
              empty={{
                title: "No machine is on this network",
                says: "A machine joins with a net, added when it is made or plugged in later.",
              }}
              again={machines.again}
            />
          </Section>
        </div>
      </div>
      {shown && describing && (
        <Describe thing={shown} title={`Name, labels and tags of ${called(shown, id)}`} update={(as) => api.network.update({ network: id, ...as })} close={() => setDescribing(false)} />
      )}
    </Sheet>
  );
}
