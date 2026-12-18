import { useState } from "react";
import type { Placed } from "@/api/types/cluster";
import { connected, evpnOf, type Network } from "@/api/types/model";
import { Button } from "@/ui/button";
import { CopyText } from "@/ui/copy";
import { Labels } from "@/ui/labels";
import { Moment } from "@/ui/moment";
import { PageHeading } from "@/ui/page-heading";
import { DataTable } from "@/ui/table";
import { api } from "../console";
import { Behind, useKept } from "../current";
import { about } from "../about";
import { listed } from "../disks/listed";
import { go, type Place } from "../places";
import { called, seen } from "../words";
import { forEachNetwork, networkActions } from "./actions";
import { NewNetwork } from "./new";
import { NetworkSheet, describeOn } from "./sheet";

function connectedTo(network: Network): string | undefined {
  const evpn = evpnOf(network);
  if (evpn) return `EVPN ${evpn.vni}`;
  return connected(network) ? "Connected" : undefined;
}

export function Networks({ place }: { place: Extract<Place, { at: "networks" }> }) {
  const { narrowing, narrow, order, sort } = listed(place, { by: "Name", going: "up" });
  const [selected, select] = useState<Network[]>([]);

  const networks = useKept(
    () => api.network.list({ labels: narrowing.labels, tags: narrowing.tags }),
    about.network,
    [JSON.stringify(narrowing.labels), narrowing.tags.join("\n")],
  );
  const listing = useKept(() => api.machine.list({}), about.machine, []);
  const machines: Placed[] = listing.state === "ready" ? listing.value.machines : [];
  const on = (network: Network): number => machines.filter((machine) => machine.shape.devices.some((device) => device.kind === "net" && device.network === network.id)).length;

  return (
    <div className="flex flex-col">
      <PageHeading
        title="Networks"
        count={networks.state === "ready" ? networks.value.networks.length : undefined}
        says="Machines with nets on the same network can reach each other. Machines on other networks cannot reach them."
        actions={
          <Button emphasis="primary" does={() => go({ ...place, open: "new" })}>
            New network
          </Button>
        }
      />
      <Behind since={networks.behind} />
      <DataTable<Network>
        rows={networks.state === "ready" ? { ...networks, value: networks.value.networks } : networks}
        noun={["network", "networks"]}
        id={(network) => network.id}
        columns={[
          { heading: "Name", shows: (network) => called(network, network.id), sorts: (network) => called(network, network.id), waits: "word" },
          { heading: "Id", shows: (network) => <CopyText value={network.id} shorten />, waits: "id", mono: true },
          { heading: "Connected to", shows: (network) => connectedTo(network), sorts: (network) => evpnOf(network)?.vni ?? 0, waits: "word" },
          { heading: "Routes learned", shows: (network) => evpnOf(network)?.routes.learned, sorts: (network) => evpnOf(network)?.routes.learned ?? -1, waits: "number", align: "end" },
          { heading: "Machines", shows: (network) => on(network), sorts: (network) => on(network), waits: "number", align: "end" },
          { heading: "Made", shows: (network) => <Moment at={new Date(network.made)} form="ago" />, sorts: (network) => new Date(network.made), waits: "word" },
          { heading: "Labels", shows: (network) => <Labels labels={network.labels} tags={network.tags} />, waits: "chips" },
        ]}
        order={order}
        sort={sort}
        open={(network) => go({ ...place, open: network.id })}
        actions={(network) =>
          networkActions(network, () => {
            describeOn(network.id);
            go({ ...place, open: network.id });
          })
        }
        each={forEachNetwork}
        selected={selected}
        select={select}
        narrowing={narrowing}
        narrow={narrow}
        seen={seen(networks.state === "ready" ? networks.value.networks : [])}
        empty={{
          title: "No networks yet",
          says: "A network connects machines. Machines on it reach each other; machines on other networks cannot.",
          first: { label: "New network", does: () => go({ ...place, open: "new" }) },
        }}
        again={networks.again}
      />
      {place.open === "new" ? <NewNetwork /> : place.open && <NetworkSheet key={place.open} id={place.open} />}
    </div>
  );
}
