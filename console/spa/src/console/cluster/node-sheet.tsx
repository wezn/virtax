import type { EndpointSeen, Member, NodeName } from "@/api/types/cluster";
import type { Event } from "@/api/types/control";
import type { OutsideAddress, RangeName } from "@/api/types/ingress";
import { Button } from "@/ui/button";
import { ByteCount } from "@/ui/byte-count";
import { CopyText } from "@/ui/copy";
import { Details } from "@/ui/details";
import { Feed } from "@/ui/feed";
import type { Loading } from "@/ui/loading";
import { ActionMenu } from "@/ui/menu";
import { Problem } from "@/ui/problem";
import { Section } from "@/ui/section";
import { Sheet } from "@/ui/sheet";
import { StatusMark } from "@/ui/status";
import { DataTable, type Order } from "@/ui/table";
import { Tabs } from "@/ui/tabs";
import { useState } from "react";
import { api } from "../console";
import { Behind, useKept } from "../current";
import { about } from "../about";
import { HealthMark, MembershipMark, PlacementMark } from "../marks";
import { close, go } from "../places";
import { EventWords, stress } from "./event";
import { useEvents } from "./events";
import { nodeActions } from "./node-actions";

type Held = { address: OutsideAddress; range: RangeName };

function HeldAddresses({ name }: { name: NodeName }) {
  const ranges = useKept(() => api.range.list({}), [], [name]);
  const [heldOrder, setHeldOrder] = useState<Order>({ by: "Address", going: "up" });
  const held: Loading<Held[]> =
    ranges.state === "ready"
      ? { ...ranges, value: ranges.value.ranges.flatMap((range) => range.held.filter((one) => one.by === name).map((one) => ({ address: one.address, range: range.name }))) }
      : ranges;
  return (
    <Section title="Outside addresses it holds" says="Named in its own configuration; traffic from outside for these addresses arrives at this node.">
      <Behind since={ranges.behind} />
      <DataTable<Held>
        rows={held}
        noun={["address", "addresses"]}
        id={(one) => one.address}
        columns={[
          { heading: "Address", shows: (one) => <CopyText value={one.address} />, sorts: (one) => one.address, waits: "id", mono: true },
          { heading: "Range", shows: (one) => one.range, sorts: (one) => one.range, waits: "word" },
        ]}
        order={heldOrder}
        sort={setHeldOrder}
        open={(one) => go({ at: "ranges", open: one.range })}
        empty={{ title: "It holds no addresses", says: "Its configuration names none of the ranges' addresses, so no traffic from outside reaches the cluster through it." }}
        again={ranges.again}
      />
    </Section>
  );
}

function NodeEvents({ name }: { name: NodeName }) {
  const [following, setFollowing] = useState(true);
  const events = useEvents({ node: name });
  return (
    <div className="h-full min-h-[320px]">
      <Feed<Event>
        entries={events}
        at={(event) => new Date(event.time)}
        shows={(event) => <EventWords event={event} />}
        stress={stress}
        following={following}
        follow={setFollowing}
        noun="events"
        empty={{ title: "Nothing has happened to this node yet", says: "Changes appear here as they happen: joining, leaving, draining, being excluded or included, or being found dead or alive again." }}
        again={events.again}
      />
    </div>
  );
}

export function NodeSheet({ name }: { name: NodeName }) {
  const nodes = useKept(() => api.cluster.node({ node: name }), about.node, [name]);
  const member: Member | undefined = nodes.state === "ready" && nodes.value.kind !== "control" ? nodes.value : undefined;
  const [tab, setTab] = useState<"overview" | "events">("overview");

  if (nodes.state === "failed") {
    return (
      <Sheet title={name} close={close}>
        <Problem of={nodes.failure} />
      </Sheet>
    );
  }
  if (nodes.state === "ready" && nodes.value.kind === "control") {
    return (
      <Sheet title={name} id={<CopyText value={nodes.value.at} />} mark={<StatusMark tone="good" label="control node" />} close={close}>
        <p className="text-body text-text">
          A control node votes on every change and can lead. Control nodes are named in the cluster's configuration.
        </p>
      </Sheet>
    );
  }

  return (
    <Sheet
      title={name}
      id={member && <CopyText value={member.at} />}
      mark={member && <HealthMark health={member.health} />}
      actions={member && <ActionMenu actions={nodeActions(member)} />}
      tabs={
        <Tabs<"overview" | "events">
          tabs={[
            { key: "overview", label: "Overview" },
            { key: "events", label: "Events" },
          ]}
          current={tab}
          choose={setTab}
        />
      }
      close={close}
    >
      {tab === "overview" ? (
        <div className="flex flex-col gap-xxl">
          <div className="flex flex-col">
            <Behind since={nodes.behind} />
            <Details<Member>
              of={member}
              fields={{
                Kind: (one) => (one.kind === "worker" ? "Worker: it runs machines" : "Ingress node: the outside reaches the cluster through it"),
                Address: (one) => <CopyText value={one.at} />,
                Health: (one) => <HealthMark health={one.health} />,
                Membership: (one) => <MembershipMark member={one} />,
                Placement: (one) => (one.kind === "worker" ? <PlacementMark placement={one.placement} /> : "Not placed on: it runs no machines"),
                Processors: (one) => (one.kind === "worker" ? one.cpus : undefined),
                Memory: (one) => one.kind === "worker" && one.memoryTotal !== undefined && <ByteCount of={one.memoryTotal} />,
                "Memory in use": (one) => one.kind === "worker" && one.memoryInUse !== undefined && <ByteCount of={one.memoryInUse} />,
                "Can be reclaimed": (one) => one.kind === "worker" && one.memoryReclaimable !== undefined && <ByteCount of={one.memoryReclaimable} />,
                "Given to machines": (one) => one.kind === "worker" && one.memoryGiven !== undefined && <ByteCount of={one.memoryGiven} />,
                Pool: (one) => one.kind === "worker" && one.pool !== undefined && <ByteCount of={one.pool} />,
                "Pool free": (one) => one.kind === "worker" && one.poolFree !== undefined && <ByteCount of={one.poolFree} />,
                Disk: (one) => one.kind === "worker" && one.disk !== undefined && <ByteCount of={one.disk} />,
                "Disk used": (one) => one.kind === "worker" && one.diskUsed !== undefined && <ByteCount of={one.diskUsed} />,
                "Not in the pool yet": (one) => one.kind === "worker" && one.diskUnpushed !== undefined && <ByteCount of={one.diskUnpushed} />,
                "Cached from the pool": (one) => one.kind === "worker" && one.diskCached !== undefined && <ByteCount of={one.diskCached} />,
                "Put away": (one) => one.kind === "worker" && one.memoryPutAway !== undefined && <ByteCount of={one.memoryPutAway} />,
                "Room to put away": (one) => one.kind === "worker" && one.putAwayRoom !== undefined && <ByteCount of={one.putAwayRoom} />,
                "May be given": (one) =>
                  one.kind === "worker" && one.overcommit !== undefined && (one.overcommit === "disabled" ? "Without limit" : `${one.overcommit} times its memory`),
              }}
            />
          </div>
          {member?.kind === "worker" && member.endpoint && (
            <Section title="Endpoint in the fabric" says="From this worker's own configuration; it cannot be changed here. Each link has a session of its own with the switch at its other end.">
              <div className="flex flex-col gap-l">
                <Details<EndpointSeen>
                  of={member.endpoint}
                  fields={{
                    "Endpoint address": (one) => <CopyText value={one.endpoint} />,
                    "AS number": (one) => one.as,
                  }}
                />
                {member.endpoint.links.length === 0 ? (
                  <p className="text-muted">It names no links.</p>
                ) : (
                  <ul className="flex flex-col gap-xs">
                    {member.endpoint.links.map((one) => (
                      <li key={one.link} className="flex items-center gap-m">
                        <span className="font-mono">{one.link}</span>
                        <StatusMark tone={one.up ? "good" : "bad"} label={one.up ? "Session up" : "Session down"} />
                      </li>
                    ))}
                  </ul>
                )}
              </div>
            </Section>
          )}
          {member?.kind === "worker" && (
            <Section title="Machines">
              <div>
                <Button does={() => go({ at: "machines", on: name })}>Show the machines on this worker</Button>
              </div>
            </Section>
          )}
          {member?.kind === "ingress" && <HeldAddresses name={name} />}
        </div>
      ) : (
        <NodeEvents name={name} />
      )}
    </Sheet>
  );
}
