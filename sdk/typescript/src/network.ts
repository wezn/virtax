import type { Described, MachineId, Matching, NetworkId, Ref } from "./common.js";

export interface Network extends Described {
  readonly id: NetworkId;
  /** The addresses its nets are given, as an IPv4 block, when it was made with a range of its own; otherwise each net is given one of the cluster's addresses. A connected network always has one. */
  readonly range?: string;
  /** What it is connected to outside the cluster, with what the cluster's hosts last said of it; not there on a network of the cluster's own, which is every network made without it. */
  readonly extern?: ExternSeen;
}

/** The number a fabric knows one of its routed networks by, such as 10042: a whole number from 1 to 16777215. */
export type Vni = number;

/** A tag the routes of a fabric carry, written as two whole numbers with a colon between, such as `65000:10042`. */
export type RouteTarget = string;

/** A routed network of an EVPN fabric, as a caller names it to connect a network to it. Whoever runs the fabric gives all three; nothing checks them against the fabric, and what the network has learned (`EvpnSeen`) is where a wrong one shows. What only the cluster can know cannot be sent: an `EvpnSeen` is no `Evpn`. */
export interface Evpn {
  readonly vni: Vni;
  /** The routes of the fabric this network takes in: every route that carries one of these targets. One at least. */
  readonly import: readonly RouteTarget[];
  /** The targets this network's own routes carry. One at least. */
  readonly export: readonly RouteTarget[];
  readonly routes?: never;
  readonly sessions?: never;
  readonly said?: never;
}

/** A connected network's routed network as it is read back: what the caller said of it, and what the cluster's hosts last said of it, as the control node that answers last heard. */
export interface EvpnSeen {
  readonly vni: Vni;
  readonly import: readonly RouteTarget[];
  readonly export: readonly RouteTarget[];
  readonly routes: {
    /** How many routes of the fabric the cluster takes in for this network, on the host that holds the most. */
    readonly learned: number;
    /** How many routes the cluster's hosts announce for this network, added up. */
    readonly announced: number;
  };
  /** The sessions with the fabric over every host of the cluster that has an endpoint: how many are up, and how many the hosts' configurations name. */
  readonly sessions: { readonly up: number; readonly of: number };
  /** When a host last said any of this; not there until one has. */
  readonly said?: Date;
}

/** What a network is connected to outside the cluster, by its kind, as a caller says it when it makes the network: the kind's own object is under the kind's own name. */
export type Extern = { readonly kind: "evpn"; readonly evpn: Evpn };

/** What a network is connected to, as it is read back: narrow by `kind`, then read the kind's own object. `unknown` is a kind this SDK does not know, of a cluster newer than it: the network is connected, to something it cannot read, and nothing is beside the kind. No build sends it and a caller cannot give it. */
export type ExternSeen = { readonly kind: "evpn"; readonly evpn: EvpnSeen } | { readonly kind: "unknown" };

/** What of a connected network can be said anew after it is made: for evpn the targets it imports, those it exports, or both, each list whole in place of the one it had; what is not given stays. */
export type ExternChange = {
  readonly kind: "evpn";
  readonly evpn: {
    readonly import?: readonly RouteTarget[];
    readonly export?: readonly RouteTarget[];
    readonly vni?: never;
    readonly routes?: never;
    readonly sessions?: never;
    readonly said?: never;
  };
};

export interface Rule {
  readonly action: "allow" | "deny";
  readonly to: string;
  readonly protocol?: "tcp" | "udp" | "icmp";
  readonly ports?: readonly (number | { readonly from: number; readonly to: number })[];
}

export type Egress = boolean | readonly Rule[];

export interface Networks {
  /** A new network. With `range`, such as `10.70.4.0/24`, its nets are given addresses from that block: for a network of the cluster's own it lies within the addresses the cluster gives machines and shares none with another network's range. With `extern` it is connected to something outside the cluster, for as long as it is there: a connected network must be given a range, which shares none of the addresses the cluster gives its own machines. */
  create(options?: { range?: string; extern?: Extern } & Described): Promise<Network>;
  get(network: Ref<Network>): Promise<Network>;
  list(options?: Matching): Promise<Network[]>;
  /** Changes its name, labels or tags, and with `extern` the route targets a connected network imports or exports from now on; a network of the cluster's own is refused `not-connected`. */
  update(network: Ref<Network>, as: Described & { extern?: ExternChange }): Promise<Network>;
  members(network: Ref<Network>): Promise<{ machine: MachineId; net: string; ip: string; mac: string }[]>;
  remove(network: Ref<Network>): Promise<void>;
}
