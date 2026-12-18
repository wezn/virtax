import type { Bytes, Cancel, NodeName } from "./common.js";
import type { Machine } from "./machine.js";

export type NodeKind = "control" | "ingress" | "worker";
export type Membership = "serving" | "draining" | "drained";

export type Health = "alive" | "dead";

export interface Usage {
  readonly load: number;
  readonly cpu: number;
  readonly memory: Bytes;
  readonly memoryTotal?: Bytes;
  readonly machines?: number;
  readonly at?: Date;
}

/** The rules a build can apply changes by: every one from the oldest it still knows to the newest it knows. */
export interface Applies {
  readonly from: number;
  readonly to: number;
}

export interface Node {
  readonly kind: NodeKind;
  readonly name: NodeName;
  readonly at: string;
  readonly membership?: Membership;
  readonly leading?: boolean;
  readonly usage?: Usage;
  readonly health?: Health;
  readonly placement?: "included" | "excluded";
  readonly addresses?: readonly string[];
  /** The build of virtax the node runs, once it has said. */
  readonly build?: string;
  /** The rules the node's build can apply, as it last said; absent when it has not said. */
  readonly applies?: Applies;
  /** What holds the node up while it is alive, in plain words, as it says itself; absent when nothing does. */
  readonly held?: string;
  /** A worker's processors, once it has said them. */
  readonly cpus?: number;
  /** A worker's memory, once it has said it. */
  readonly memoryTotal?: Bytes;
  /** How much of a worker's memory is in use, as it last said; the memory it holds only until something needs it is not counted. */
  readonly memoryInUse?: Bytes;
  /** How much of a worker's memory its kernel holds only until something needs it, the page cache above all, as it last said. */
  readonly memoryReclaimable?: Bytes;
  /** The memory of the machines placed on a worker, added up, which can be more than it has. */
  readonly memoryGiven?: Bytes;
  /** How much of the pool a worker was given to keep disks and memory in. */
  readonly pool?: Bytes;
  /** How much of a worker's part of the pool no layer holds. */
  readonly poolFree?: Bytes;
  /** How large a worker's own disk for local data is. */
  readonly disk?: Bytes;
  /** How much of that disk is in use, by anything at all, as the worker last said. */
  readonly diskUsed?: Bytes;
  /** How much of what is on that disk is not in the pool yet, and would be lost with the disk. */
  readonly diskUnpushed?: Bytes;
  /** How much of what is on that disk is in the pool as well and kept only to be read fast; the worker drops it whenever it needs the room. */
  readonly diskCached?: Bytes;
  /** How much of its machines' memory a worker has put away on its own disk, as it last said. */
  readonly memoryPutAway?: Bytes;
  /** How much room a worker has left to put memory away, as it last said. */
  readonly putAwayRoom?: Bytes;
  /** The most a worker's machines may be given, as a multiple of its memory, once the worker has said it; 2 until then. */
  readonly overcommit?: number | "disabled";
  /** A worker's host's endpoint in a fabric, as the worker last said; not there on a worker whose host has none. */
  readonly endpoint?: EndpointSeen;
}

/** A host's endpoint in a fabric as the cluster knows it, from what the worker on that host says each time it reports. */
export interface EndpointSeen {
  /** The host's number in the fabric, such as 4200001021. */
  readonly as: number;
  /** The host's own address in the fabric. */
  readonly endpoint: string;
  /** The host's cards cabled to the fabric, each as the host names it, with whether the session on it is up. */
  readonly links: readonly { readonly link: string; readonly up: boolean }[];
}

export interface Version {
  /** The build the control node that answered runs. */
  readonly build: string;
  /** The nodes that run another build, if any. */
  readonly differing: readonly NodeName[];
  /** The rules the cluster applies changes by now. */
  readonly rules: number;
  /** There while some node's build applies newer rules than the agreed ones: with the nodes that hold the raise back, or, when none does, with when it is due. */
  readonly raise?: {
    /** The newest rules that the build of some node applies. */
    readonly to: number;
    /** The nodes that cannot apply those rules, or have not said that they can, with what each build applies when it has said. */
    readonly waitsFor: readonly { readonly node: NodeName; readonly applies?: Applies }[];
    /** When the leader raises the rules: there once no node holds the raise back. */
    readonly due?: Date;
  };
}

export interface Nodes {
  list(options?: { kind?: NodeKind; membership?: Membership }): Promise<Node[]>;
  get(node: NodeName): Promise<Node>;
  machines(node: NodeName): Promise<Machine[]>;

  join(node: { kind: Exclude<NodeKind, "control">; name: NodeName; at: string }): Promise<Node>;
  drain(node: NodeName, options?: { wait?: boolean } & Cancel): Promise<Node>;
  undrain(node: NodeName): Promise<Node>;
  exclude(node: NodeName): Promise<Node>;
  include(node: NodeName): Promise<Node>;
  leave(node: NodeName): Promise<void>;
}

/** One volume of the storage pool, as the cluster's state has it. */
export interface PoolVolume {
  readonly volume: string;
  readonly size: Bytes;
  /** How much of it layers hold: the disks' and the memory kept in it. */
  readonly used: Bytes;
  /** How much of it is handed to workers to write in, used or not. */
  readonly handed: Bytes;
  /** The same, for each worker that has been handed some of it. */
  readonly by: readonly { readonly node: NodeName; readonly handed: Bytes; readonly used: Bytes }[];
}

export interface Pool {
  readonly volumes: readonly PoolVolume[];
  /** How much of the pool is kept for what is new: disks, points and memory. */
  readonly reserve: Bytes;
}

/** What the cluster as a whole has and uses, added up from its nodes and its pool. */
export interface Totals {
  /** The workers that are members. */
  readonly workers: number;
  /** The machines there are, in any phase. */
  readonly machines: number;
  /** The processors of all workers, as far as they have said. */
  readonly cpus: number;
  /** The memory of all workers. */
  readonly memory: Bytes;
  /** The memory in use on all workers, as they last said. */
  readonly memoryUsed: Bytes;
  /** The size of every volume of the pool. */
  readonly pool: Bytes;
  /** How much of the pool layers hold. */
  readonly poolUsed: Bytes;
}

export interface Cluster {
  leadership(options?: Cancel): AsyncIterable<Node>;
  leader(): Promise<Node>;
  /** The build the cluster runs, and the nodes that run another one. */
  version(): Promise<Version>;
  /** Every volume of the storage pool, how much of it is used and handed to which worker, and how much is kept for what is new. A worker's own disk is told with the worker (`node.get`). */
  pool(): Promise<Pool>;
  /** What the cluster as a whole has and uses. */
  totals(): Promise<Totals>;
}
