import type { Cancel, CertificateId, Described, HostId, MachineId, Matching, NodeName, PortId, Ref, Update, ZoneId } from "./common.js";
import type { Machine } from "./machine.js";
import type { Certificate, IssuerName } from "./tls.js";

export type RangeName = string;

export interface PublicRange {
  readonly name: RangeName;
  readonly use: "ports" | "hosts";
  readonly blocks: readonly string[];
  /** In a range for ports: the spans of ports given out on its addresses, and no others; every port when absent. */
  readonly only?: readonly { readonly from: number; readonly to: number }[];
  readonly held: readonly { readonly address: string; readonly by: NodeName }[];
}

export interface Ranges {
  get(range: RangeName): Promise<PublicRange>;
  list(): Promise<PublicRange[]>;
}

export interface Target {
  readonly machine: MachineId;
  readonly net: string;
  readonly port: number;
}

export interface PublicPort extends Described {
  readonly id: PortId;
  readonly range: RangeName;
  readonly address: string;
  readonly port: number;
  readonly protocol: "tcp" | "udp";
  readonly to?: Target;
  readonly from?: readonly string[];
  readonly made: Date;
}

export interface Ports {
  /** A port of a range given out. A port is never pointed at a net of a connected network, which the outside reaches through its fabric: that is refused `net-connected`. */
  allocate(
    options: {
      range: RangeName;
      protocol: "tcp" | "udp";
      address?: string;
      port?: number | { from: number; to: number };
      to?: { machine: Ref<Machine>; net: string; port: number };
      from?: readonly string[];
    } & Described,
  ): Promise<PublicPort>;
  get(port: Ref<PublicPort>): Promise<PublicPort>;
  list(options?: { range?: RangeName; machine?: Ref<Machine> } & Matching): Promise<PublicPort[]>;
  update: Update<PublicPort>;
  /** Sends what arrives to another port of a machine from now on, or drops it; a net of a connected network is refused `net-connected`. */
  point(port: Ref<PublicPort>, to: { machine: Ref<Machine>; net: string; port: number } | undefined): Promise<PublicPort>;
  allow(port: Ref<PublicPort>, from: readonly string[] | undefined): Promise<PublicPort>;
  release(port: Ref<PublicPort>): Promise<void>;
}

export type HostMode = "http" | "tls" | "pass";

export interface Host extends Described {
  readonly id: HostId;
  readonly hostname: string;
  readonly mode: HostMode;
  /** Where the host sends its connections: not there when it was made or pointed so, and once the machine it pointed at has been removed, until it is pointed at a machine. */
  readonly to?: { readonly machine: MachineId; readonly port: number };
  readonly certificate?: CertificateId;
  readonly from?: readonly string[];
  readonly proxyProtocol?: boolean;
  /** Whether a connection that arrives while its machine is hibernated wakes the machine. */
  readonly wakes: boolean;
  readonly dns: { readonly by: "cluster"; readonly zone: ZoneId } | { readonly by: "owner"; readonly addresses: readonly string[] };
  /** Whether the name resolves, from the outside, to the addresses for hosts: at once for a name in a zone handed to the cluster. */
  readonly resolves: boolean;
  /** Whether the name resolves and, unless the host passes TLS through, its certificate is issued. */
  readonly ready: boolean;
  readonly made: Date;
}

export interface Hosts {
  /** A new host for a name in DNS. A host is never pointed at a machine whose first net is on a connected network: that is refused `net-connected`. */
  create(
    options: {
      hostname: string;
      mode?: HostMode;
      /** Where its connections go; nowhere when not given: it answers as for a machine that does not answer until it is pointed at one (under the cluster's second rules). */
      to?: { machine: Ref<Machine>; port: number };
      certificate?: Ref<Certificate> | { issuer: IssuerName };
      from?: readonly string[];
      proxyProtocol?: boolean;
      /** Wake the machine when a connection arrives for the host while the machine is hibernated: that connection, and those that arrive meanwhile, are held and carried to the machine the moment it runs. A stopped or a paused machine is left as it is. */
      wakes?: boolean;
    } & Described,
  ): Promise<Host>;
  get(host: Ref<Host>): Promise<Host>;
  list(options?: { machine?: Ref<Machine>; certificate?: Ref<Certificate> } & Matching): Promise<Host[]>;
  update: Update<Host>;
  /** Sends its connections to another port of a machine from now on, or nowhere; a machine whose first net is on a connected network is refused `net-connected`. */
  point(host: Ref<Host>, to: { machine: Ref<Machine>; port: number } | undefined): Promise<Host>;
  certify(host: Ref<Host>, certificate: Ref<Certificate> | { issuer: IssuerName }): Promise<Host>;
  allow(host: Ref<Host>, from: readonly string[] | undefined): Promise<Host>;
  proxyProtocol(host: Ref<Host>, on: boolean): Promise<Host>;
  ready(host: Ref<Host>, options?: Cancel): Promise<Host>;
  remove(host: Ref<Host>): Promise<void>;
}
