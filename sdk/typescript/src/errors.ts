import type { Bytes, CertificateId, CredentialId, DiskId, GatewayId, HostId, MachineId, NetworkId, NodeName, PointId, PortId, ServiceName, SshKeyId, StoreId, ZoneId } from "./common.js";
import type { Rejection } from "./license.js";
import type { Phase } from "./machine.js";
import type { RouteTarget, Vni } from "./network.js";
import type { SecretRef } from "./secret.js";

export type FailureClass = "invalid" | "missing" | "conflict" | "exhausted" | "forbidden" | "unavailable";

export type Failure = { readonly message: string } & (
  | { class: "missing"; code: "no-such-network"; network: NetworkId }
  | { class: "missing"; code: "no-such-disk"; disk: DiskId }
  | { class: "missing"; code: "no-such-machine"; machine: MachineId }
  | { class: "missing"; code: "no-such-point"; point: PointId }
  | { class: "missing"; code: "no-such-node"; node: NodeName }
  | { class: "missing"; code: "no-such-range"; range: string }
  | { class: "missing"; code: "no-such-port"; port: PortId }
  | { class: "missing"; code: "no-such-device"; name: string }
  | { class: "missing"; code: "no-such-host"; host: HostId }
  | { class: "missing"; code: "no-such-zone"; zone: ZoneId }
  | { class: "missing"; code: "no-such-record"; name: string; kind: string }
  | { class: "missing"; code: "no-such-issuer"; issuer: string }
  | { class: "missing"; code: "no-such-certificate"; certificate: CertificateId }
  | { class: "missing"; code: "no-such-store"; store: StoreId }
  | { class: "missing"; code: "no-such-key"; key: string }
  | { class: "missing"; code: "no-such-pairing" }
  | { class: "missing"; code: "no-such-exec"; exec: string }
  | { class: "missing"; code: "no-such-attempt" }
  | { class: "invalid"; code: "refused" }
  | { class: "missing"; code: "no-such-service"; service: string }
  | { class: "missing"; code: "nothing-listens" }
  | { class: "conflict"; code: "exec-name-taken"; exec: string }
  | { class: "missing"; code: "no-such-secret"; store: StoreId; name: string }
  | { class: "missing"; code: "no-such-credential"; credential: CredentialId }
  | { class: "conflict"; code: "network-in-use"; network: NetworkId }
  | { class: "conflict"; code: "disk-in-use"; disk: DiskId; machine: MachineId }
  | { class: "conflict"; code: "disk-frozen"; disk: DiskId }
  | { class: "conflict"; code: "disk-held-by-point"; disk: DiskId; point: PointId }
  | { class: "conflict"; code: "disk-not-let-go"; disk: DiskId; worker: NodeName }
  | { class: "conflict"; code: "never-ready"; disk: DiskId; why: string }
  | { class: "conflict"; code: "disk-in-doubt"; disk: DiskId }
  | { class: "conflict"; code: "key-twice"; key: SshKeyId }
  | { class: "missing"; code: "no-such-ssh-key"; key: SshKeyId }
  | { class: "conflict"; code: "name-in-use"; name: string }
  | { class: "invalid"; code: "not-a-signal"; signal: string }
  | { class: "invalid"; code: "nothing-to-run"; disk: DiskId }
  | { class: "invalid"; code: "not-a-step"; below: Bytes; above?: Bytes }
  | { class: "invalid"; code: "not-smaller"; size: Bytes }
  | { class: "conflict"; code: "boot-block-stays"; block: string }
  | { class: "conflict"; code: "disk-not-whole"; disk: DiskId; worker?: NodeName }
  | { class: "unavailable"; code: "unreachable"; machine: MachineId }
  | { class: "missing"; code: "no-such-guest-service"; service: ServiceName }
  | { class: "missing"; code: "no-such-host-service"; service: ServiceName }
  | { class: "invalid"; code: "no-such-user"; user: string }
  | { class: "conflict"; code: "not-moving"; machine: MachineId }
  | { class: "conflict"; code: "not-ready"; disk?: DiskId; point?: PointId }
  | { class: "conflict"; code: "point-failed"; point: PointId; why: string }
  | { class: "conflict"; code: "wrong-phase"; phase: Phase; toward?: Phase }
  | { class: "conflict"; code: "devices-do-not-line-up"; device: string }
  | { class: "conflict"; code: "node-not-drained"; node: NodeName }
  | { class: "conflict"; code: "not-arriving"; machine: MachineId }
  | { class: "conflict"; code: "runs-there"; machine: MachineId; on: NodeName }
  | { class: "conflict"; code: "not-heard"; machine: MachineId; on: NodeName }
  | { class: "conflict"; code: "address-taken"; address: string }
  | { class: "conflict"; code: "port-taken"; port: number; address?: string }
  | { class: "conflict"; code: "host-name-taken"; hostname: string }
  | { class: "conflict"; code: "zone-taken"; zone: ZoneId }
  | { class: "conflict"; code: "made-by-cluster"; name: string; kind: string }
  | { class: "conflict"; code: "zone-in-use"; zone: ZoneId }
  | { class: "conflict"; code: "certificate-in-use"; certificate: CertificateId }
  | { class: "conflict"; code: "secret-in-use"; store: StoreId; name: string }
  | { class: "conflict"; code: "store-in-use"; store: StoreId }
  | { class: "conflict"; code: "no-init-inside"; machine: MachineId }
  | { class: "invalid"; code: "name-twice"; name: string }
  | { class: "invalid"; code: "rule-not-read"; rule: number; what: "action" | "to" | "protocol" | "ports" }
  | { class: "invalid"; code: "not-given"; field: string }
  | { class: "invalid"; code: "not-a-worker"; node: NodeName }
  | { class: "invalid"; code: "not-in-range"; address: string }
  | { class: "invalid"; code: "not-for-ports"; range: string }
  | { class: "invalid"; code: "port-not-given"; range: string; port: number }
  | { class: "invalid"; code: "not-a-port"; port?: number; ports?: { from: number; to: number } }
  | { class: "invalid"; code: "not-a-key" }
  | { class: "invalid"; code: "over-limit"; what: "name" | "labels" | "key" | "value" | "tags" | "tag" | "rules" | "from" | "names" | "targets" }
  | { class: "missing"; code: "no-such-gateway"; gateway: GatewayId }
  | { class: "invalid"; code: "not-a-block"; block: string }
  | { class: "unavailable"; code: "rules-not-agreed"; needs: number; agreed: number; waitsFor: NodeName[] }
  | { class: "invalid"; code: "not-in-zone"; name: string; zone: ZoneId }
  | { class: "invalid"; code: "no-issuer" }
  | { class: "invalid"; code: "not-covered"; certificate: CertificateId; hostname: string }
  | { class: "invalid"; code: "cannot-prove-wildcard"; hostname: string }
  | { class: "invalid"; code: "outside-zones"; hostname: string }
  | { class: "invalid"; code: "not-a-certificate"; certificate: SecretRef; key: SecretRef }
  | { class: "invalid"; code: "not-issued"; certificate: CertificateId }
  | { class: "invalid"; code: "unneeded-certificate"; host?: HostId }
  | { class: "invalid"; code: "over-most"; most: { cpus: number; memory: number } }
  | { class: "invalid"; code: "other-registry"; credential: CredentialId; registry: string; image: string }
  | { class: "invalid"; code: "not-a-span"; heldStillAtMost: number }
  | { class: "invalid"; code: "not-in-addresses"; range: string; addresses: string }
  | { class: "invalid"; code: "not-of-the-network"; address: string; range: string }
  | { class: "conflict"; code: "range-taken"; range: string; network?: NetworkId; address?: string }
  | { class: "exhausted"; code: "no-room"; why?: string }
  | { class: "invalid"; code: "not-a-vni"; vni: number }
  | { class: "invalid"; code: "not-a-target"; target: string }
  | { class: "invalid"; code: "no-targets"; missing: "import" | "export" }
  | { class: "invalid"; code: "no-range-given" }
  | { class: "invalid"; code: "in-own-addresses"; range: string; addresses: string }
  | { class: "conflict"; code: "not-connected"; network: NetworkId }
  | { class: "conflict"; code: "net-connected"; machine: MachineId; net: string }
  | { class: "conflict"; code: "no-endpoint-there"; node: NodeName }
  | { class: "forbidden"; code: "reserved-in-the-fabric"; vni?: Vni; targets: RouteTarget[] }
  | { class: "exhausted"; code: "no-free-port"; address?: string }
  | { class: "exhausted"; code: "no-address-free"; block: string }
  | { class: "forbidden"; code: "unproven" }
  | { class: "forbidden"; code: "needs-person" }
  | { class: "forbidden"; code: "not-admitted"; email: string }
  | { class: "unavailable"; code: "no-leader" }
  | { class: "invalid"; code: "not-taken"; why: Rejection }
  | { class: "missing"; code: "no-license" }
  | { class: "unavailable"; code: "not-settled"; machine: MachineId; on: NodeName }
  | { class: "unavailable"; code: "disks-not-said"; machine: MachineId }
  | { class: "missing"; code: "not-found"; path: string }
  | { class: "forbidden"; code: "denied"; path: string }
  | { class: "conflict"; code: "exists" | "is-directory" | "not-directory" | "not-empty" | "not-regular" | "busy" | "cross-device" | "read-only"; path: string }
  | { class: "invalid"; code: "loop" | "too-long"; path: string }
  | { class: "invalid"; code: "bad-path" }
  | { class: "invalid"; code: "size-mismatch"; said: number; arrived: number }
  | { class: "exhausted"; code: "no-space"; path: string }
  | { class: "unavailable"; code: "io-error"; path: string }
  | { class: "unavailable"; code: "no-provider" }
  | { class: "unavailable"; code: "api-unreachable" | "connection-lost" | "certificate-refused" | "timed-out" | "outcome-unknown" | "cancelled" | "closed" }
  | { class: FailureClass; code: string; proposed: true }
);

export class VirtaxError extends Error {
  readonly failure: Failure;
  constructor(failure: Failure) {
    super(failure.message);
    this.name = "VirtaxError";
    this.failure = failure;
  }
}

export function failed<Class extends FailureClass = FailureClass>(
  error: unknown,
  cls?: Class,
): error is VirtaxError & { failure: Extract<Failure, { class: Class }> } {
  return error instanceof VirtaxError && (cls === undefined || error.failure.class === cls);
}
