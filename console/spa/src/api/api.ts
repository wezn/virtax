import type { Failure } from "@/kit/failure";
import type { ApiKey, AttemptId, KeyId, KeySecret, NeedsPerson, NoProvider, NoSuchAttempt, NoSuchKey, NoSuchPairing, PairingId, Person, PersonId, Refused, Session, Unproven } from "./types/access";
import type {
  CannotProveWildcard,
  Certificate,
  CertificateId,
  CertificateInUse,
  IssuerName,
  IssuerSeen,
  NoIssuer,
  NoSuchCertificate,
  NoSuchIssuer,
  NotACertificate,
  NotCovered,
  NotIssued,
  OutsideZones,
} from "./types/certificates";
import type { Control, Draining, Learner, Member, NodeName, Placed, PoolVolumeSeen, Position, Seconds, Serving, Wanted } from "./types/cluster";
import type { DiskInDoubt, Event, NoSuchNode, NotDrained, NotWorker } from "./types/control";
import type { Busy, CrossDevice, Denied, Entry, Exists, IsDirectory, Loop, NoSpace, NotEmpty, NotRegular, BadPath, Path, Read, ReadOnly, SizeMismatch, TooLong, Walk } from "./types/files";
import type { Gateway, GatewayId, KeyTwice, NoSuchGateway, NoSuchKey as NoSuchSshKey, NotAKey, PublicKey, SshKey, SshKeyId } from "./types/gateways";
import type { ImageName } from "./types/images";
import type {
  AddressBlock,
  NotABlock,
  NoFreePort,
  NoSuchPort,
  NoSuchRange,
  NotAPort,
  NotForPorts,
  NotGiven,
  PortNotGiven,
  NotInRange,
  OutsideAddress,
  PortId,
  PortNumber,
  Ports,
  PortTaken,
  Protocol,
  PublicPort,
  Range,
  RangeName,
  Target,
} from "./types/ingress";
import type { Chunk, Exec, Line, NoSuchService, NoSuchUser, NothingListens, Typed, Written } from "./types/init";
import type { Unreachable } from "./types/inside";
import type { BlockName, BootBlockStays, Bytes, MachineId, NameInUse, NetName, NoSuchDevice, NoSuchMachine, OverMost, Phase, WrongPhase } from "./types/machine";
import type {
  AddressTaken,
  NotOfTheNetwork,
  Described,
  Device,
  Disk,
  DiskFrozen,
  DiskHeld,
  DiskId,
  DiskInUse,
  DiskNotLetGo,
  DiskNotWhole,
  Egress,
  Extern,
  ExternChange,
  InOwnAddresses,
  NetConnected,
  NoEndpointThere,
  NoRangeGiven,
  NotATarget,
  NotAVni,
  NotConnected,
  NoTargets,
  NotInAddresses,
  RangeTaken,
  ReservedInTheFabric,
  CredentialId,
  Environment,
  InternalName,
  Kind,
  Matching,
  Mismatch,
  NameTwice,
  Network,
  NetworkId,
  NetworkInUse,
  NoInit,
  NoRoom,
  NoSuchCredential,
  NoSuchDisk,
  NoSuchNetwork,
  NoSuchPoint,
  NoSuchSecret,
  NoSuchStore,
  NothingToRun,
  NotReady,
  NotSmaller,
  OtherRegistry,
  OverLimit,
  RuleNotRead,
  NeverReady,
  NoAddressFree,
  Point,
  RegistryCredential,
  RegistryName,
  PointId,
  SecretInUse,
  SecretName,
  SecretRef,
  SecretStore,
  Start,
  StoreId,
  StoreInUse,
  UsesService,
} from "./types/model";
import type {
  DnsName,
  Host,
  HostId,
  HostName,
  HostNameTaken,
  HostTarget,
  MadeByCluster,
  Mode,
  NoSuchHost,
  NoSuchRecord,
  NoSuchZone,
  NotInZone,
  RecordKind,
  Unneeded,
  Zone,
  ZoneId,
  ZoneInUse,
  ZoneTaken,
} from "./types/names";
import type { LicenseSeen, LicenseText, NoLicense, NotTaken, Reporting, RulesNotAgreed } from "./types/license";
import type { NoLeader } from "./types/proposer";
import type { GuestService, HostService, NoSuchGuestService, NoSuchHostService, ServiceName } from "./types/services";

export type Ending<Fails extends Failure = Failure> = { failure?: Fails | Unproven };
export type Connection<Input> = { send: (input: Input) => void; close: () => void };
export type Stream<Item, Input = never, Fails extends Failure = Failure> = {
  open(on: { item: (item: Item) => void; end: (ending: Ending<Fails>) => void }): Connection<Input>;
};

export type Answer<T> = Promise<T | Unproven>;

type Refusal = NoSuchMachine | NoInit | WrongPhase | Unreachable;

export type Api = {
  cluster: {
    join(request: { node: Learner }): Answer<Member<Serving> | NoLeader>;
    drain(request: { node: NodeName }): Answer<Member<Draining> | NoSuchNode | NotWorker | NoLeader>;
    exclude(request: { node: NodeName }): Answer<Member | NoSuchNode | NotWorker | NoLeader>;
    include(request: { node: NodeName }): Answer<Member | NoSuchNode | NotWorker | NoLeader>;
    leave(request: { node: NodeName }): Answer<{ left: NodeName } | NotDrained | NoSuchNode | NoLeader>;
    nodes(request: {}): Answer<{ controls: Control[]; members: Member[]; leader?: NodeName }>;
    pool(request: {}): Answer<{ volumes: PoolVolumeSeen[]; reserve: Bytes }>;
    node(request: { node: NodeName }): Answer<Control | Member | NoSuchNode>;
    undrain(request: { node: NodeName }): Answer<Member<Serving> | NoSuchNode | NotWorker | NoLeader>;
    leadership(request: {}): Stream<{ leader: Control }>;
    events(request: { after?: Position; follow?: boolean; machine?: MachineId; node?: NodeName }): Stream<Event>;
  };

  network: {
    create(
      request: { range?: AddressBlock; extern?: Extern } & Described,
    ): Answer<Network | RangeTaken | NotInAddresses | NoRangeGiven | InOwnAddresses | NotAVni | NotATarget | NoTargets | ReservedInTheFabric | RulesNotAgreed | OverLimit | NoLeader>;
    get(request: { network: NetworkId }): Answer<Network | NoSuchNetwork>;
    list(request: Matching): Answer<{ networks: Network[] }>;
    update(
      request: { network: NetworkId; extern?: ExternChange } & Described,
    ): Answer<Network | NoSuchNetwork | NotConnected | NotATarget | NoTargets | ReservedInTheFabric | RulesNotAgreed | OverLimit | NoLeader>;
    remove(request: { network: NetworkId }): Answer<{ removed: NetworkId } | NoSuchNetwork | NetworkInUse | NoLeader>;
  };

  disk: {
    create(request: { size: Bytes } & Described): Answer<Disk | NoLeader>;
    fromImage(
      request: { image: ImageName; credentials?: CredentialId | { username: string; password: string | SecretRef } } & Described,
    ): Answer<Disk | NoSuchSecret | NoSuchCredential | OtherRegistry | NoLeader>;
    fromUrl(request: { url: string } & Described): Answer<Disk | NoLeader>;
    copy(request: { disk: DiskId } & Described): Answer<Disk | NoSuchDisk | NotReady | DiskInDoubt | DiskNotLetGo | DiskNotWhole | NoLeader>;
    grow(request: { disk: DiskId; size: Bytes }): Answer<Disk | NoSuchDisk | NotSmaller | DiskFrozen | NoLeader>;
    get(request: { disk: DiskId }): Answer<Disk | NoSuchDisk>;
    list(request: { frozen?: boolean; unused?: boolean } & Matching): Answer<{ disks: Disk[] }>;
    update(request: { disk: DiskId } & Described): Answer<Disk | NoSuchDisk | NoLeader>;
    ready(request: { disk: DiskId }): Answer<Disk | NoSuchDisk>;
    remove(request: { disk: DiskId }): Answer<{ removed: DiskId } | NoSuchDisk | DiskInUse | DiskHeld | NoLeader>;
  };

  machine: {
    create(
      request: Start & Described & { devices?: Device[]; on?: NodeName },
    ): Answer<
      | Placed
      | NameTwice
      | NothingToRun
      | NoSuchDisk
      | NoSuchNetwork
      | NoSuchPoint
      | NoSuchStore
      | NoSuchSecret
      | NoSuchGuestService
      | NotReady
      | DiskInUse
      | DiskFrozen
      | AddressTaken
      | NotOfTheNetwork
      | Mismatch
      | NoSuchNode
      | NotWorker
      | NoRoom
      | NoLeader
    >;
    get(request: { machine: MachineId }): Answer<Placed | NoSuchMachine>;
    list(request: { on?: NodeName; phase?: Phase; kind?: Kind; network?: NetworkId; disk?: DiskId } & Matching): Answer<{ machines: Placed[] }>;
    update(request: { machine: MachineId } & Described): Answer<Placed | NoSuchMachine | NoLeader>;
    remove(request: { machine: MachineId }): Answer<{ removed: MachineId } | NoSuchMachine | WrongPhase | NoLeader>;
    start(request: { machine: MachineId }): Answer<Wanted | DiskInDoubt | NoSuchMachine | WrongPhase | NoRoom | NoLeader>;
    stop(request: { machine: MachineId; force?: boolean; grace?: Seconds }): Answer<Wanted | NoSuchMachine | WrongPhase | NoLeader>;
    pause(request: { machine: MachineId }): Answer<Wanted | NoSuchMachine | WrongPhase | NoLeader>;
    resume(request: { machine: MachineId }): Answer<Wanted | NoSuchMachine | WrongPhase | NoLeader>;
    hibernate(request: { machine: MachineId }): Answer<Wanted | NoSuchMachine | WrongPhase | NoLeader>;
    wake(request: { machine: MachineId }): Answer<Wanted | NoSuchMachine | WrongPhase | NoRoom | NoLeader>;
    capture(request: { machine: MachineId } & Described): Answer<Point | NoSuchMachine | WrongPhase | DiskNotLetGo | DiskNotWhole | NoLeader>;
    move(request: { machine: MachineId; to?: NodeName }): Answer<Placed | NoSuchMachine | NoSuchNode | NotWorker | WrongPhase | NoRoom | NoLeader>;
    resize(request: { machine: MachineId; cpus?: number; memory?: Bytes }): Answer<Placed | NoSuchMachine | WrongPhase | OverMost | NoLeader>;
    plug(
      request: { machine: MachineId; device: Device },
    ): Answer<Placed | NoSuchMachine | WrongPhase | NameInUse | OverLimit | RuleNotRead | NoSuchDisk | NotReady | NeverReady | DiskInUse | DiskNotLetGo | DiskFrozen | NoSuchNetwork | AddressTaken | NotOfTheNetwork | NoAddressFree | NoEndpointThere | NetConnected | NoLeader>;
    unplug(request: { machine: MachineId; name: BlockName | NetName }): Answer<Placed | NoSuchMachine | WrongPhase | NoSuchDevice | BootBlockStays | NetConnected | NoLeader>;
    egress(request: { machine: MachineId; net: NetName; egress: Egress }): Answer<Placed | NoSuchMachine | NoSuchDevice | NoLeader>;
    names(request: { machine: MachineId; net: NetName; names: InternalName[] }): Answer<Placed | NoSuchMachine | NoSuchDevice | OverLimit | NoLeader>;
    console(request: { machine: MachineId }): Stream<Chunk, Chunk, NoSuchMachine | WrongPhase | Unreachable>;
  };

  point: {
    get(request: { point: PointId }): Answer<Point | NoSuchPoint>;
    list(request: { of?: MachineId } & Matching): Answer<{ points: Point[] }>;
    update(request: { point: PointId } & Described): Answer<Point | NoSuchPoint | NoLeader>;
    ready(request: { point: PointId }): Answer<Point | NoSuchPoint>;
    remove(request: { point: PointId }): Answer<{ removed: PointId } | NoSuchPoint | NoLeader>;
  };

  range: {
    get(request: { range: RangeName }): Answer<Range | NoSuchRange>;
    list(request: {}): Answer<{ ranges: Range[] }>;
  };

  port: {
    allocate(
      request: { range: RangeName; protocol: Protocol; address?: OutsideAddress; port?: PortNumber | Ports; to?: Target; from?: AddressBlock[] } & Described,
    ): Answer<PublicPort | NotGiven | NotAPort | NotABlock | NoSuchRange | NotInRange | NotForPorts | PortNotGiven | PortTaken | NoFreePort | NoSuchMachine | NoSuchDevice | OverLimit | NetConnected | NoLeader>;
    get(request: { port: PortId }): Answer<PublicPort | NoSuchPort>;
    list(request: { range?: RangeName; machine?: MachineId } & Matching): Answer<{ ports: PublicPort[] }>;
    update(request: { port: PortId } & Described): Answer<PublicPort | NoSuchPort | NoLeader>;
    point(request: { port: PortId; to?: Target }): Answer<PublicPort | NotGiven | NotAPort | NoSuchPort | NoSuchMachine | NoSuchDevice | NetConnected | NoLeader>;
    allow(request: { port: PortId; from?: AddressBlock[] }): Answer<PublicPort | NotABlock | NoSuchPort | NoLeader>;
    release(request: { port: PortId }): Answer<{ released: PortId } | NoSuchPort | NoLeader>;
  };

  gateway: {
    create(
      request: {
        range: RangeName;
        address?: OutsideAddress;
        port?: PortNumber | Ports;
        to?: MachineId;
        from?: AddressBlock[];
        keys?: { key: PublicKey; users?: string[]; name?: string }[];
      } & Described,
    ): Answer<Gateway | NotGiven | NotAPort | NotABlock | NoSuchRange | NotInRange | NotForPorts | PortNotGiven | PortTaken | NoFreePort | NoSuchMachine | NoInit | NetConnected | NotAKey | OverLimit | NoLeader>;
    get(request: { gateway: GatewayId }): Answer<Gateway | NoSuchGateway>;
    list(request: { range?: RangeName; machine?: MachineId } & Matching): Answer<{ gateways: Gateway[] }>;
    update(request: { gateway: GatewayId } & Described): Answer<Gateway | NoSuchGateway | NoLeader>;
    point(request: { gateway: GatewayId; to?: MachineId }): Answer<Gateway | NoSuchGateway | NoSuchMachine | NoInit | NetConnected | NoLeader>;
    allow(request: { gateway: GatewayId; from?: AddressBlock[] }): Answer<Gateway | NotABlock | NoSuchGateway | NoLeader>;
    authorize(request: { gateway: GatewayId; key: PublicKey; users?: string[] } & Described): Answer<SshKey | NoSuchGateway | NotAKey | KeyTwice | NoLeader>;
    revoke(request: { gateway: GatewayId; key: SshKeyId }): Answer<{ revoked: SshKeyId } | NoSuchGateway | NoSuchSshKey | NoLeader>;
    remove(request: { gateway: GatewayId }): Answer<{ removed: GatewayId } | NoSuchGateway | NoLeader>;
  };

  host: {
    create(
      request: {
        hostname: HostName;
        mode?: Mode;
        to: HostTarget;
        certificate?: CertificateId | { issuer: IssuerName };
        from?: AddressBlock[];
        proxyProtocol?: boolean;
      } & Described,
    ): Answer<Host | NotGiven | NotAPort | NotABlock | HostNameTaken | NoSuchMachine | NoSuchCertificate | NoSuchIssuer | NotCovered | CannotProveWildcard | OutsideZones | NoIssuer | Unneeded | RulesNotAgreed | OverLimit | NetConnected | NoLeader>;
    get(request: { host: HostId }): Answer<Host | NoSuchHost>;
    list(request: { machine?: MachineId; certificate?: CertificateId } & Matching): Answer<{ hosts: Host[] }>;
    update(request: { host: HostId } & Described): Answer<Host | NoSuchHost | NoLeader>;
    point(request: { host: HostId; to: HostTarget }): Answer<Host | NotGiven | NotAPort | NoSuchHost | NoSuchMachine | RulesNotAgreed | NetConnected | NoLeader>;
    certify(
      request: { host: HostId; certificate: CertificateId | { issuer: IssuerName } },
    ): Answer<Host | NoSuchHost | NoSuchCertificate | NoSuchIssuer | NotCovered | CannotProveWildcard | OutsideZones | Unneeded | NoLeader>;
    allow(request: { host: HostId; from?: AddressBlock[] }): Answer<Host | NotABlock | NoSuchHost | NoLeader>;
    proxyProtocol(request: { host: HostId; on: boolean }): Answer<Host | NoSuchHost | NoLeader>;
    ready(request: { host: HostId }): Answer<Host | NoSuchHost>;
    remove(request: { host: HostId }): Answer<{ removed: HostId } | NoSuchHost | NoLeader>;
  };

  zone: {
    create(request: { domain: DnsName } & Described): Answer<Zone | ZoneTaken | NoLeader>;
    get(request: { zone: ZoneId }): Answer<Zone | NoSuchZone>;
    list(request: Matching): Answer<{ zones: Zone[] }>;
    update(request: { zone: ZoneId } & Described): Answer<Zone | NoSuchZone | NoLeader>;
    set(request: { zone: ZoneId; name: DnsName; kind: RecordKind; values: string[]; ttl: Seconds }): Answer<Zone | NoSuchZone | NotInZone | MadeByCluster | NoLeader>;
    unset(request: { zone: ZoneId; name: DnsName; kind: RecordKind }): Answer<Zone | NoSuchZone | NoSuchRecord | MadeByCluster | NoLeader>;
    remove(request: { zone: ZoneId }): Answer<{ removed: ZoneId } | NoSuchZone | ZoneInUse | NoLeader>;
  };

  issuer: {
    get(request: { issuer: IssuerName }): Answer<(IssuerSeen & { default: boolean }) | NoSuchIssuer>;
    list(request: {}): Answer<{ issuers: IssuerSeen[]; default?: IssuerName }>;
  };

  certificate: {
    given(request: { certificate: SecretRef; key: SecretRef } & Described): Answer<Certificate | NoSuchSecret | NotACertificate | NoLeader>;
    issue(request: { hostnames: HostName[]; issuer: IssuerName } & Described): Answer<Certificate | NoSuchIssuer | CannotProveWildcard | OutsideZones | NoLeader>;
    get(request: { certificate: CertificateId }): Answer<Certificate | NoSuchCertificate>;
    list(request: { issuer?: IssuerName; covering?: DnsName } & Matching): Answer<{ certificates: Certificate[] }>;
    update(request: { certificate: CertificateId } & Described): Answer<Certificate | NoSuchCertificate | NoLeader>;
    ready(request: { certificate: CertificateId }): Answer<Certificate | NoSuchCertificate>;
    renew(request: { certificate: CertificateId }): Answer<Certificate | NoSuchCertificate | NotIssued | NoLeader>;
    remove(request: { certificate: CertificateId }): Answer<{ removed: CertificateId } | NoSuchCertificate | CertificateInUse | NoLeader>;
  };

  secret: {
    createStore(request: { secrets?: Record<SecretName, Uint8Array> } & Described): Answer<SecretStore | NoLeader>;
    getStore(request: { store: StoreId }): Answer<SecretStore | NoSuchStore>;
    listStores(request: Matching): Answer<{ stores: SecretStore[] }>;
    updateStore(request: { store: StoreId } & Described): Answer<SecretStore | NoSuchStore | NoLeader>;
    set(request: { secret: SecretRef; value: Uint8Array }): Answer<SecretStore | NoSuchStore | NoLeader>;
    setAll(request: { store: StoreId; secrets: Record<SecretName, Uint8Array> }): Answer<SecretStore | NoSuchStore | SecretInUse | NoLeader>;
    remove(request: { secret: SecretRef }): Answer<SecretStore | NoSuchSecret | SecretInUse | NoLeader>;
    removeStore(request: { store: StoreId }): Answer<{ removed: StoreId } | NoSuchStore | StoreInUse | NoLeader>;
  };

  registryCredential: {
    create(request: { registry: RegistryName; username: string; password: string | SecretRef } & Described): Answer<RegistryCredential | NoSuchSecret | NoLeader>;
    get(request: { credential: CredentialId }): Answer<RegistryCredential | NoSuchCredential>;
    list(request: Matching & { registry?: RegistryName }): Answer<{ credentials: RegistryCredential[] }>;
    update(request: { credential: CredentialId; username?: string; password?: string | SecretRef } & Described): Answer<RegistryCredential | NoSuchCredential | NoSuchSecret | NoLeader>;
    remove(request: { credential: CredentialId }): Answer<{ removed: CredentialId } | NoSuchCredential | NoLeader>;
  };

  access: {
    provider(request: {}): Answer<{ issuer: string } | NoProvider>;
    begin(request: {}): Answer<{ attempt: AttemptId; at: string } | NoProvider>;
    finish(request: { attempt: AttemptId; answer: string }): Answer<Session | NoSuchAttempt | Refused | NoLeader>;
    pair(request: { what?: string }): Answer<{ pairing: PairingId; code: string; at: string } | NoProvider>;
    pairing(request: { code: string }): Answer<{ what?: string; since: string } | NoSuchPairing | NeedsPerson>;
    approve(request: { code: string }): Answer<{ approved: PersonId } | NoSuchPairing | NeedsPerson | NoLeader>;
    paired(request: { pairing: PairingId }): Answer<Session | NoSuchPairing>;
    me(request: {}): Answer<{ person: Person; with: "session" | KeyId }>;
    signOut(request: {}): Answer<{ signedOut: PersonId } | NeedsPerson | NoLeader>;
    createKey(request: { expires?: string } & Described): Answer<{ key: ApiKey; secret: KeySecret } | NeedsPerson | NoLeader>;
    getKey(request: { key: KeyId }): Answer<ApiKey | NoSuchKey>;
    listKeys(request: Matching): Answer<{ keys: ApiKey[] }>;
    updateKey(request: { key: KeyId } & Described): Answer<ApiKey | NoSuchKey | NeedsPerson | NoLeader>;
    revokeKey(request: { key: KeyId }): Answer<{ revoked: KeyId } | NoSuchKey | NeedsPerson | NoLeader>;
  };

  inside: {
    exec(request: { machine: MachineId } & Exec): Stream<Written, Typed, NoSuchUser | Refusal>;
    tunnel(request: { machine: MachineId; to: { port: number; address?: string } | { socket: string } }): Stream<Chunk, Chunk, NothingListens | Refusal>;
    logs(request: { machine: MachineId; follow?: boolean; tail?: number }): Stream<Line, never, Refusal>;
    call(request: { machine: MachineId; service: ServiceName; method: string }): Stream<Chunk, Chunk, NoSuchService | Refusal>;
    environment(request: { machine: MachineId } & Environment): Answer<Placed | NoSuchMachine | NoInit | NoSuchStore | NoSuchSecret | NoLeader>;
    services(request: { machine: MachineId; services: UsesService[] }): Answer<Placed | NoSuchMachine | NoInit | NoSuchGuestService | NoLeader>;
  };

  fs: {
    read(request: { machine: MachineId; path: Path; offset?: Bytes; length?: Bytes }): Stream<Read, never, Walk | IsDirectory | NotRegular | Refusal>;
    write(
      request: { machine: MachineId; path: Path; mode?: number; size?: Bytes; bytes: AsyncIterable<Chunk> },
    ): Answer<Entry | Walk | IsDirectory | NotRegular | SizeMismatch | NoSpace | ReadOnly | Busy | Refusal>;
    stat(request: { machine: MachineId; path: Path }): Answer<Entry | Walk | Refusal>;
    list(request: { machine: MachineId; path: Path }): Stream<Entry, never, Walk | Refusal>;
    mkdir(request: { machine: MachineId; path: Path; mode?: number }): Answer<Entry | Walk | Exists | NoSpace | ReadOnly | Refusal>;
    remove(request: { machine: MachineId; path: Path; recursive?: boolean }): Answer<{ removed: Path } | Walk | IsDirectory | NotEmpty | Busy | ReadOnly | Refusal>;
    rename(request: { machine: MachineId; from: Path; to: Path; overwrite?: boolean }): Answer<Entry | Walk | Exists | NotEmpty | CrossDevice | Busy | ReadOnly | Refusal>;
    realpath(request: { machine: MachineId; path: Path }): Answer<{ path: Path } | Denied | Loop | TooLong | BadPath | Refusal>;
  };

  hostService: {
    get(request: { service: ServiceName }): Answer<HostService | NoSuchHostService>;
    list(request: {}): Answer<{ hostServices: HostService[] }>;
  };

  guestService: {
    get(request: { service: ServiceName }): Answer<GuestService | NoSuchGuestService>;
    list(request: {}): Answer<{ guestServices: GuestService[] }>;
  };

  license: {
    install(request: { text: LicenseText }): Answer<LicenseSeen | NotTaken | RulesNotAgreed | NoLeader>;
    get(request: {}): Answer<LicenseSeen>;
    remove(request: {}): Answer<LicenseSeen | NoLicense | NoLeader>;
  };

  usageReports: {
    get(request: {}): Answer<Reporting | NoLeader>;
  };
};
