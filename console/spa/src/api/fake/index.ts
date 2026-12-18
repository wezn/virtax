import type { Api } from "../api";
import { accessArea } from "./access";
import type { Ctx, Face } from "./answer";
import { certificateArea, issuerArea } from "./certificates";
import { clusterArea } from "./cluster";
import { diskArea } from "./disk";
import { fsArea } from "./fs";
import { gatewayArea, portArea, rangeArea } from "./ingress";
import { insideArea } from "./inside";
import { enliven } from "./life";
import { licenseArea, usageReportsArea } from "./license";
import { machineArea } from "./machine";
import { hostArea, zoneArea } from "./names";
import { networkArea } from "./network";
import { many, night } from "./night";
import { pointArea } from "./point";
import { registryCredentialArea } from "./registry";
import { secretArea } from "./secret";
import { seedEmpty, seedRows } from "./seed";
import { guestServiceArea, hostServiceArea } from "./services";

export type { Face } from "./answer";

export type FakeOptions = { rules?: number; reserved?: { vnis?: number[]; targets?: string[] } };

export function fakeApi(face: () => Face, options: FakeOptions = {}): Api {
  const rows = seedRows();
  enliven(rows);
  if (many() > 0) night(rows, many());
  const ctx: Ctx = { face, rows, empty: seedEmpty() };
  for (const world of [ctx.rows, ctx.empty]) {
    if (options.rules !== undefined) world.rules = options.rules;
    world.reserved = { vnis: [...(options.reserved?.vnis ?? [])], targets: [...(options.reserved?.targets ?? [])] };
  }
  return {
    cluster: clusterArea(ctx),
    network: networkArea(ctx),
    disk: diskArea(ctx),
    machine: machineArea(ctx),
    point: pointArea(ctx),
    range: rangeArea(ctx),
    port: portArea(ctx),
    host: hostArea(ctx),
    zone: zoneArea(ctx),
    issuer: issuerArea(ctx),
    certificate: certificateArea(ctx),
    secret: secretArea(ctx),
    registryCredential: registryCredentialArea(ctx),
    access: accessArea(ctx),
    inside: insideArea(ctx),
    fs: fsArea(ctx),
    gateway: gatewayArea(ctx),
    hostService: hostServiceArea(ctx),
    guestService: guestServiceArea(ctx),
    license: licenseArea(ctx),
    usageReports: usageReportsArea(ctx),
  };
}
