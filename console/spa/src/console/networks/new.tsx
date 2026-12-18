import { useState } from "react";
import type { Described, Extern, Network } from "@/api/types/model";
import { failed, type Failure } from "@/kit/failure";
import { Form } from "@/ui/form";
import { ListField } from "@/ui/list-field";
import { tell } from "@/ui/notice";
import { NumberField } from "@/ui/number-field";
import { Section } from "@/ui/section";
import { SelectField } from "@/ui/select-field";
import { Sheet } from "@/ui/sheet";
import { TextField } from "@/ui/text-field";
import { api } from "../console";
import { Describing } from "../describe";
import { close, go, here } from "../places";
import { called } from "../words";

type To = "nothing" | "evpn";

export function ready(to: To, range: string, vni: number | undefined, imports: string[], exports: string[]): true | string {
  if (to === "nothing") return true;
  if (range === "") return "Type the range";
  if (vni === undefined) return "Type the number in the fabric";
  if (imports.length === 0) return "Add a route target to import";
  if (exports.length === 0) return "Add a route target to export";
  return true;
}

export function NewNetwork({ made, close: leave = close }: { made?: (network: Network) => void; close?: () => void } = {}) {
  const [described, setDescribed] = useState<Described>({});
  const [to, setTo] = useState<To>("nothing");
  const [range, setRange] = useState("");
  const [vni, setVni] = useState<number | undefined>(undefined);
  const [imports, setImports] = useState<string[]>([]);
  const [exports, setExports] = useState<string[]>([]);
  const [failure, setFailure] = useState<Failure | undefined>(undefined);
  const changed =
    Boolean(described.name) ||
    Object.keys(described.labels ?? {}).length > 0 ||
    (described.tags ?? []).length > 0 ||
    to !== "nothing" ||
    range !== "" ||
    vni !== undefined ||
    imports.length > 0 ||
    exports.length > 0;
  return (
    <Sheet title="New network" breadth="narrow" unsaved={changed} close={leave}>
      <Form
        submit="Create network"
        ready={ready(to, range, vni, imports, exports)}
        does={async () => {
          const extern: Extern | undefined = to === "evpn" && vni !== undefined ? { kind: "evpn", evpn: { vni, import: imports, export: exports } } : undefined;
          const answer = await api.network.create(extern ? { ...described, range, extern } : described);
          if (failed(answer)) {
            setFailure(answer);
            return;
          }
          tell({ tone: "done", says: `Created the network ${called(answer, answer.id)}` });
          if (made) made(answer);
          else go({ at: "networks", open: answer.id, narrowed: here().narrowed });
        }}
        cancel={leave}
        failure={failure}
      >
        <p>A network only needs a name, and even that is optional. Machines join it with a net.</p>
        <Describing described={described} set={setDescribed} />
        <SelectField<To>
          label="Connected to"
          shape="cards"
          options={[
            { value: "nothing", label: "Nothing outside the cluster", says: "Its machines reach each other, and the outside through their worker." },
            { value: "evpn", label: "An EVPN fabric", says: "It becomes part of a routed network of your fabric. This cannot be changed afterwards." },
          ]}
          chosen={to}
          choose={(next) => setTo(next ?? "nothing")}
        />
        {to === "evpn" && (
          <Section title="The routed network" says="Whoever runs the fabric gives these. Nothing checks them: what the network has learned shows whether they are right.">
            <div className="flex flex-col gap-l">
              <TextField label="Range" holds={range} set={setRange} example="10.50.8.0/24" hint="The addresses its machines are given, from the routed network's own addresses." mono />
              <NumberField label="Number in the fabric (VNI)" holds={vni} set={setVni} least={1} most={16777215} />
              <ListField label="Import route targets" holds={imports} set={setImports} add="Add target" example="65000:10042" hint="Routes of the fabric that carry one of these are taken in." mono />
              <ListField label="Export route targets" holds={exports} set={setExports} add="Add target" example="65000:10042" hint="This network's own routes carry these." mono />
            </div>
          </Section>
        )}
      </Form>
    </Sheet>
  );
}
