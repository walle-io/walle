import Ajv2020 from "ajv/dist/2020";
import { file, Glob } from "bun";
import { parse } from "yaml";

// Validates documents against the generated config JSON Schema: every shipped config must pass,
// and the unknown-field and sink-by-kind cases must pass or fail as recorded.
const REPO = `${import.meta.dir}/../..`;
const SCHEMA = `${import.meta.dir}/../public/schema/walle.schema.json`;
const MIN_SHIPPED = 5;

// Formats stay off, as in the Rust test these cases came from.
const ajv = new Ajv2020({
  allErrors: true,
  allowUnionTypes: true,
  validateFormats: false,
});
const validate = ajv.compile(await file(SCHEMA).json());

interface Case {
  doc: unknown;
  expect: "accept" | "reject";
  name: string;
}

const shipped = [
  "examples/walle.yaml",
  ...[...new Glob("deploy/compose/walle*.yaml").scanSync({ cwd: REPO })].sort(),
];
const cases: Case[] = await Promise.all(
  shipped.map(async (path) => ({
    name: path,
    expect: "accept" as const,
    doc: parse(await file(`${REPO}/${path}`).text()),
  }))
);

// The UI suite's screenshot stacks: not shipped, but shown in the docs' images, so they must not
// drift from the schema either.
const screenshotConfigs = [
  ...new Glob("ui/e2e/configs/screenshots*.yaml").scanSync({ cwd: REPO }),
].sort();
cases.push(
  ...(await Promise.all(
    screenshotConfigs.map(async (path) => ({
      name: path,
      expect: "accept" as const,
      doc: parse(await file(`${REPO}/${path}`).text()),
    }))
  ))
);

// The walle config embedded in the Kubernetes ConfigMap example.
const configMap = parse(
  await file(`${REPO}/site/examples/k8s/configmap.yaml`).text()
) as { data: Record<string, string> };
cases.push({
  name: "site/examples/k8s/configmap.yaml (data[walle.yaml])",
  expect: "accept",
  doc: parse(configMap.data["walle.yaml"]),
});

cases.push(
  {
    name: "unknown top-level field",
    expect: "reject",
    doc: { system_db: "x", bogus: 1 },
  },
  {
    name: "known top-level fields only",
    expect: "accept",
    doc: { system_db: "x" },
  }
);

const withSink = (sink: unknown) => ({
  system_db: "x",
  sources: [{ id: "s", kind: "postgres", connection: "c", publication: "p" }],
  pipelines: [{ id: "p", source: "s", sink }],
});
const sinks: [string, Case["expect"], unknown][] = [
  [
    "minimal kafka",
    "accept",
    { kind: "kafka", config: { brokers: "b", topic: "t" } },
  ],
  [
    "kafka without topic",
    "reject",
    { kind: "kafka", config: { brokers: "b" } },
  ],
  [
    "kafka with a nats key",
    "reject",
    { kind: "kafka", config: { brokers: "b", topic: "t", subject: "x" } },
  ],
  ["unknown sink kind", "reject", { kind: "bogus" }],
  ["stdout without config", "accept", { kind: "stdout" }],
  ["stdout with options", "reject", { kind: "stdout", config: { x: 1 } }],
  ["webhook without config", "reject", { kind: "webhook" }],
];
for (const [name, expect, sink] of sinks) {
  cases.push({ name: `sink: ${name}`, expect, doc: withSink(sink) });
}

let mismatches = 0;
for (const c of cases) {
  const accepted = validate(c.doc) as boolean;
  const ok = accepted === (c.expect === "accept");
  console.log(
    `${ok ? "ok  " : "FAIL"} ${c.name}: expected ${c.expect}, got ${accepted ? "accept" : "reject"}`
  );
  if (!ok) {
    mismatches += 1;
    for (const e of validate.errors ?? []) {
      console.log(`       ${e.instancePath || "/"} ${e.message ?? ""}`);
    }
  }
}

console.log(`${cases.length - mismatches}/${cases.length} cases as expected`);
const tooFew = shipped.length < MIN_SHIPPED;
if (tooFew) {
  console.log(
    `FAIL expected at least ${MIN_SHIPPED} shipped configs, found ${shipped.length}`
  );
}
if (mismatches > 0 || tooFew) {
  process.exit(1);
}
