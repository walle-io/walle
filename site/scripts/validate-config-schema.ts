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
  "examples/walle-python.yaml",
  // The config the landing page's hero shows.
  "site/src/snippets/landing.yaml",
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
  [
    "minimal sqs",
    "accept",
    {
      kind: "sqs",
      config: { queue_url: "https://sqs.us-east-1.amazonaws.com/1/q.fifo" },
    },
  ],
  [
    "sqs with AWS settings",
    "accept",
    {
      kind: "sqs",
      config: {
        queue_url: "https://sqs.us-east-1.amazonaws.com/1/q",
        region: "us-east-1",
        auth: { assume_role: { role_arn: "arn:aws:iam::1:role/r" } },
        max_in_flight: 4,
      },
    },
  ],
  ["sqs without queue_url", "reject", { kind: "sqs", config: {} }],
  [
    "sqs with a topic_arn",
    "reject",
    {
      kind: "sqs",
      config: { queue_url: "https://x/1/q", topic_arn: "arn:aws:sns:r:1:t" },
    },
  ],
  [
    "minimal sns",
    "accept",
    { kind: "sns", config: { topic_arn: "arn:aws:sns:us-east-1:1:t.fifo" } },
  ],
  ["sns without topic_arn", "reject", { kind: "sns", config: {} }],
  [
    "sns with a queue_url",
    "reject",
    {
      kind: "sns",
      config: { topic_arn: "arn:aws:sns:us-east-1:1:t", queue_url: "x" },
    },
  ],
  [
    "minimal redis",
    "accept",
    { kind: "redis", config: { url: "redis://h:6379", stream: "cdc" } },
  ],
  [
    "redis cluster with auth and wait_aof",
    "accept",
    {
      kind: "redis",
      config: {
        url: ["redis://a:6379", "redis://b:6379"],
        cluster: true,
        stream: "cdc.{table}",
        auth: { password: "p" },
        wait_aof: { local: true },
      },
    },
  ],
  ["redis without stream", "reject", { kind: "redis", config: { url: "r" } }],
  [
    "redis with a topic_arn",
    "reject",
    {
      kind: "redis",
      config: { url: "r", stream: "s", topic_arn: "arn:aws:sns:r:1:t" },
    },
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
