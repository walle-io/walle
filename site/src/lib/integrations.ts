// The integration banner on source, sink and deployment pages: which way changes flow and what the
// integration supports. Delivery modes follow each sink's page (exactly_once is refused at startup
// where it is not listed).
import type { LogoName } from "./logos";

export interface Integration {
  facts: string[];
  /** "in": the integration feeds walle; "out": walle delivers to it; "host": it runs walle. */
  flow: "in" | "out" | "host";
  mark: LogoName;
  name: string;
  /** The banner's line, when "walle → name" does not read well. */
  title?: string;
}

const AT = ["at-least-once", "at-most-once"];
const EO = [...AT, "exactly-once"];

export const integrations: Record<string, Integration> = {
  "sources/postgres": {
    name: "Postgres",
    mark: "postgresql",
    flow: "in",
    facts: ["logical replication", "backfills", "initial snapshot"],
  },
  "sinks/stdout": { name: "stdout", mark: "stdout", flow: "out", facts: AT },
  "sinks/webhook": { name: "Webhook", mark: "webhook", flow: "out", facts: AT },
  "sinks/kafka": { name: "Kafka", mark: "kafka", flow: "out", facts: EO },
  "sinks/nats": {
    name: "NATS JetStream",
    mark: "nats",
    flow: "out",
    facts: EO,
  },
  "sinks/sqs": { name: "Amazon SQS", mark: "sqs", flow: "out", facts: AT },
  "sinks/sns": { name: "Amazon SNS", mark: "sns", flow: "out", facts: AT },
  "sinks/redis": {
    name: "Redis Streams",
    mark: "redis",
    flow: "out",
    facts: AT,
  },
  "deployment/docker": {
    name: "Container image",
    mark: "docker",
    title: "walle as a container",
    flow: "host",
    facts: ["ghcr.io/walle-io/walle", "every role in one image"],
  },
  "deployment/compose": {
    name: "Docker Compose",
    mark: "docker",
    title: "walle in Docker Compose",
    flow: "host",
    facts: ["Postgres, walle and a receiver"],
  },
  "deployment/kubernetes": {
    name: "Kubernetes",
    mark: "kubernetes",
    title: "walle on Kubernetes",
    flow: "host",
    facts: ["manifests", "single or split roles"],
  },
  "deployment/helm": {
    name: "Helm chart",
    mark: "helm",
    title: "walle with Helm",
    flow: "host",
    facts: ["single or distributed mode"],
  },
  "deployment/helm-values": {
    name: "Helm chart",
    mark: "helm",
    title: "walle with Helm",
    flow: "host",
    facts: ["every value, generated"],
  },
};
