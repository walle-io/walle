import type { components } from "../api/schema.gen";

type Principal = components["schemas"]["Principal"];
type PipelineStatus = components["schemas"]["PipelineStatus"];
type SourceStatus = components["schemas"]["SourceStatus"];

/** A JSON response, as the API answers. */
export const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type":
        status >= 400 ? "application/problem+json" : "application/json",
    },
  });

export const anonymous: Principal = {
  subject: "anonymous",
  kind: "anonymous",
  role: "admin",
  permissions: ["data:read"],
  groups: [],
};

export const viewer: Principal = {
  subject: "ci-token",
  kind: "token",
  role: "viewer",
  permissions: [],
  groups: [],
};

export const operator: Principal = {
  subject: "ada",
  kind: "proxy",
  role: "operator",
  permissions: [],
  groups: ["oncall"],
};

export const reader: Principal = {
  ...viewer,
  subject: "analyst",
  permissions: ["data:read"],
};

export function pipeline(
  id: string,
  state: PipelineStatus["state"] = "running"
): PipelineStatus {
  return {
    id,
    managed_by: "yaml",
    source: "main",
    sink: { kind: "stdout", delivery: "at_least_once" },
    tables: { include: null, exclude: [] },
    ops: ["insert", "update", "delete"],
    filter: null,
    route: {},
    columns: [],
    on_failure: "retry",
    state,
    workers: [],
    lag: { changes: 0, partitions: [] },
    parked: {
      retrying: { messages: 0, bytes: 0 },
      dead: { messages: 0, bytes: 0 },
    },
    rates: {
      delivered_per_sec: null,
      failed_per_sec: null,
      filtered_per_sec: null,
      parked_per_sec: null,
    },
    paused: {
      requested: state === "paused",
      reason: null,
      changed_by: null,
      changed_at: null,
      observed: [],
      backlog: { changes: 0, ingest_per_sec: null },
      warnings: [],
    },
  };
}

export function source(id: string): SourceStatus {
  return {
    id,
    managed_by: "yaml",
    publication: "walle",
    slot: "walle",
    connection: "postgres://walle@db/app",
    initial_snapshot: false,
    readers: [],
    slot_stats: null,
    rates: { changes_per_sec: null },
  };
}
