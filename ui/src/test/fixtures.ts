import type { components } from "../api/schema.gen";

type Principal = components["schemas"]["Principal"];
type PipelineStatus = components["schemas"]["PipelineStatus"];
type SourceStatus = components["schemas"]["SourceStatus"];
type LogStatus = components["schemas"]["LogStatus"];
type BacklogView = components["schemas"]["BacklogView"];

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
    replay_targets: [],
    tables: { include: null, exclude: [] },
    ops: ["insert", "update", "delete"],
    filter: null,
    route: {},
    columns: [],
    on_failure: "retry",
    state,
    workers: [],
    degraded_reasons: [],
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
    backlog: backlog(),
    paused: {
      requested: state === "paused",
      reason: null,
      changed_by: null,
      changed_at: null,
      observed: [],
      backlog: { changes: 0, ingest_per_sec: null },
      warnings: [],
    },
    assignment: null,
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
    leader: null,
    standbys: null,
    rates: { changes_per_sec: null },
    blocked: null,
    backfill_throttle: null,
  };
}

/** A pipeline backlog with nothing in it and no limit set. */
export function backlog(over: Partial<BacklogView> = {}): BacklogView {
  return {
    changes: 0,
    bytes: 0,
    oldest_age_secs: null,
    limits: {
      max_messages: null,
      max_bytes: null,
      max_age_secs: null,
      discard: "block",
    },
    state: "ok",
    discarded: 0,
    shared_changes: 0,
    ...over,
  };
}

/** The internal log with nothing retained. */
export function logStatus(over: Partial<LogStatus> = {}): LogStatus {
  return {
    partitions: [],
    namespaces: [],
    bytes: 0,
    entries: 0,
    oldest_age_secs: null,
    physical_bytes: 0,
    blocked: null,
    orphans: [],
    groups: [],
    retention: { keep_secs: 3600, interval_secs: 60 },
    ...over,
  };
}
