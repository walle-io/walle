import type { components } from "../../api/schema.gen";

type ReplayView = components["schemas"]["ReplayView"];

export function replay(id: string, over: Partial<ReplayView> = {}): ReplayView {
  return {
    id,
    pipeline: "orders",
    source: "main",
    target: null,
    routed_by: [],
    delivery: "at_least_once",
    state: "running",
    selection: {
      kind: "time",
      since: "2026-01-01T22:00:00.000000Z",
      until: "2026-01-03T00:00:00.000000Z",
    },
    ranges: [{ partition: 0, from: 0, to: 3000, cursor: 1800 }],
    tables: [],
    keys: [],
    key_count: 0,
    rate: null,
    delivered: 1700,
    filtered: 90,
    skipped: 10,
    counts_final: true,
    undelivered: 0,
    undelivered_ranges: [],
    entries_left: 1200,
    held_entries: 0,
    held_bytes: 0,
    waiting: null,
    error: null,
    warning: null,
    next_step: null,
    epoch: 1,
    created_by: "token:operator",
    created_at: "2026-12-01T10:00:00Z",
    updated_at: "2026-12-01T10:05:00Z",
    finished_at: null,
    ...over,
  };
}
