import { queryOptions } from "@tanstack/react-query";
import { ApiProblem, api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";

export type ReplayView = components["schemas"]["ReplayView"];
export type ReplayState = components["schemas"]["ReplayState"];

/** The states `?state=` of the replays page accepts, in life order. */
export const REPLAY_STATES: readonly ReplayState[] = [
  "pending",
  "running",
  "completed",
  "cancelled",
  "failed",
];

export const isOpen = (r: ReplayView) =>
  r.state === "pending" || r.state === "running";

const LAST_COUNTS_MS = 60_000;

/**
 * Ended a moment ago, and its last run has not told its counts yet. One whose process died never
 * does, so this holds for a while only.
 */
const stillCounts = (r: ReplayView) =>
  !(isOpen(r) || r.counts_final) &&
  Date.now() - Date.parse(r.finished_at ?? r.updated_at) < LAST_COUNTS_MS;

const OPEN_POLL_MS = 2000;
const IDLE_POLL_MS = 10_000;

/** A string, or a number: strings are matched so that digits inside one are left alone. */
const STRING_OR_NUMBER =
  /(?<string>"(?:\\.|[^"\\])*")|(?<number>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/gu;
const INTEGER = /^-?\d+$/u;

/** Quotes an integer a JavaScript number cannot hold; anything else stays. */
function keepDigits(match: string): string {
  return INTEGER.test(match) && !Number.isSafeInteger(Number(match))
    ? `"${match}"`
    : match;
}

/**
 * `JSON.parse` that keeps an integer too large for a JavaScript number as its digits, in a
 * string: a replay's keys can hold 64-bit values.
 */
export function parseExact<T>(json: string): T {
  return JSON.parse(json.replace(STRING_OR_NUMBER, keepDigits)) as T;
}

/** A refusal (4xx) is not retried: the same request gets the same answer. */
const retryServerErrors = (count: number, error: unknown) =>
  !(error instanceof ApiProblem && error.status < 500) && count < 2;

/** Replays, newest first; polled faster while one of them is open. */
export const replaysQuery = (pipeline?: string, state?: ReplayState) =>
  queryOptions({
    queryKey: ["replays", pipeline ?? null, state ?? null],
    queryFn: async () =>
      parseExact<ReplayView[]>(
        unwrap(
          await api.GET("/api/v1/replays", {
            params: {
              query: { pipeline, state: state ? [state] : undefined },
            },
            parseAs: "text",
          })
        ) as unknown as string
      ),
    refetchInterval: (query) =>
      query.state.data?.some(isOpen) ? OPEN_POLL_MS : IDLE_POLL_MS,
    retry: retryServerErrors,
  });

/** One replay, polled while it is open or still counted. A missing one (404) is asked for once. */
export const replayQuery = (id: string) =>
  queryOptions({
    queryKey: ["replay", id],
    queryFn: async () =>
      parseExact<ReplayView>(
        unwrap(
          await api.GET("/api/v1/replays/{id}", {
            params: { path: { id } },
            parseAs: "text",
          })
        ) as unknown as string
      ),
    refetchInterval: (query) => {
      const { data, error } = query.state;
      const missing = error instanceof ApiProblem && error.status === 404;
      const done = data && !(isOpen(data) || stillCounts(data));
      return missing || done ? false : OPEN_POLL_MS;
    },
    retry: retryServerErrors,
  });
