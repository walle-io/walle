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
  });

/** One replay, polled while it is open. A missing one (404) is not retried. */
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
      const { data } = query.state;
      return data && !isOpen(data) ? false : OPEN_POLL_MS;
    },
    retry: (count, error) =>
      !(error instanceof ApiProblem && error.status < 500) && count < 2,
  });
