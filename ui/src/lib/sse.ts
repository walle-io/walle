import { createParser } from "eventsource-parser";
import { handleUnauthorized, problemFrom } from "../api/client";

export type TailEvent =
  | { type: "change"; id: string; data: unknown }
  | { type: "lagged"; dropped: number }
  | { type: "end"; reason: string };

export interface TailParams {
  limit?: number;
  op?: string;
  table?: string;
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

function toTailEvent(
  name: string | undefined,
  id: string | undefined,
  raw: string
): TailEvent | null {
  const data = parseJson(raw);
  const body = (
    typeof data === "object" && data !== null ? data : {}
  ) as Record<string, unknown>;
  switch (name) {
    case "change":
      return { type: "change", id: id ?? "", data };
    case "lagged":
      return {
        type: "lagged",
        dropped: typeof body.dropped === "number" ? body.dropped : 0,
      };
    case "end":
      return {
        type: "end",
        reason: typeof body.reason === "string" ? body.reason : "unknown",
      };
    default:
      return null;
  }
}

function tailUrl(pipeline: string, params: TailParams): string {
  const query = new URLSearchParams();
  if (params.table) {
    query.set("table", params.table);
  }
  if (params.op) {
    query.set("op", params.op);
  }
  if (params.limit !== undefined) {
    query.set("limit", String(params.limit));
  }
  const qs = query.toString();
  return `/api/v1/pipelines/${encodeURIComponent(pipeline)}/tail${qs ? `?${qs}` : ""}`;
}

async function failure(response: Response) {
  if (response.status === 401) {
    handleUnauthorized();
  }
  const body: unknown = await response.json().catch(() => undefined);
  const problem = problemFrom(body, response);
  problem.retryAfter = response.headers.get("retry-after") ?? undefined;
  return problem;
}

/**
 * Streams a pipeline's live tail (SSE over `fetch`, since `EventSource` cannot read an error
 * body). Resolves when the stream ends or `signal` aborts; rejects with `ApiProblem` for a
 * non-2xx answer. It never reconnects by itself, and never calls `onEvent` after an abort.
 */
export async function streamTail(
  pipeline: string,
  params: TailParams,
  onEvent: (e: TailEvent) => void,
  signal: AbortSignal
): Promise<void> {
  try {
    const response = await fetch(tailUrl(pipeline, params), {
      headers: { Accept: "text/event-stream" },
      credentials: "same-origin",
      signal,
    });
    if (!response.ok) {
      throw await failure(response);
    }
    if (!response.body) {
      return;
    }
    const parser = createParser({
      onEvent(message) {
        if (signal.aborted) {
          return;
        }
        const event = toTailEvent(message.event, message.id, message.data);
        if (event) {
          onEvent(event);
        }
      },
    });
    const reader = response.body
      .pipeThrough(new TextDecoderStream())
      .getReader();
    let chunk = await reader.read();
    while (!(chunk.done || signal.aborted)) {
      parser.feed(chunk.value);
      // biome-ignore lint/performance/noAwaitInLoops: chunks must be read in order
      chunk = await reader.read();
    }
  } catch (error) {
    if (!signal.aborted) {
      throw error;
    }
  }
}
