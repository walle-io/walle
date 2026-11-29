import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiProblem } from "../api/client";
import { sseStream } from "../test/sse-stream";
import type { TailEvent } from "./sse";
import { streamTail } from "./sse";

afterEach(() => vi.unstubAllGlobals());

describe("streamTail", () => {
  it("parses change, lagged and end events from a chunked stream split mid-line", async () => {
    const s = sseStream();
    const fetchMock = vi.fn(() => Promise.resolve(s.response));
    vi.stubGlobal("fetch", fetchMock);
    const got: TailEvent[] = [];
    const done = streamTail(
      "orders",
      { table: "public.users", op: "insert", limit: 5 },
      (e) => got.push(e),
      new AbortController().signal
    );
    s.push("id: 0-7\nevent: cha");
    s.push('nge\ndata: {"op":"insert",');
    s.push('"after":{"id":1}}\n\nevent: lagged\ndata: {"dropped":120}\n\n');
    s.push('event: end\ndata: {"reason":"limit"}\n\n');
    s.close();
    await done;
    expect(got).toEqual([
      { type: "change", id: "0-7", data: { op: "insert", after: { id: 1 } } },
      { type: "lagged", dropped: 120 },
      { type: "end", reason: "limit" },
    ]);
    const call = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(call[0]).toBe(
      "/api/v1/pipelines/orders/tail?table=public.users&op=insert&limit=5"
    );
    expect(new Headers(call[1].headers).get("accept")).toBe(
      "text/event-stream"
    );
  });

  it("ignores comment keep-alives", async () => {
    const s = sseStream();
    vi.stubGlobal("fetch", () => Promise.resolve(s.response));
    const got: TailEvent[] = [];
    const done = streamTail(
      "orders",
      {},
      (e) => got.push(e),
      new AbortController().signal
    );
    s.push(": keep-alive\n\n");
    s.push('event: end\ndata: {"reason":"shutdown"}\n\n');
    s.close();
    await done;
    expect(got).toEqual([{ type: "end", reason: "shutdown" }]);
  });

  it("429 rejects with ApiProblem", async () => {
    vi.stubGlobal("fetch", () =>
      Promise.resolve(
        new Response(
          JSON.stringify({ title: "Too many tail streams", status: 429 }),
          {
            status: 429,
            headers: { "content-type": "application/problem+json" },
          }
        )
      )
    );
    const err = await streamTail(
      "orders",
      {},
      () => undefined,
      new AbortController().signal
    ).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiProblem);
    expect((err as ApiProblem).status).toBe(429);
    expect((err as ApiProblem).title).toBe("Too many tail streams");
  });

  it("abort stops reading without onEvent after abort", async () => {
    const s = sseStream();
    vi.stubGlobal("fetch", () => Promise.resolve(s.response));
    const ctl = new AbortController();
    const got: TailEvent[] = [];
    const done = streamTail("orders", {}, (e) => got.push(e), ctl.signal);
    s.push('id: 0-1\nevent: change\ndata: {"a":1}\n\n');
    await vi.waitFor(() => expect(got).toHaveLength(1));
    ctl.abort();
    s.push('id: 0-2\nevent: change\ndata: {"a":2}\n\n');
    await done;
    expect(got).toHaveLength(1);
  });
});
