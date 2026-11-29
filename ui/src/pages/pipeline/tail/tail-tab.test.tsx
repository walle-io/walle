import { act, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { json, operator, pipeline, reader } from "../../../test/fixtures";
import { renderApp } from "../../../test/render-app";
import { changeFrame, sseStream } from "../../../test/sse-stream";

const main = () => within(screen.getByRole("main"));
const PAUSE = /^pause tail$/iu;
const RESUME = /^resume tail$/iu;
const APPLY = /^apply$/iu;
const TABLE = /^table$/iu;
const OP = /^operation$/iu;
const LIMIT = /^limit$/iu;
const LAGGED = /120 changes were skipped/iu;
const ENDED = /stream ended: limit/iu;
const BUFFERED = /3 buffered/iu;
const TOO_MANY = /too many tail streams are open/iu;

function open(
  routes: Record<string, (req: Request) => Response | Promise<Response>>,
  me = reader
) {
  return renderApp({
    path: "/pipelines/orders?tab=tail",
    me,
    routes: {
      "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
      ...routes,
    },
  });
}

const feed = async (fn: () => void) => {
  await act(async () => {
    fn();
    await Promise.resolve();
  });
};

afterEach(() => vi.useRealTimers());

describe("tail tab", () => {
  it("without data:read makes no fetch", async () => {
    const hits: string[] = [];
    await open(
      {
        "GET /api/v1/pipelines/orders/tail": () => {
          hits.push("tail");
          return json({});
        },
      },
      operator
    );
    await main().findByRole("tablist");
    expect(hits).toEqual([]);
  });

  it("keeps at most 500 events, newest first", async () => {
    const s = sseStream();
    await open({ "GET /api/v1/pipelines/orders/tail": () => s.response });
    await main().findByRole("button", { name: PAUSE });
    await feed(() => {
      for (let i = 0; i < 510; i += 1) {
        s.push(changeFrame(`0-${i}`));
      }
    });
    await waitFor(() =>
      expect(
        main().getByRole("list", { name: "Events" }).children
      ).toHaveLength(500)
    );
    const items = main().getByRole("list", { name: "Events" }).children;
    expect(items[0]).toHaveTextContent("0-509");
    expect(items[499]).toHaveTextContent("0-10");
  });

  it("pause buffers and resume flushes", async () => {
    const s = sseStream();
    const { user } = await open({
      "GET /api/v1/pipelines/orders/tail": () => s.response,
    });
    await user.click(await main().findByRole("button", { name: PAUSE }));
    await feed(() => {
      s.push(changeFrame("0-1"));
      s.push(changeFrame("0-2"));
      s.push(changeFrame("0-3"));
    });
    expect(await main().findByText(BUFFERED)).toBeInTheDocument();
    expect(main().queryByText("0-3")).toBeNull();
    await user.click(main().getByRole("button", { name: RESUME }));
    const items = main().getByRole("list", { name: "Events" }).children;
    expect(items).toHaveLength(3);
    expect(items[0]).toHaveTextContent("0-3");
  });

  it("an end while paused flushes the buffered events", async () => {
    const s = sseStream();
    const { user } = await open({
      "GET /api/v1/pipelines/orders/tail": () => s.response,
    });
    await user.click(await main().findByRole("button", { name: PAUSE }));
    await feed(() => {
      s.push(changeFrame("0-1"));
      s.push(changeFrame("0-2"));
      s.push('event: end\ndata: {"reason":"limit"}\n\n');
    });
    expect(await main().findByText(ENDED)).toBeInTheDocument();
    const items = main().getByRole("list", { name: "Events" }).children;
    expect(items).toHaveLength(3);
    expect(items[1]).toHaveTextContent("0-2");
    expect(items[2]).toHaveTextContent("0-1");
  });

  it("lagged and end render inline notices", async () => {
    const s = sseStream();
    await open({ "GET /api/v1/pipelines/orders/tail": () => s.response });
    await main().findByRole("button", { name: PAUSE });
    await feed(() => {
      s.push(changeFrame("0-1"));
      s.push('event: lagged\ndata: {"dropped":120}\n\n');
      s.push('event: end\ndata: {"reason":"limit"}\n\n');
    });
    expect(await main().findByText(LAGGED)).toBeInTheDocument();
    expect(main().getByText(ENDED)).toBeInTheDocument();
    expect(main().getByText("0-1")).toBeInTheDocument();
  });

  it("filters pass table, op and limit", async () => {
    const urls: string[] = [];
    const { user } = await open({
      "GET /api/v1/pipelines/orders/tail": (req) => {
        urls.push(new URL(req.url).search);
        return sseStream().response;
      },
    });
    await waitFor(() => expect(urls).toEqual([""]));
    await user.type(
      main().getByRole("textbox", { name: TABLE }),
      "public.users"
    );
    await user.selectOptions(
      main().getByRole("combobox", { name: OP }),
      "insert"
    );
    await user.type(main().getByRole("spinbutton", { name: LIMIT }), "25");
    await user.click(main().getByRole("button", { name: APPLY }));
    await waitFor(() => expect(urls).toHaveLength(2));
    expect(urls[1]).toBe("?table=public.users&op=insert&limit=25");
  });

  it("shows a 429 as an error and does not reconnect", async () => {
    let hits = 0;
    await open({
      "GET /api/v1/pipelines/orders/tail": () => {
        hits += 1;
        return json({ title: "Too Many Requests", status: 429 }, 429);
      },
    });
    expect(await main().findByText(TOO_MANY)).toBeInTheDocument();
    await new Promise((r) => setTimeout(r, 50));
    expect(hits).toBe(1);
  });

  it("aborts the stream on unmount", async () => {
    let signal: AbortSignal | undefined;
    const s = sseStream();
    const { router } = await open({
      "GET /api/v1/pipelines/orders/tail": (req) => {
        ({ signal } = req);
        return s.response;
      },
    });
    await main().findByRole("button", { name: PAUSE });
    await act(async () => {
      await router.navigate({ to: "/" });
    });
    await waitFor(() => expect(signal?.aborted).toBe(true));
  });

  it("aborts after the page stays hidden for 60 s", async () => {
    let signal: AbortSignal | undefined;
    const s = sseStream();
    await open({
      "GET /api/v1/pipelines/orders/tail": (req) => {
        ({ signal } = req);
        return s.response;
      },
    });
    await main().findByRole("button", { name: PAUSE });
    vi.useFakeTimers();
    const hidden = (value: "hidden" | "visible") => {
      Object.defineProperty(document, "visibilityState", {
        value,
        configurable: true,
      });
      document.dispatchEvent(new Event("visibilitychange"));
    };
    act(() => hidden("hidden"));
    act(() => {
      vi.advanceTimersByTime(59_000);
    });
    expect(signal?.aborted).toBe(false);
    act(() => {
      vi.advanceTimersByTime(2000);
    });
    expect(signal?.aborted).toBe(true);
    act(() => hidden("visible"));
  });
});
