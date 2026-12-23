import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { json, operator, pipeline, reader, viewer } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";
import { replay } from "./fixtures";

type Principal = Parameters<typeof renderApp>[0]["me"];
type Handler = (req: Request) => Response | Promise<Response>;

const main = () => within(screen.getByRole("main"));
const PIPELINE = /^pipeline$/iu;
const STATE = /^state$/iu;
const WHAT_IS = /sends entries of walle's log to the sink again/iu;
const KEEP = /log\.retention\.keep/u;
const LEFT = /1,200 of 3,000 entries left/u;
const UNKNOWN_LEFT = /entries left unknown, of 3,000/iu;
const CANCEL_1 = /^cancel rp-1$/iu;
const CONFIRM = /^cancel replay$/iu;
const STAYS = /already delivered stay delivered/iu;
const SOURCE_GONE =
  "source main of this replay is no longer in the config, so how far it is cannot be told";
const NEEDS_DATA = /needs data:read/iu;
const NOT_FOUND = /no page at this address/iu;

function list(me: Principal, routes: Record<string, Handler> = {}, query = "") {
  return renderApp({
    path: `/replays${query}`,
    me,
    routes: {
      "GET /api/v1/replays": () => json([replay("rp-1")]),
      "GET /api/v1/pipelines": () =>
        json([pipeline("orders"), pipeline("audit")]),
      ...routes,
    },
  });
}

function detail(
  me: Principal,
  body: Parameters<typeof replay>[1],
  routes: Record<string, Handler> = {}
) {
  return renderApp({
    path: "/replays/rp-1",
    me,
    routes: {
      "GET /api/v1/replays/rp-1": () => json(replay("rp-1", body)),
      ...routes,
    },
  });
}

describe("replays page", () => {
  it("lists replays in the API's order with progress, counters, target and times", async () => {
    await list(operator, {
      "GET /api/v1/replays": () =>
        json([
          replay("rp-2", {
            target: "warehouse",
            state: "completed",
            entries_left: 0,
            finished_at: "2026-12-01T11:00:00Z",
          }),
          replay("rp-1"),
        ]),
    });
    expect(await main().findByText("rp-1")).toBeInTheDocument();
    const rows = main().getAllByRole("row");
    expect(rows[1]).toHaveTextContent("rp-2");
    expect(rows[1]).toHaveTextContent("warehouse");
    expect(rows[1]).toHaveTextContent("completed");
    expect(rows[2]).toHaveTextContent("own sink");
    expect(rows[2]).toHaveTextContent(LEFT);
    expect(rows[2]).toHaveTextContent("1,700 delivered");
    expect(rows[2]).toHaveTextContent("90 filtered");
    expect(rows[2]).toHaveTextContent("10 skipped");
    expect(
      main().getByRole("progressbar", { name: "rp-1 progress" })
    ).toHaveAttribute("value", "60");
  });

  it("shows a replay whose progress is not known", async () => {
    await list(operator, {
      "GET /api/v1/replays": () =>
        json([
          replay("rp-1", {
            entries_left: null,
            held_entries: null,
            held_bytes: null,
            warning: SOURCE_GONE,
          }),
        ]),
    });
    expect(await main().findByText(UNKNOWN_LEFT)).toBeInTheDocument();
    expect(main().getByText(SOURCE_GONE)).toBeInTheDocument();
    expect(main().queryByRole("progressbar")).toBeNull();
  });

  it("filters by pipeline and state, kept in the URL", async () => {
    const seen: string[] = [];
    const { router, user } = await list(
      operator,
      {
        "GET /api/v1/replays": (req) => {
          seen.push(new URL(req.url).search);
          return json([]);
        },
      },
      "?state=failed"
    );
    await waitFor(() => expect(seen[0]).toBe("?state=failed"));
    await main().findByRole("option", { name: "audit" });
    await user.selectOptions(main().getByLabelText(PIPELINE), "audit");
    await user.selectOptions(main().getByLabelText(STATE), "running");
    await waitFor(() =>
      expect(router.state.location.search).toEqual({
        pipeline: "audit",
        state: "running",
      })
    );
    await waitFor(() =>
      expect(seen.at(-1)).toBe("?pipeline=audit&state=running")
    );
  });

  it("teaches what a replay is when there is none", async () => {
    await list(operator, { "GET /api/v1/replays": () => json([]) });
    expect(await main().findByText(WHAT_IS)).toBeInTheDocument();
    expect(main().getByText(KEEP)).toBeInTheDocument();
  });

  it("updates an open replay without a reload", async () => {
    let calls = 0;
    await list(operator, {
      "GET /api/v1/replays": () => {
        calls += 1;
        return json([replay("rp-1", calls > 1 ? { state: "completed" } : {})]);
      },
    });
    const table = () => within(main().getByRole("table"));
    expect(await main().findByText("rp-1")).toBeInTheDocument();
    expect(table().getByText("running")).toBeInTheDocument();
    await waitFor(
      () => expect(table().getByText("completed")).toBeInTheDocument(),
      { timeout: 4000 }
    );
  }, 8000);

  it("asks before a cancel, and after it says the replay is cancelled", async () => {
    let cancels = 0;
    const { user } = await list(operator, {
      "POST /api/v1/replays/rp-1/cancel": () => {
        cancels += 1;
        // Also the answer when someone else cancelled it first.
        return json(replay("rp-1", { state: "cancelled" }));
      },
    });
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    const dialog = within(await screen.findByRole("dialog"));
    expect(dialog.getByText(STAYS)).toBeInTheDocument();
    expect(cancels).toBe(0);
    await user.click(dialog.getByRole("button", { name: CONFIRM }));
    expect(await screen.findByText("rp-1 is cancelled")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(cancels).toBe(1);
  });

  it("says why a cancel of an ended replay changed nothing", async () => {
    const { user } = await list(operator, {
      "POST /api/v1/replays/rp-1/cancel": () =>
        json(
          {
            title: "Conflict",
            status: 409,
            detail: "replay already completed",
          },
          409
        ),
    });
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    const dialog = within(await screen.findByRole("dialog"));
    await user.click(dialog.getByRole("button", { name: CONFIRM }));
    expect(await dialog.findByRole("alert")).toHaveTextContent(
      "replay already completed"
    );
  });
});

describe("replay detail", () => {
  it("shows selection, ranges, counters, what is held, the error and who started it", async () => {
    await detail(reader, {
      state: "failed",
      tables: ["public.orders"],
      keys: [{ id: 42 }],
      key_count: 1,
      rate: 100,
      held_entries: 12,
      held_bytes: 2048,
      error: { message: "value too large", partition: 1, offset: 77 },
      finished_at: "2026-12-01T11:00:00Z",
    });
    // The loading state has the heading too: wait for the data.
    const ranges = within(await main().findByRole("table", { name: "Ranges" }));
    expect(main().getByRole("heading", { name: "rp-1" })).toBeInTheDocument();
    expect(ranges.getAllByRole("row")[1]).toHaveTextContent("003,0001,800");
    for (const text of [
      "failed",
      "2026-01-01T22:00:00.000000Z",
      "public.orders",
      "id=42",
      "100 per second",
      "token:operator",
      "value too large",
      "Partition 1, offset 77",
      "2 KiB",
    ]) {
      expect(screen.getByRole("main")).toHaveTextContent(text);
    }
    expect(main().queryByRole("button", { name: CANCEL_1 })).toBeNull();
  });

  it("shows a large integer key as the API wrote it", async () => {
    await detail(
      reader,
      {},
      {
        "GET /api/v1/replays/rp-1": () =>
          new Response(
            JSON.stringify(replay("rp-1", { key_count: 1 })).replace(
              '"keys":[]',
              '"keys":[{"id":9007199254740993}]'
            ),
            { headers: { "content-type": "application/json" } }
          ),
      }
    );
    expect(await main().findByText("id=9007199254740993")).toBeInTheDocument();
  });

  it("shows redacted keys and messages as redacted", async () => {
    const body = replay("rp-1", {
      state: "failed",
      key_count: 2,
      error: { partition: 0, offset: 5 },
    });
    Reflect.deleteProperty(body, "keys");
    await detail(viewer, {}, { "GET /api/v1/replays/rp-1": () => json(body) });
    expect(
      await main().findByText("Partition 0, offset 5")
    ).toBeInTheDocument();
    expect(main().getAllByText(NEEDS_DATA)).toHaveLength(2);
    expect(screen.getByRole("main")).toHaveTextContent("2 keys");
    expect(main().queryByRole("button", { name: CANCEL_1 })).toBeNull();
  });

  it("gives the API's warning as written", async () => {
    const warning =
      "no change was delivered: the keys may not match how the table's values are logged";
    await detail(operator, { state: "completed", warning });
    expect(await main().findByText(warning)).toBeInTheDocument();
  });

  it("shows unknown progress of a source the config no longer has", async () => {
    await detail(operator, {
      delivery: null,
      entries_left: null,
      held_entries: null,
      held_bytes: null,
      ranges: [{ partition: 0, from: 0, to: 3000, cursor: null }],
      warning: SOURCE_GONE,
    });
    expect(await main().findByText(UNKNOWN_LEFT)).toBeInTheDocument();
    expect(main().getByText(SOURCE_GONE)).toBeInTheDocument();
    expect(screen.getByRole("main")).not.toHaveTextContent("null");
  });

  it("offers cancel for an open replay", async () => {
    const { user } = await detail(operator, {});
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    expect(await screen.findByRole("dialog")).toHaveTextContent(STAYS);
  });

  it("says when there is no such replay", async () => {
    await detail(
      operator,
      {},
      {
        "GET /api/v1/replays/rp-1": () =>
          json({ title: "Not Found", status: 404 }, 404),
      }
    );
    expect(
      await main().findByRole("heading", { name: NOT_FOUND })
    ).toBeInTheDocument();
  });
});
