import { onlineManager } from "@tanstack/react-query";
import { act, screen, waitFor, within } from "@testing-library/react";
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
const STALE = /showing them as last read/iu;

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

  it("labels a replay that waits, and only that one", async () => {
    await list(operator, {
      "GET /api/v1/replays": () =>
        json([
          replay("rp-2", {
            state: "pending",
            waiting: {
              reason: "max_running",
              message: "as many replays of its pipeline run as may at once",
              since: "2026-12-01T10:00:00Z",
              attempts: null,
            },
          }),
          replay("rp-1"),
        ]),
    });
    await main().findByText("rp-1");
    const rows = main().getAllByRole("row");
    expect(rows[1]).toHaveTextContent("waits for its turn");
    expect(rows[2]).not.toHaveTextContent("wait");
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

const later = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe("a cancel's question", () => {
  it("keeps its error when the replay leaves the filtered list", async () => {
    let ended = false;
    const { user } = await list(
      operator,
      {
        "GET /api/v1/replays": () => json(ended ? [] : [replay("rp-1")]),
        "POST /api/v1/replays/rp-1/cancel": () => {
          ended = true;
          return json(
            {
              title: "Conflict",
              status: 409,
              detail: "replay already completed",
            },
            409
          );
        },
      },
      "?state=running"
    );
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    const dialog = within(await screen.findByRole("dialog"));
    await user.click(dialog.getByRole("button", { name: CONFIRM }));
    expect(
      await main().findByText("No replay matches these filters.")
    ).toBeInTheDocument();
    expect(dialog.getByRole("alert")).toHaveTextContent(
      "replay already completed"
    );
  });

  it("stays when a poll drops the row under it", async () => {
    const feed = { gone: false as boolean };
    const { user, queryClient } = await list(
      operator,
      {
        "GET /api/v1/replays": () => json(feed.gone ? [] : [replay("rp-1")]),
      },
      "?state=running"
    );
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    feed.gone = true;
    await act(() => queryClient.invalidateQueries({ queryKey: ["replays"] }));
    expect(screen.getByRole("dialog")).toHaveTextContent("Cancel rp-1?");
  });

  it("is not closed by another replay's cancel that answers late", async () => {
    let answer: (r: Response) => void = () => undefined;
    const { user } = await list(operator, {
      "GET /api/v1/replays": () => json([replay("rp-2"), replay("rp-1")]),
      "POST /api/v1/replays/rp-1/cancel": () =>
        new Promise<Response>((resolve) => {
          answer = resolve;
        }),
    });
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    const first = within(await screen.findByRole("dialog"));
    await user.click(first.getByRole("button", { name: CONFIRM }));
    await user.click(first.getByRole("button", { name: "Keep running" }));
    await user.click(main().getByRole("button", { name: "Cancel rp-2" }));
    expect(screen.getByRole("dialog")).toHaveTextContent("Cancel rp-2?");
    answer(json(replay("rp-1", { state: "cancelled" })));
    expect(await screen.findByText("rp-1 is cancelled")).toBeInTheDocument();
    expect(screen.getByRole("dialog")).toHaveTextContent("Cancel rp-2?");
  });

  it("fails at once when offline", async () => {
    const { user } = await list(operator, {
      "POST /api/v1/replays/rp-1/cancel": () => {
        throw new TypeError("Failed to fetch");
      },
    });
    await user.click(await main().findByRole("button", { name: CANCEL_1 }));
    const dialog = within(await screen.findByRole("dialog"));
    act(() => onlineManager.setOnline(false));
    try {
      await user.click(dialog.getByRole("button", { name: CONFIRM }));
      expect(await dialog.findByRole("alert")).toHaveTextContent(
        "Failed to fetch"
      );
    } finally {
      act(() => onlineManager.setOnline(true));
    }
  });
});

describe("loading and polling", () => {
  it("says that the pipeline of the filter is unknown", async () => {
    await list(
      operator,
      {
        "GET /api/v1/replays": () =>
          json({ title: "Not Found", status: 404 }, 404),
      },
      "?pipeline=ghost"
    );
    expect(
      await main().findByText('No pipeline has the id "ghost".')
    ).toBeInTheDocument();
  });

  it("says when a refresh fails, and keeps what it had", async () => {
    const api = { failing: false as boolean };
    const { queryClient } = await list(operator, {
      "GET /api/v1/replays": () =>
        api.failing
          ? json({ title: "Unavailable", status: 503 }, 503)
          : json([replay("rp-1")]),
    });
    await main().findByText("rp-1");
    api.failing = true;
    await act(() => queryClient.invalidateQueries({ queryKey: ["replays"] }));
    expect(await main().findByText(STALE)).toBeInTheDocument();
    expect(main().getByText("rp-1")).toBeInTheDocument();
  });

  it.each([
    ["an ended replay", () => json(replay("rp-1", { state: "completed" }))],
    ["a missing one", () => json({ title: "Not Found", status: 404 }, 404)],
  ])(
    "stops polling %s",
    async (_what, answer) => {
      let calls = 0;
      await detail(
        operator,
        {},
        {
          "GET /api/v1/replays/rp-1": () => {
            calls += 1;
            return answer();
          },
        }
      );
      await later(2500);
      expect(calls).toBe(1);
    },
    8000
  );

  it("shows a key value that is an object as its JSON", async () => {
    await detail(reader, {
      keys: [{ at: { micros: 1, offset_secs: 3600 } }],
      key_count: 1,
    });
    expect(
      await main().findByText('at={"micros":1,"offset_secs":3600}')
    ).toBeInTheDocument();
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

  it("says when the route decides where its changes go", async () => {
    await detail(operator, { target: "archive", routed_by: ["topic"] });
    expect(
      await main().findByText("archive (routed by topic)")
    ).toBeInTheDocument();
    expect(screen.getByRole("main")).toHaveTextContent(
      "same place as live ones"
    );
  });

  it("shows redacted keys as redacted, and the error to everyone", async () => {
    const body = replay("rp-1", {
      state: "failed",
      key_count: 2,
      error: { message: "the sink refused it", partition: 0, offset: 5 },
    });
    Reflect.deleteProperty(body, "keys");
    await detail(viewer, {}, { "GET /api/v1/replays/rp-1": () => json(body) });
    expect(
      await main().findByText("Partition 0, offset 5")
    ).toBeInTheDocument();
    expect(main().getAllByText(NEEDS_DATA)).toHaveLength(1);
    expect(main().getByText("the sink refused it")).toBeInTheDocument();
    expect(screen.getByRole("main")).toHaveTextContent("2 keys");
    expect(main().queryByRole("button", { name: CANCEL_1 })).toBeNull();
  });

  it("gives the API's warning as written", async () => {
    const warning =
      "no change was delivered: the keys may not match how the table's values are logged";
    await detail(operator, { state: "completed", warning });
    expect(await main().findByText(warning)).toBeInTheDocument();
  });

  it("says in full why a replay waits, since when, and how often it tried", async () => {
    const message =
      "the sink does not take its changes: they are sent again until it does (partition 0, kafka, retryable)";
    await detail(operator, {
      waiting: {
        reason: "sink",
        message,
        since: "2026-12-01T10:01:00Z",
        attempts: 7,
      },
    });
    const shown = await main().findByText(message, { exact: false });
    expect(shown.parentElement).toHaveTextContent("7 attempts in a row");
    expect(shown.parentElement?.querySelector("time")).toHaveAttribute(
      "datetime",
      "2026-12-01T10:01:00Z"
    );
  });

  it("shows no count of attempts when nothing was tried again", async () => {
    await detail(operator, {
      waiting: {
        reason: "paused",
        message: "its pipeline is paused",
        since: "2026-12-01T10:01:00Z",
        attempts: null,
      },
    });
    const shown = await main().findByText("its pipeline is paused", {
      exact: false,
    });
    expect(shown.parentElement).not.toHaveTextContent("attempt");
    expect(screen.getByRole("main")).not.toHaveTextContent("null");
  });

  it("shows what an at_most_once replay lost, and where", async () => {
    const lost: Parameters<typeof replay>[1] = {
      state: "cancelled",
      undelivered: 1023,
      undelivered_ranges: [
        { partition: 0, from: 0, to: 1000, changes: 1000 },
        { partition: 2, from: 40, to: 63, changes: 23 },
      ],
      next_step: "to send the rest, start a new replay",
    };
    await detail(operator, lost);
    const table = await main().findByRole("table", { name: "Undelivered" });
    const rows = within(table).getAllByRole("row");
    expect(rows).toHaveLength(3);
    expect(rows[2]).toHaveTextContent("40");
    expect(rows[2]).toHaveTextContent("63");
    expect(rows[2]).toHaveTextContent("23");
    expect(screen.getByRole("main")).toHaveTextContent("1,023 undelivered");
    // The API's text, which covers what was never sent too.
    expect(screen.getByTestId("next-step")).toHaveTextContent(
      "Next step: to send the rest, start a new replay."
    );
  });

  it("says that a replay just cancelled delivered at least what it shows", async () => {
    await detail(operator, { state: "cancelled", counts_final: false });
    await main().findByRole("table", { name: "Ranges" });
    expect(screen.getByRole("main")).toHaveTextContent(
      "at least 1,700 delivered"
    );
  });

  it("says nothing of undelivered changes when there are none", async () => {
    await detail(operator, {});
    await main().findByRole("table", { name: "Ranges" });
    expect(main().queryByRole("table", { name: "Undelivered" })).toBeNull();
    expect(screen.getByRole("main")).not.toHaveTextContent("undelivered");
    expect(screen.queryByTestId("next-step")).toBeNull();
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
