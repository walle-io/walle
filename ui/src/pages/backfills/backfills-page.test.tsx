import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../api/schema.gen";
import { json, operator, pipeline, source, viewer } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

type BackfillView = components["schemas"]["BackfillView"];
type RangeView = components["schemas"]["RangeView"];
type SourceStatus = components["schemas"]["SourceStatus"];
type Principal = components["schemas"]["Principal"];
type Handler = (req: Request) => Response | Promise<Response>;

const operatorReader: Principal = { ...operator, permissions: ["data:read"] };
const START_BUTTON = /^start backfill$/iu;
const START_SUBMIT = /^start$/iu;
const ADD = /^add$/iu;
const TABLE = /^table$/iu;
const SOURCE = /^source$/iu;
const STATE = /^state$/iu;
const FILTER = /^filter/iu;
const CANCEL_BF1 = /^cancel bf-1$/iu;
const CANCEL_CONFIRM = /^cancel backfill$/iu;
const NEEDS_DATA_READ = /needs data:read/iu;
const NEEDS_SCHEMA = /schema\.table/iu;
const POLL_NOTE = /within its poll interval/iu;
const PERCENT = /40%/u;
const ONE_SECOND_ROWS = /1,200/u;
const NEEDS_OPERATOR = /needs the operator role/iu;
const KEY_COLUMNS = /^key columns/iu;
const GAVE_UP = /gave up/iu;
const GAVE_UP_3 = /3 gave up/iu;
const LAST_2_OF_3 = /last 2 of 3/iu;
const PARALLEL = /^parallel ranges/iu;
const SHOW_RANGES = /^show ranges of bf-1$/iu;
const HIDE_RANGES = /^hide ranges of bf-1$/iu;
const RANGES_NEED_DATA = /bounds need data:read/iu;
const TWO_RANGES = /2 ranges/u;
const THROTTLED = /^throttled$/iu;
const SLOT_LAG_REASON = /slot_lag/u;
const TWO_OF_FOUR = /2 of 4 reads/u;
const PAUSED_BADGE = /^paused$/iu;
const LOG_BLOCKED = /log_blocked/u;

function backfill(id: string, over: Partial<BackfillView> = {}): BackfillView {
  return {
    id,
    source: "main",
    namespace: "public",
    table: "orders",
    filter: null,
    pipelines: null,
    initial: null,
    state: "running",
    key: null,
    key_source: null,
    key_columns: null,
    rows: 1200,
    chunks: 3,
    evicted: 0,
    parallelism: null,
    ranges: [],
    followups: 0,
    gave_up: { count: 0, recent_keys: [] },
    estimated_rows: 3000,
    error: null,
    created_at: "2026-11-29T10:00:00Z",
    updated_at: "2026-11-29T10:05:00Z",
    finished_at: null,
    ...over,
  };
}

function range(no: number, over: Partial<RangeView> = {}): RangeView {
  return {
    no,
    lo: null,
    hi: null,
    exhausted: false,
    rows: 0,
    chunks: 0,
    evicted: 0,
    followups: 0,
    gave_up: 0,
    ...over,
  };
}

/** The range as the API shows it without data:read: no bounds. */
function redacted(r: RangeView): RangeView {
  const copy = { ...r };
  Reflect.deleteProperty(copy, "lo");
  Reflect.deleteProperty(copy, "hi");
  return copy;
}

function throttled(over: Partial<SourceStatus> = {}): SourceStatus {
  return {
    ...source("main"),
    backfill_throttle: {
      state: "throttled",
      reasons: ["slot_lag"],
      limit: 2,
      max: 4,
      updated_at: "2026-11-29T10:05:00Z",
    },
    ...over,
  };
}

const main = () => within(screen.getByRole("main"));

function open(me: Principal, routes: Record<string, Handler> = {}, query = "") {
  return renderApp({
    path: `/backfills${query}`,
    me,
    routes: {
      "GET /api/v1/backfills": () => json([backfill("bf-1")]),
      "GET /api/v1/sources": () => json([source("main"), source("replica")]),
      "GET /api/v1/pipelines": () =>
        json([
          pipeline("orders-hook"),
          pipeline("audit"),
          { ...pipeline("replica-sink"), source: "replica" },
        ]),
      "GET /api/v1/sources/main/schemas": () =>
        json([
          { namespace: "public", table: "orders", version: 1 },
          { namespace: "public", table: "orders", version: 2 },
          { namespace: "public", table: "users", version: 1 },
        ]),
      "GET /api/v1/sources/replica/schemas": () =>
        json([{ namespace: "app", table: "events", version: 1 }]),
      ...routes,
    },
  });
}

async function openStartDialog(user: Awaited<ReturnType<typeof open>>["user"]) {
  await user.click(await main().findByRole("button", { name: START_BUTTON }));
  return await screen.findByRole("dialog");
}

describe("backfills page", () => {
  it("lists backfills with state, progress and timestamps, filtered by source and state", async () => {
    const seen: string[] = [];
    const { router, user } = await open(operator, {
      "GET /api/v1/backfills": (req) => {
        seen.push(new URL(req.url).search);
        return json([
          backfill("bf-1"),
          backfill("bf-2", {
            table: "users",
            state: "completed",
            rows: 90,
            estimated_rows: 90,
            finished_at: "2026-11-29T10:06:00Z",
          }),
        ]);
      },
    });
    expect(await main().findByText("bf-1")).toBeInTheDocument();
    expect(main().getByText("bf-2")).toBeInTheDocument();
    expect(main().getByText("public.orders")).toBeInTheDocument();
    const table = within(main().getByRole("table"));
    expect(table.getByText("running")).toBeInTheDocument();
    expect(table.getByText("completed")).toBeInTheDocument();
    expect(main().getByText(ONE_SECOND_ROWS)).toBeInTheDocument();
    expect(main().getByText(PERCENT)).toBeInTheDocument();
    expect(
      main().getAllByText((_, el) => el?.tagName === "TIME").length
    ).toBeGreaterThanOrEqual(3);
    expect(main().getByText(POLL_NOTE)).toBeInTheDocument();

    await user.selectOptions(main().getByLabelText(SOURCE), "replica");
    await user.selectOptions(main().getByLabelText(STATE), "running");
    await waitFor(() =>
      expect(router.state.location.search).toEqual({
        source: "replica",
        state: "running",
      })
    );
    await waitFor(() =>
      expect(seen.at(-1)).toContain("source=replica&state=running")
    );
  });

  it("reads the filters from the URL", async () => {
    const seen: string[] = [];
    await open(
      operator,
      {
        "GET /api/v1/backfills": (req) => {
          seen.push(new URL(req.url).search);
          return json([]);
        },
      },
      "?source=main&state=failed"
    );
    await waitFor(() => expect(seen.length).toBeGreaterThan(0));
    expect(seen[0]).toContain("source=main");
    expect(seen[0]).toContain("state=failed");
    expect(main().getByLabelText(STATE)).toHaveValue("failed");
  });

  it("shows needs data:read instead of a redacted filter", async () => {
    await open(operator, {
      "GET /api/v1/backfills": () =>
        json([
          { ...backfill("bf-1"), filter: undefined },
          backfill("bf-2", { filter: "id > 1000" }),
        ]),
    });
    expect(await main().findByText(NEEDS_DATA_READ)).toBeInTheDocument();
  });

  it("with data:read shows the filter text or all rows", async () => {
    await open(operatorReader, {
      "GET /api/v1/backfills": () =>
        json([
          backfill("bf-1", { filter: "id > 1000" }),
          backfill("bf-2", { filter: null }),
        ]),
    });
    expect(await main().findByText("id > 1000")).toBeInTheDocument();
    expect(main().getByText("all rows")).toBeInTheDocument();
    expect(main().queryByText(NEEDS_DATA_READ)).toBeNull();
  });

  it('start dialog suggests tables from schema history, accepts free text schema.table, rejects "orders" without a schema inline', async () => {
    const { user } = await open(operator);
    const dialog = await openStartDialog(user);
    await waitFor(() =>
      expect(dialog.querySelectorAll("datalist option")).toHaveLength(2)
    );
    const options = [...dialog.querySelectorAll("datalist option")].map((o) =>
      o.getAttribute("value")
    );
    expect(options).toEqual(["public.orders", "public.users"]);

    const input = within(dialog).getByLabelText(TABLE);
    await user.type(input, "orders");
    await user.click(within(dialog).getByRole("button", { name: ADD }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent(NEEDS_SCHEMA);
    expect(within(dialog).queryByText("orders")).toBeNull();

    await user.clear(input);
    await user.type(input, "billing.invoices");
    await user.click(within(dialog).getByRole("button", { name: ADD }));
    expect(within(dialog).queryByRole("alert")).toBeNull();
    expect(
      within(dialog).getByRole("button", { name: "Remove billing.invoices" })
    ).toBeInTheDocument();
  });

  it("start posts the request and shows one row per created backfill", async () => {
    const bodies: unknown[] = [];
    let rows: BackfillView[] = [];
    const { user } = await open(operator, {
      "GET /api/v1/backfills": () => json(rows),
      "POST /api/v1/backfills": async (req) => {
        bodies.push(await req.json());
        rows = [
          backfill("bf-3", { table: "orders", state: "pending" }),
          backfill("bf-4", { table: "users", state: "pending" }),
        ];
        return json(rows, 201);
      },
    });
    const dialog = await openStartDialog(user);
    const input = within(dialog).getByLabelText(TABLE);
    await user.type(input, "public.orders");
    await user.click(within(dialog).getByRole("button", { name: ADD }));
    await user.type(input, "public.users");
    await user.type(within(dialog).getByLabelText(FILTER), "id > 10");
    await user.click(
      within(dialog).getByRole("button", { name: START_SUBMIT })
    );
    await waitFor(() =>
      expect(bodies).toEqual([
        {
          source: "main",
          tables: ["public.orders", "public.users"],
          filter: "id > 10",
        },
      ])
    );
    expect(await main().findByText("bf-3")).toBeInTheDocument();
    expect(main().getByText("bf-4")).toBeInTheDocument();
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  it("start sends the declared key columns when filled", async () => {
    const bodies: unknown[] = [];
    const { user } = await open(operator, {
      "POST /api/v1/backfills": async (req) => {
        bodies.push(await req.json());
        return json([backfill("bf-6")], 201);
      },
    });
    const dialog = await openStartDialog(user);
    await user.type(within(dialog).getByLabelText(TABLE), "public.events");
    await user.type(
      within(dialog).getByLabelText(KEY_COLUMNS),
      " tenant , seq ,"
    );
    await user.click(
      within(dialog).getByRole("button", { name: START_SUBMIT })
    );
    await waitFor(() =>
      expect(bodies).toEqual([
        { source: "main", tables: ["public.events"], key: ["tenant", "seq"] },
      ])
    );
  });

  it("rows show where the key comes from", async () => {
    await open(operator, {
      "GET /api/v1/backfills": () =>
        json([
          backfill("bf-1", {
            key_source: "replica_identity",
            key_columns: ["id"],
          }),
          backfill("bf-2", {
            key: ["tenant", "seq"],
            state: "pending",
          }),
          backfill("bf-3", {
            key_source: "primary_key",
            key_columns: ["id"],
          }),
        ]),
    });
    expect(
      await main().findByText("replica identity index (id)")
    ).toBeInTheDocument();
    expect(main().getByText("declared (tenant, seq)")).toBeInTheDocument();
    expect(main().getByText("primary key (id)")).toBeInTheDocument();
  });

  it("pipelines are limited to the chosen source's pipelines", async () => {
    const bodies: unknown[] = [];
    const { user } = await open(operator, {
      "POST /api/v1/backfills": async (req) => {
        bodies.push(await req.json());
        return json([backfill("bf-5")], 201);
      },
    });
    const dialog = await openStartDialog(user);
    await within(dialog).findByLabelText("orders-hook");
    expect(within(dialog).getByLabelText("audit")).toBeInTheDocument();
    expect(within(dialog).queryByLabelText("replica-sink")).toBeNull();

    await user.selectOptions(within(dialog).getByLabelText(SOURCE), "replica");
    expect(within(dialog).getByLabelText("replica-sink")).toBeInTheDocument();
    expect(within(dialog).queryByLabelText("orders-hook")).toBeNull();

    await user.selectOptions(within(dialog).getByLabelText(SOURCE), "main");
    await user.click(within(dialog).getByLabelText("audit"));
    await user.type(within(dialog).getByLabelText(TABLE), "public.orders");
    await user.click(
      within(dialog).getByRole("button", { name: START_SUBMIT })
    );
    await waitFor(() =>
      expect(bodies).toEqual([
        { source: "main", tables: ["public.orders"], pipelines: ["audit"] },
      ])
    );
  });

  it("a 400 problem from start shows its detail in the dialog", async () => {
    const { user } = await open(operator, {
      "POST /api/v1/backfills": () =>
        json(
          {
            title: "Bad Request",
            status: 400,
            detail: "pipeline audit does not read source main",
          },
          400
        ),
    });
    const dialog = await openStartDialog(user);
    await user.type(within(dialog).getByLabelText(TABLE), "public.orders");
    await user.click(
      within(dialog).getByRole("button", { name: START_SUBMIT })
    );
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "pipeline audit does not read source main"
    );
    expect(screen.getByRole("dialog")).toBeInTheDocument();
  });

  it("cancel confirms and posts; only for pending or running", async () => {
    let cancelled = false;
    const calls: string[] = [];
    const { user } = await open(operator, {
      "GET /api/v1/backfills": () =>
        json([
          backfill("bf-1", { state: cancelled ? "cancelled" : "running" }),
          backfill("bf-2", { state: "pending" }),
          backfill("bf-3", { state: "completed" }),
          backfill("bf-4", { state: "failed", error: "no primary key" }),
        ]),
      "POST /api/v1/backfills/bf-1/cancel": () => {
        calls.push("bf-1");
        cancelled = true;
        return json(backfill("bf-1", { state: "cancelled" }));
      },
    });
    await main().findByText("bf-1");
    expect(
      main().getByRole("button", { name: "Cancel bf-2" })
    ).toBeInTheDocument();
    expect(main().queryByRole("button", { name: "Cancel bf-3" })).toBeNull();
    expect(main().queryByRole("button", { name: "Cancel bf-4" })).toBeNull();
    expect(main().getByText("no primary key")).toBeInTheDocument();

    await user.click(main().getByRole("button", { name: CANCEL_BF1 }));
    const dialog = await screen.findByRole("dialog");
    expect(calls).toEqual([]);
    await user.click(
      within(dialog).getByRole("button", { name: CANCEL_CONFIRM })
    );
    await waitFor(() => expect(calls).toEqual(["bf-1"]));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(
      await within(main().getByRole("table")).findByText("cancelled")
    ).toBeInTheDocument();
  });

  it("a failed cancel shows its detail in the dialog", async () => {
    const { user } = await open(operator, {
      "POST /api/v1/backfills/bf-1/cancel": () =>
        json(
          { title: "Conflict", status: 409, detail: "bf-1 already completed" },
          409
        ),
    });
    await user.click(await main().findByRole("button", { name: CANCEL_BF1 }));
    const dialog = await screen.findByRole("dialog");
    await user.click(
      within(dialog).getByRole("button", { name: CANCEL_CONFIRM })
    );
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "bf-1 already completed"
    );
  });

  it("viewers see start and cancel disabled", async () => {
    const { user } = await open(viewer);
    const start = await main().findByRole("button", { name: START_BUTTON });
    expect(start).toHaveAttribute("aria-disabled", "true");
    const cancel = main().getByRole("button", { name: CANCEL_BF1 });
    expect(cancel).toHaveAttribute("aria-disabled", "true");
    await user.click(start);
    await user.click(cancel);
    expect(screen.queryByRole("dialog")).toBeNull();
    await user.hover(start);
    expect((await screen.findAllByText(NEEDS_OPERATOR)).length).toBeGreaterThan(
      0
    );
  });

  it("shows the given-up count and an expandable list of the recent keys", async () => {
    const gaveUp = backfill("bf-1", {
      state: "completed",
      gave_up: { count: 3, recent_keys: [["7"], ["ada", null]] },
    });
    const { user } = await open(operatorReader, {
      "GET /api/v1/backfills": () => json([gaveUp]),
    });
    expect(await main().findByText(GAVE_UP_3)).toBeInTheDocument();
    expect(main().getByText(LAST_2_OF_3)).toBeInTheDocument();
    expect(main().getByText("(ada, NULL)")).not.toBeVisible();
    await user.click(main().getByText(GAVE_UP_3));
    expect(main().getByText("(7)")).toBeVisible();
    expect(main().getByText("(ada, NULL)")).toBeVisible();
  });

  it("shows nothing about given-up keys when there are none", async () => {
    await open(operator);
    expect(await main().findByText("bf-1")).toBeInTheDocument();
    expect(main().queryByText(GAVE_UP)).not.toBeInTheDocument();
  });

  it("shows only the given-up count without data:read", async () => {
    await open(viewer, {
      "GET /api/v1/backfills": () =>
        json([backfill("bf-1", { gave_up: { count: 3 } })]),
    });
    expect(await main().findByText(GAVE_UP_3)).toBeInTheDocument();
    expect(main().getByText(GAVE_UP_3).closest("details")).toBeNull();
  });

  it("start sends the parallel ranges when filled, and omits them when empty", async () => {
    const bodies: unknown[] = [];
    const { user } = await open(operator, {
      "POST /api/v1/backfills": async (req) => {
        bodies.push(await req.json());
        return json([backfill("bf-7")], 201);
      },
    });
    const dialog = await openStartDialog(user);
    await user.type(within(dialog).getByLabelText(TABLE), "public.events");
    const field = within(dialog).getByLabelText(PARALLEL);
    expect(field).toHaveAttribute("type", "number");
    expect(field).toHaveAttribute("min", "1");
    expect(field).toHaveAttribute("max", "64");
    await user.type(field, "8");
    await user.click(
      within(dialog).getByRole("button", { name: START_SUBMIT })
    );
    await waitFor(() =>
      expect(bodies).toEqual([
        { source: "main", tables: ["public.events"], parallelism: 8 },
      ])
    );
  });

  it("a row of several ranges expands to a table with each range's progress", async () => {
    const { user } = await open(operatorReader, {
      "GET /api/v1/backfills": () =>
        json([
          backfill("bf-1", {
            parallelism: 2,
            followups: 1,
            ranges: [
              range(0, {
                lo: null,
                hi: "1000",
                exhausted: true,
                rows: 900,
                chunks: 3,
                evicted: 4,
                followups: 1,
              }),
              range(1, { lo: "1000", hi: null, rows: 300, chunks: 1 }),
            ],
          }),
        ]),
    });
    expect(await main().findByText(TWO_RANGES)).toBeInTheDocument();
    expect(main().queryByRole("table", { name: "bf-1 ranges" })).toBeNull();
    await user.click(main().getByRole("button", { name: SHOW_RANGES }));
    const ranges = within(main().getByRole("table", { name: "bf-1 ranges" }));
    const rows = ranges.getAllByRole("row").slice(1) as [
      HTMLElement,
      HTMLElement,
    ];
    expect(rows).toHaveLength(2);
    expect(within(rows[0]).getByText("1000")).toBeInTheDocument();
    expect(within(rows[0]).getByText("900")).toBeInTheDocument();
    expect(within(rows[0]).getByText("re-reading")).toBeInTheDocument();
    expect(within(rows[1]).getByText("reading")).toBeInTheDocument();
    expect(within(rows[1]).getByText("300")).toBeInTheDocument();
    expect(main().getByText("1 pending follow-up")).toBeInTheDocument();
    await user.click(main().getByRole("button", { name: HIDE_RANGES }));
    expect(main().queryByRole("table", { name: "bf-1 ranges" })).toBeNull();
  });

  it("hides range bounds without data:read but keeps the counts", async () => {
    const { user } = await open(viewer, {
      "GET /api/v1/backfills": () =>
        json([
          backfill("bf-1", {
            ranges: [
              redacted(range(0, { rows: 900 })),
              redacted(range(1, { rows: 300, followups: 2 })),
            ],
          }),
        ]),
    });
    await user.click(await main().findByRole("button", { name: SHOW_RANGES }));
    const ranges = within(main().getByRole("table", { name: "bf-1 ranges" }));
    expect(ranges.getByText("900")).toBeInTheDocument();
    expect(ranges.getByText("300")).toBeInTheDocument();
    expect(main().getByText(RANGES_NEED_DATA)).toBeInTheDocument();
  });

  it("a backfill of one range has nothing to expand", async () => {
    await open(operator, {
      "GET /api/v1/backfills": () =>
        json([backfill("bf-1", { ranges: [range(0, { rows: 10 })] })]),
    });
    expect(await main().findByText("bf-1")).toBeInTheDocument();
    expect(main().queryByRole("button", { name: SHOW_RANGES })).toBeNull();
    expect(main().queryByText(TWO_RANGES)).toBeNull();
  });

  it("shows each source's throttle with its reasons, and nothing before the reader recorded one", async () => {
    await open(operator, {
      "GET /api/v1/sources": () =>
        json([
          throttled(),
          source("replica"),
          throttled({
            id: "third",
            backfill_throttle: {
              state: "paused",
              reasons: ["log_blocked"],
              limit: 0,
              max: 4,
              updated_at: "2026-11-29T10:05:00Z",
            },
          }),
        ]),
    });
    const strip = await main().findByRole("list", {
      name: "Backfill throttle",
    });
    const items = within(strip).getAllByRole("listitem") as [
      HTMLElement,
      HTMLElement,
    ];
    expect(items).toHaveLength(2);
    expect(within(items[0]).getByText("main")).toBeInTheDocument();
    expect(within(items[0]).getByText(THROTTLED)).toBeInTheDocument();
    expect(within(items[0]).getByText(SLOT_LAG_REASON)).toBeInTheDocument();
    expect(within(items[0]).getByText(TWO_OF_FOUR)).toBeInTheDocument();
    expect(within(items[1]).getByText(PAUSED_BADGE)).toBeInTheDocument();
    expect(within(items[1]).getByText(LOG_BLOCKED)).toBeInTheDocument();
  });

  it("shows a running throttle without reasons, and only the filtered source's", async () => {
    await open(
      operator,
      {
        "GET /api/v1/sources": () =>
          json([
            {
              ...source("main"),
              backfill_throttle: {
                state: "running",
                reasons: [],
                limit: 4,
                max: 4,
                updated_at: "2026-11-29T10:05:00Z",
              },
            },
            throttled({ id: "replica" }),
          ]),
      },
      "?source=main"
    );
    const strip = await main().findByRole("list", {
      name: "Backfill throttle",
    });
    const items = within(strip).getAllByRole("listitem") as [HTMLElement];
    expect(items).toHaveLength(1);
    expect(within(items[0]).getByText("Running")).toBeInTheDocument();
    expect(within(items[0]).queryByText(SLOT_LAG_REASON)).toBeNull();
  });
});
