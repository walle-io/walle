import { onlineManager } from "@tanstack/react-query";
import {
  act,
  fireEvent,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { json, operator, pipeline, viewer } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";
import { replay } from "./fixtures";

type Handler = (req: Request) => Response | Promise<Response>;

const zone = process.env.TZ;
beforeEach(() => {
  process.env.TZ = "Europe/Berlin";
});
afterEach(() => {
  process.env.TZ = zone;
});

const START = /^start replay$/iu;
const PREVIEW = /^preview$/iu;
const LEFT = /^preview what is left$/iu;
const SINCE = /^since$/iu;
const UNTIL = /^until/iu;
const OFFSETS = /^offset ranges$/iu;
const TABLE = /^table$/iu;
const ADD = /^add table$/iu;
const RATE = /^rate/iu;
const TARGET = /^target$/iu;
const ORDERING = /old value after a newer one/iu;
const BEFORE_FILTERS = /before the table, key and pipeline filters/iu;
const CHECK_LIST = /check the list of replays before trying again/iu;
const NOT_LOADED = /could not be loaded/iu;
const CHANGED = /changed since/iu;
const TICK = /tick/iu;
const NEEDS_ONE_TABLE = /exactly one table/iu;
const NEEDS_SINCE = /enter a start time/iu;
const NEEDS_RANGE = /partition and a first offset/iu;
const SKIPPED_HOUR = /does not exist/iu;
const KEEP_ZERO = /log\.retention\.keep is 0/u;
const PAUSED = /replay waits until it is resumed/iu;

const PREVIEWED = {
  ranges: [
    { partition: 0, from: 0, to: 4 },
    { partition: 1, from: 2, to: 4 },
  ],
  max_entries: 6,
  routed_by: [] as string[],
};

function schema(over: { name: string; type_name: string; key: boolean }[]) {
  return [
    {
      namespace: "public",
      table: "orders",
      version: 1,
      first_position: "0/10:0",
      last_position: "0/10:0",
      columns: over.map((c) => ({
        name: c.name,
        type_name: c.type_name,
        nullable: false,
        primary_key: c.key,
      })),
    },
  ];
}

/** Pipeline `orders` with two replay targets. */
const withTargets = {
  ...pipeline("orders"),
  replay_targets: [
    { name: "archive", kind: "kafka", delivery: "exactly_once", routed_by: [] },
    {
      name: "warehouse",
      kind: "webhook",
      delivery: "at_least_once",
      routed_by: [],
    },
  ],
};
const TARGETS: Record<string, Handler> = {
  "GET /api/v1/pipelines": () => json([withTargets]),
};

interface Sent {
  body: Record<string, unknown>;
  raw: string;
}

async function open(
  answer: (body: Record<string, unknown>) => Response | Promise<Response> = (
    body
  ) => (body.dry_run ? json(PREVIEWED) : json(replay("rp-9"), 201)),
  routes: Record<string, Handler> = {}
) {
  const sent: Sent[] = [];
  const view = await renderApp({
    path: "/replays",
    me: operator,
    routes: {
      "GET /api/v1/replays": () => json([]),
      "GET /api/v1/replays/rp-9": () => json(replay("rp-9")),
      "GET /api/v1/pipelines": () => json([pipeline("orders")]),
      "GET /api/v1/sources/main/schemas": () =>
        json(schema([{ name: "id", type_name: "int8", key: true }])),
      "POST /api/v1/pipelines/orders/replays": async (req) => {
        const raw = await req.text();
        const body = JSON.parse(raw) as Record<string, unknown>;
        sent.push({ body, raw });
        return await answer(body);
      },
      ...routes,
    },
  });
  const main = within(screen.getByRole("main"));
  await view.user.click(
    await main.findByRole("button", { name: START }, { timeout: 3000 })
  );
  const dialog = within(await screen.findByRole("dialog"));
  await dialog.findByRole("option", { name: "orders" });
  return { ...view, dialog, sent };
}

type Opened = Awaited<ReturnType<typeof open>>;

function type(dialog: Opened["dialog"], label: RegExp | string, value: string) {
  fireEvent.change(dialog.getByLabelText(label), { target: { value } });
}

async function preview({ user, dialog }: Opened) {
  await user.click(dialog.getByRole("button", { name: PREVIEW }));
}

const startButton = (dialog: Opened["dialog"]) =>
  dialog.queryByRole("button", { name: START });

async function addTable({ user, dialog }: Opened, name: string) {
  type(dialog, TABLE, name);
  await user.click(dialog.getByRole("button", { name: ADD }));
}

describe("start replay dialog", () => {
  it("says before anything that replayed changes go out beside live ones, and where", async () => {
    const { dialog, user } = await open(undefined, TARGETS);
    expect(dialog.getByText(ORDERING)).toBeInTheDocument();
    expect(dialog.getByTestId("replay-destination")).toHaveTextContent(
      "the pipeline's own stdout sink"
    );
    await user.selectOptions(dialog.getByLabelText(TARGET), "warehouse");
    expect(dialog.getByTestId("replay-destination")).toHaveTextContent(
      'the replay target "warehouse"'
    );
  });

  it("does not name a target whose address the route replaces as the destination", async () => {
    const { dialog, user } = await open(undefined, {
      "GET /api/v1/pipelines": () =>
        json([
          {
            ...pipeline("orders"),
            replay_targets: [
              {
                name: "archive",
                kind: "kafka",
                delivery: "at_least_once",
                routed_by: ["topic"],
              },
            ],
          },
        ]),
    });
    await user.selectOptions(await dialog.findByLabelText(TARGET), "archive");
    const told = dialog.getByTestId("replay-destination");
    expect(told).toHaveTextContent("where the pipeline's route says");
    expect(told).toHaveTextContent("topic");
    expect(told).not.toHaveTextContent("archive");
  });

  it("advises to order by offset, never by position", async () => {
    const { dialog } = await open();
    const advice = dialog.getByText(ORDERING);
    expect(advice).toHaveTextContent("Order by offset");
    expect(advice).toHaveTextContent("output_index");
    expect(advice).not.toHaveTextContent("position");
  });

  it("says before the start when the route decides where changes go", async () => {
    let routed_by = ["topic"];
    const view = await open(() => json({ ...PREVIEWED, routed_by }), TARGETS);
    const { dialog, user } = view;
    await user.selectOptions(dialog.getByLabelText(TARGET), "archive");
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    const told = await dialog.findByTestId("replay-routed");
    expect(told).toHaveTextContent("route sets topic");
    expect(told).toHaveTextContent("same place as live ones");
    expect(startButton(dialog)).toBeInTheDocument();
    routed_by = [];
    await preview(view);
    await waitFor(() =>
      expect(dialog.queryByTestId("replay-routed")).toBeNull()
    );
  });

  it("closes on Close and gives focus back to the button that opened it", async () => {
    const { dialog, user } = await open();
    await user.click(
      dialog.getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement
    );
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(
      within(screen.getByRole("main")).getByRole("button", { name: START })
    ).toHaveFocus();
  });

  it("says that a paused pipeline's replay waits", async () => {
    const { dialog } = await open(undefined, {
      "GET /api/v1/pipelines": () => json([pipeline("orders", "paused")]),
    });
    expect(await dialog.findByText(PAUSED)).toBeInTheDocument();
  });

  it("previews first, then starts the time range as previewed", async () => {
    const view = await open();
    const { dialog, sent, user, router } = view;
    expect(startButton(dialog)).not.toBeInTheDocument();
    expect(dialog.getByText("Europe/Berlin", { exact: false })).toBeVisible();
    type(dialog, SINCE, "2026-01-02T00:00");
    type(dialog, UNTIL, "2026-07-02T00:00");
    expect(dialog.getByText("2026-01-01T23:00:00Z")).toBeInTheDocument();
    expect(dialog.getByText("2026-07-01T22:00:00Z")).toBeInTheDocument();
    await preview(view);
    expect(await dialog.findByText(BEFORE_FILTERS)).toBeInTheDocument();
    const table = within(dialog.getByRole("table", { name: "Preview" }));
    expect(table.getAllByRole("row")).toHaveLength(3);
    await user.click(dialog.getByRole("button", { name: START }));
    await waitFor(() => expect(sent).toHaveLength(2));
    const wanted = {
      since: "2026-01-02T00:00:00+01:00",
      until: "2026-07-02T00:00:00+02:00",
    };
    expect(sent[0]?.body).toEqual({ ...wanted, dry_run: true });
    expect(sent[1]?.body).toEqual(wanted);
    await waitFor(() =>
      expect(router.state.location.pathname).toBe("/replays/rp-9")
    );
  });

  it("sends offset ranges and never a time with them", async () => {
    const view = await open(undefined, TARGETS);
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await user.click(dialog.getByRole("radio", { name: OFFSETS }));
    type(dialog, "Range 1 partition", "0");
    type(dialog, "Range 1 first offset", "10");
    type(dialog, "Range 1 end offset", "20");
    await user.click(dialog.getByRole("button", { name: "Add range" }));
    type(dialog, "Range 2 partition", "1");
    type(dialog, "Range 2 first offset", "0");
    type(dialog, TARGET, "warehouse");
    type(dialog, RATE, "100");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    expect(sent[0]?.body).toEqual({
      ranges: [
        { partition: 0, from: 10, to: 20 },
        { partition: 1, from: 0 },
      ],
      target: "warehouse",
      rate: 100,
      dry_run: true,
    });
  });

  it("refuses a selection with nothing in it, without a request", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent(NEEDS_SINCE);
    await user.click(dialog.getByRole("radio", { name: OFFSETS }));
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent(NEEDS_RANGE);
    expect(sent).toHaveLength(0);
  });

  it("refuses a time the clocks skipped, and lets a repeated one be chosen", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-03-29T02:30");
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent(SKIPPED_HOUR);
    expect(sent).toHaveLength(0);

    type(dialog, SINCE, "2026-10-25T02:30");
    type(dialog, UNTIL, "2026-10-25T02:30");
    // The widest range by default: the first 02:30 to the second.
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    expect(sent[0]?.body).toMatchObject({
      since: "2026-10-25T02:30:00+02:00",
      until: "2026-10-25T02:30:00+01:00",
    });
    await user.selectOptions(
      dialog.getByLabelText("Which 02:30 for since"),
      "+01:00"
    );
    expect(startButton(dialog)).not.toBeInTheDocument();
    type(dialog, UNTIL, "");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1]?.body.since).toBe("2026-10-25T02:30:00+01:00");
  });

  it("needs exactly one table for keys", async () => {
    const view = await open();
    const { dialog, sent } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Key 1 id"), "42");
    await addTable(view, "public.users");
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent(NEEDS_ONE_TABLE);
    expect(sent).toHaveLength(0);
  });

  it("does not leave out a table or a key that was typed", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    type(dialog, TABLE, "public.orders");
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent("not added yet");
    await user.click(dialog.getByRole("button", { name: ADD }));
    type(dialog, await dialogLabel(dialog, "Key 1 id"), "42");
    await user.click(
      dialog.getByRole("checkbox", { name: "Enter keys as JSON" })
    );
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent("not sent");
    expect(sent).toHaveLength(0);
  });

  it("keeps a large integer key exactly, from a field and from JSON", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Key 1 id"), "9007199254740993");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    expect(sent[0]?.body).toMatchObject({
      tables: ["public.orders"],
      keys: [{ id: "9007199254740993" }],
    });
    type(dialog, "Key 1 id", "");
    await user.click(
      dialog.getByRole("checkbox", { name: "Enter keys as JSON" })
    );
    type(
      dialog,
      "Keys (JSON)",
      '[{"id": 9007199254740993}, {"id": 18446744073709551615}]'
    );
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1]?.raw).toContain(
      '[{"id": 9007199254740993}, {"id": 18446744073709551615}]'
    );
  });

  it("falls back to JSON keys without a schema, and checks its shape", async () => {
    const view = await open(undefined, {
      "GET /api/v1/sources/main/schemas": () => json([]),
    });
    const { dialog, sent } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Keys (JSON)"), '{"id": 1}');
    await preview(view);
    expect(dialog.getByRole("alert")).toHaveTextContent("array of objects");
    expect(sent).toHaveLength(0);
  });

  it("drops the preview when a field changes", async () => {
    const view = await open();
    const { dialog } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    expect(startButton(dialog)).toBeInTheDocument();
    type(dialog, RATE, "5");
    expect(startButton(dialog)).not.toBeInTheDocument();
    expect(dialog.queryByText(BEFORE_FILTERS)).not.toBeInTheDocument();
    type(dialog, RATE, "");
    expect(startButton(dialog)).not.toBeInTheDocument();
  });

  it("does not show a preview that answers after a field changed", async () => {
    let release: (r: Response) => void = () => undefined;
    const view = await open(
      () =>
        new Promise<Response>((resolve) => {
          release = resolve;
        })
    );
    const { dialog, sent } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(1));
    type(dialog, RATE, "5");
    release(json(PREVIEWED));
    await waitFor(() =>
      expect(dialog.getByRole("button", { name: PREVIEW })).not.toHaveAttribute(
        "aria-busy"
      )
    );
    expect(startButton(dialog)).not.toBeInTheDocument();
  });

  it("starts one replay for a double click", async () => {
    let release: (r: Response) => void = () => undefined;
    const view = await open((body) =>
      body.dry_run
        ? json(PREVIEWED)
        : new Promise<Response>((resolve) => {
            release = resolve;
          })
    );
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    const button = await dialog.findByRole("button", { name: START });
    fireEvent.click(button);
    fireEvent.click(button);
    await user.dblClick(button);
    release(json(replay("rp-9"), 201));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(sent.filter((s) => !s.body.dry_run)).toHaveLength(1);
  });

  it("after a 503 says to check the list, and does not send again", async () => {
    const view = await open((body) =>
      body.dry_run
        ? json(PREVIEWED)
        : json(
            {
              title: "Service Unavailable",
              status: 503,
              detail: "replay store unavailable",
            },
            503
          )
    );
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await user.click(await dialog.findByRole("button", { name: START }));
    expect(await dialog.findByRole("alert")).toHaveTextContent(CHECK_LIST);
    expect(startButton(dialog)).not.toBeInTheDocument();
    expect(sent).toHaveLength(2);
  });

  it("keeps the warning when a field changed while the start was sent", async () => {
    let release: (r: Response) => void = () => undefined;
    const view = await open((body) =>
      body.dry_run
        ? json(PREVIEWED)
        : new Promise<Response>((resolve) => {
            release = resolve;
          })
    );
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await user.click(await dialog.findByRole("button", { name: START }));
    await waitFor(() => expect(sent).toHaveLength(2));
    type(dialog, RATE, "5");
    release(json({ title: "Service Unavailable", status: 503 }, 503));
    expect(await dialog.findByRole("alert")).toHaveTextContent(CHECK_LIST);
  });

  it("still tells of an unclear start after the dialog was closed", async () => {
    let release: (r: Response) => void = () => undefined;
    const view = await open((body) =>
      body.dry_run
        ? json(PREVIEWED)
        : new Promise<Response>((resolve) => {
            release = resolve;
          })
    );
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await user.click(await dialog.findByRole("button", { name: START }));
    await waitFor(() => expect(sent).toHaveLength(2));
    await user.keyboard("{Escape}");
    await user.click(
      dialog.getAllByRole("button", { name: "Close" }).at(-1) as HTMLElement
    );
    expect(screen.queryByRole("dialog")).toBeNull();
    release(json({ title: "Service Unavailable", status: 503 }, 503));
    expect(
      (await screen.findAllByText("The replay may have been created")).length
    ).toBeGreaterThan(0);
  });

  it("says the same when the start gets no answer at all", async () => {
    const view = await open((body) => {
      if (body.dry_run) {
        return json(PREVIEWED);
      }
      throw new TypeError("Failed to fetch");
    });
    const { dialog, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await user.click(await dialog.findByRole("button", { name: START }));
    expect(await dialog.findByRole("alert")).toHaveTextContent(CHECK_LIST);
  });

  it("shows each trimmed partition and offers what is left", async () => {
    const view = await open((body) =>
      body.from_log_start
        ? json(
            body.dry_run ? PREVIEWED : replay("rp-9"),
            body.dry_run ? 200 : 201
          )
        : json(
            {
              title: "Conflict",
              status: 409,
              code: "replay_range_trimmed",
              detail:
                "partition 0: offset 1 was trimmed; log.retention.keep is 0, so delivered entries are deleted at once: it must be set before the changes to replay are delivered",
              partitions: [
                { partition: 0, deleted: true, from: 1, start: 2 },
                { partition: 3, deleted: true, from: 4, start: 9 },
              ],
            },
            409
          )
    );
    const { dialog, sent, user } = view;
    await user.click(dialog.getByRole("radio", { name: OFFSETS }));
    type(dialog, "Range 1 partition", "0");
    type(dialog, "Range 1 first offset", "1");
    await preview(view);
    const table = within(
      await dialog.findByRole("table", { name: "Trimmed partitions" })
    );
    expect(table.getAllByRole("row").map((r) => r.textContent)).toEqual([
      expect.stringContaining("Partition"),
      "0offset 12",
      "3offset 49",
    ]);
    expect(dialog.getByText(KEEP_ZERO)).toBeInTheDocument();
    expect(startButton(dialog)).not.toBeInTheDocument();
    await user.click(dialog.getByRole("button", { name: LEFT }));
    await dialog.findByText(BEFORE_FILTERS);
    expect(sent[1]?.body).toMatchObject({
      from_log_start: true,
      dry_run: true,
    });
    await user.click(dialog.getByRole("button", { name: START }));
    await waitFor(() => expect(sent).toHaveLength(3));
    expect(sent[2]?.body.from_log_start).toBe(true);
  });

  it("forgets the consent to skip trimmed entries when the selection changes", async () => {
    const view = await open((body) =>
      body.from_log_start
        ? json(PREVIEWED)
        : json(
            {
              title: "Conflict",
              status: 409,
              code: "replay_range_trimmed",
              detail: "trimmed",
              partitions: [
                {
                  partition: 0,
                  deleted: false,
                  start: 2,
                  oldest_append_at: "2026-01-05T00:00:00.000000Z",
                },
              ],
            },
            409
          )
    );
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    const table = await dialog.findByRole("table", {
      name: "Trimmed partitions",
    });
    expect(table).toHaveTextContent("since 2026-01-01T23:00:00Z");
    expect(table).toHaveTextContent("possibly");
    expect(dialog.getByRole("alert")).toHaveTextContent(
      "Part of this selection may have been deleted from the log. Nothing was started."
    );
    expect(table).toHaveTextContent("2026-01-05T00:00:00.000000Z");
    await user.click(dialog.getByRole("button", { name: LEFT }));
    await dialog.findByText(BEFORE_FILTERS);
    type(dialog, SINCE, "2026-01-01T00:00");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(3));
    expect(sent[2]?.body.from_log_start).toBeUndefined();
  });

  it("shows the API's refusal of a preview", async () => {
    const view = await open(() =>
      json(
        {
          title: "Unprocessable Entity",
          status: 422,
          code: "replay_empty",
          detail: "nothing in the log matches",
        },
        422
      )
    );
    const { dialog } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    expect(await dialog.findByRole("alert")).toHaveTextContent(
      "nothing in the log matches"
    );
  });

  it("puts nothing of a key in the URL, storage or the console", async () => {
    const spies = (["log", "info", "warn", "error", "debug"] as const).map(
      (level) => vi.spyOn(console, level)
    );
    const view = await open();
    const { dialog, router, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Key 1 id"), "77007700");
    await preview(view);
    await user.click(await dialog.findByRole("button", { name: START }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(router.state.location.href).not.toContain("77007700");
    expect(JSON.stringify({ ...localStorage })).not.toContain("77007700");
    expect(JSON.stringify({ ...sessionStorage })).not.toContain("77007700");
    for (const spy of spies) {
      expect(JSON.stringify(spy.mock.calls)).not.toContain("77007700");
    }
  });

  it("is not offered to a viewer", async () => {
    await renderApp({
      path: "/replays",
      me: viewer,
      routes: { "GET /api/v1/replays": () => json([replay("rp-1")]) },
    });
    const main = within(screen.getByRole("main"));
    expect(await main.findByText("rp-1")).toBeInTheDocument();
    expect(main.queryByRole("button", { name: START })).toBeNull();
    expect(main.queryByRole("button", { name: "Cancel rp-1" })).toBeNull();
  });
});

/** The label once it is there: the key fields come with the schema. */
async function dialogLabel(dialog: Opened["dialog"], label: string) {
  await dialog.findByLabelText(label);
  return label;
}

const TWO_COLUMNS = schema([
  { name: "tenant_id", type_name: "uuid", key: true },
  { name: "id", type_name: "int8", key: true },
]);

const alertText = (dialog: Opened["dialog"]) => dialog.getByRole("alert");

async function withKey(view: Opened, value = "42") {
  type(view.dialog, SINCE, "2026-01-02T00:00");
  await addTable(view, "public.orders");
  type(view.dialog, await dialogLabel(view.dialog, "Key 1 id"), value);
}

/** What a refetch of the schema history brings while the dialog is open. */
const refetched = (view: Opened, versions: unknown) =>
  act(() => {
    view.queryClient.setQueryData(["replay-schemas", "main"], versions);
  });

describe("typed keys are sent or refused", () => {
  it("keeps JSON keys typed before the schema was there", async () => {
    const view = await open(undefined, {
      "GET /api/v1/sources/main/schemas": () => json([]),
    });
    const { dialog, sent } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Keys (JSON)"), '[{"id": 7}]');
    await refetched(
      view,
      schema([{ name: "id", type_name: "int8", key: true }])
    );
    expect(dialog.getByLabelText("Keys (JSON)")).toHaveValue('[{"id": 7}]');
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0]?.raw).toContain('"keys":[{"id": 7}]');
  });

  it("refuses filled fields whose key columns have changed", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    await withKey(view);
    await refetched(view, TWO_COLUMNS);
    expect(dialog.getByLabelText("Key 1 id")).toHaveValue("42");
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("key columns");
    expect(sent).toHaveLength(0);
    await user.click(dialog.getByRole("button", { name: "Clear keys" }));
    expect(dialog.getByLabelText("Key 1 tenant_id")).toHaveValue("");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0]?.body.keys).toBeUndefined();
  });

  it("refuses an empty list typed as keys", async () => {
    const view = await open(undefined, {
      "GET /api/v1/sources/main/schemas": () => json([]),
    });
    const { dialog, sent } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Keys (JSON)"), "[]");
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("selects no key");
    expect(sent).toHaveLength(0);
  });

  it("refuses keys after their table left the list", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    await withKey(view);
    await user.click(
      dialog.getByRole("button", { name: "Remove public.orders" })
    );
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("exactly one table");
    await addTable(view, "public.users");
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("typed for public.orders");
    expect(sent).toHaveLength(0);
  });

  it("refuses keys typed in one way while the other is shown", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    await dialog.findByLabelText("Key 1 id");
    const box = () =>
      dialog.getByRole("checkbox", { name: "Enter keys as JSON" });
    await user.click(box());
    type(dialog, "Keys (JSON)", '[{"id": 7}]');
    await user.click(box());
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("JSON");
    type(dialog, "Key 1 id", "8");
    await user.click(box());
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("both");
    expect(sent).toHaveLength(0);
  });

  it("keeps tables and keys when the pipeline changes", async () => {
    const view = await open(undefined, {
      "GET /api/v1/pipelines": () =>
        json([pipeline("orders"), pipeline("audit")]),
    });
    const { dialog, user } = view;
    await withKey(view);
    await user.selectOptions(dialog.getByLabelText("Pipeline"), "audit");
    expect(
      dialog.getByRole("button", { name: "Remove public.orders" })
    ).toBeInTheDocument();
    expect(dialog.getByLabelText("Key 1 id")).toHaveValue("42");
  });

  it("removes a key row, and says how to give an empty value", async () => {
    const view = await open(undefined, {
      "GET /api/v1/sources/main/schemas": () => json(TWO_COLUMNS),
    });
    const { dialog, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Key 1 id"), "1");
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("NULL value needs JSON");
    await user.click(dialog.getByRole("button", { name: "Add key" }));
    await user.click(dialog.getByRole("button", { name: "Remove key 1" }));
    expect(dialog.getByLabelText("Key 1 id")).toHaveValue("");
  });

  it("shows the tables and the number of keys that will be sent", async () => {
    const view = await open();
    const { dialog } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    const sending = () =>
      dialog.findByRole("region", { name: "What would be replayed" });
    expect(await sending()).toHaveTextContent(
      "Tables: every table the pipeline selects"
    );
    expect(await sending()).toHaveTextContent("Keys: every key");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Key 1 id"), "42");
    await preview(view);
    await waitFor(async () =>
      expect(await sending()).toHaveTextContent("Tables: public.orders")
    );
    expect(await sending()).toHaveTextContent("Keys: 1 key");
  });

  it("sends a decimal and a large integer as they were typed", async () => {
    const view = await open(undefined, {
      "GET /api/v1/sources/main/schemas": () =>
        json(
          schema([
            { name: "amount", type_name: "numeric", key: true },
            { name: "id", type_name: "int8", key: true },
          ])
        ),
    });
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    type(dialog, await dialogLabel(dialog, "Key 1 amount"), "1.10");
    type(dialog, "Key 1 id", "9007199254740993");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0]?.raw).toContain(
      '"keys":[{"amount":"1.10","id":"9007199254740993"}]'
    );
    await user.click(dialog.getByRole("button", { name: "Clear keys" }));
    await user.click(
      dialog.getByRole("checkbox", { name: "Enter keys as JSON" })
    );
    const typed = '[{"amount": 1.10, "id": 9007199254740993}]';
    type(dialog, "Keys (JSON)", typed);
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1]?.raw).toContain(`"keys":${typed}`);
  });
});

/** What a browser says of a date field with a missing part; its value stays empty. */
function partly(input: HTMLElement) {
  Object.defineProperty(input, "validity", {
    configurable: true,
    value: { badInput: true },
  });
}

describe("a partly filled time", () => {
  it("is refused at preview, for the end and for the start", async () => {
    const view = await open();
    const { dialog, sent } = view;
    partly(dialog.getByLabelText(SINCE));
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent(
      "Complete the start time, or clear it"
    );
    type(dialog, SINCE, "2026-01-02T00:00");
    Reflect.deleteProperty(dialog.getByLabelText(SINCE), "validity");
    partly(dialog.getByLabelText(UNTIL));
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent(
      "Complete the end time, or clear it"
    );
    expect(sent).toHaveLength(0);
  });

  it("is refused at start when it was typed after the preview", async () => {
    const view = await open();
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    partly(dialog.getByLabelText(UNTIL));
    await user.click(dialog.getByRole("button", { name: START }));
    expect(alertText(dialog)).toHaveTextContent(
      "Complete the end time, or clear it"
    );
    expect(sent).toHaveLength(1);
  });
});

describe("offline", () => {
  afterEach(() => act(() => onlineManager.setOnline(true)));

  const offline = () => act(() => onlineManager.setOnline(false));

  it("fails a preview and a start at once, and sends nothing later", async () => {
    const net = { gone: false as boolean };
    const view = await open((body) => {
      if (net.gone) {
        throw new TypeError("Failed to fetch");
      }
      return body.dry_run ? json(PREVIEWED) : json(replay("rp-9"), 201);
    });
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    net.gone = true;
    offline();
    await user.click(dialog.getByRole("button", { name: START }));
    expect(await dialog.findByRole("alert")).toHaveTextContent(CHECK_LIST);
    await preview(view);
    expect(await dialog.findByText("Failed to fetch")).toBeInTheDocument();
    net.gone = false;
    act(() => onlineManager.setOnline(true));
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(sent).toHaveLength(3);
  });
});

describe("after a start", () => {
  const held = () => {
    let release: (r: Response) => void = () => undefined;
    const answer = (body: Record<string, unknown>) =>
      body.dry_run
        ? json(PREVIEWED)
        : new Promise<Response>((resolve) => {
            release = resolve;
          });
    return { answer, release: (r: Response) => release(r) };
  };

  async function started(view: Opened) {
    type(view.dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await view.user.click(
      await view.dialog.findByRole("button", { name: START })
    );
    await waitFor(() => expect(view.sent).toHaveLength(2));
  }

  it("stays on the page when the dialog was closed", async () => {
    const { answer, release } = held();
    const view = await open(answer);
    await started(view);
    await view.user.click(
      view.dialog
        .getAllByRole("button", { name: "Close" })
        .at(-1) as HTMLElement
    );
    release(json(replay("rp-9"), 201));
    expect((await screen.findAllByText("Started rp-9")).length).toBeGreaterThan(
      0
    );
    expect(view.router.state.location.pathname).toBe("/replays");
  });

  it("opens the replay without waiting for the list", async () => {
    let lists = 0;
    const view = await open(undefined, {
      "GET /api/v1/replays": () => {
        lists += 1;
        return lists === 1 ? json([]) : new Promise<Response>(() => undefined);
      },
    });
    await started(view);
    await waitFor(() =>
      expect(view.router.state.location.pathname).toBe("/replays/rp-9")
    );
  });

  it("drops a trimmed refusal of a start when the form changes", async () => {
    const view = await open((body) =>
      body.dry_run
        ? json(PREVIEWED)
        : json(
            {
              title: "Conflict",
              status: 409,
              code: "replay_range_trimmed",
              detail: "trimmed, as the API words it",
              partitions: [{ partition: 0, deleted: true, start: 2 }],
            },
            409
          )
    );
    await started(view);
    const trimmedTable = () =>
      view.dialog.queryByRole("table", { name: "Trimmed partitions" });
    await waitFor(() => expect(trimmedTable()).toBeInTheDocument());
    expect(
      view.dialog.getByText("trimmed, as the API words it")
    ).toBeInTheDocument();
    type(view.dialog, RATE, "5");
    expect(trimmedTable()).not.toBeInTheDocument();
  });

  it.each([
    [403, "Forbidden", "the operator role is needed"],
    [404, "Not Found", 'replay target "x" not found'],
    [413, "Payload Too Large", "body over 64 KiB"],
    [429, "Too Many Requests", "rate limit exceeded"],
  ])(
    "shows a %i refusal and keeps focus on it",
    async (status, title, detail) => {
      const view = await open((body) =>
        body.dry_run ? json(PREVIEWED) : json({ title, status, detail }, status)
      );
      await started(view);
      const alert = await view.dialog.findByRole("alert");
      expect(alert).toHaveTextContent(detail);
      expect(alert).not.toHaveTextContent(CHECK_LIST);
      expect(alert).toHaveFocus();
    }
  );

  it("puts focus on the warning of an unclear start", async () => {
    const view = await open((body) =>
      body.dry_run
        ? json(PREVIEWED)
        : json({ title: "Service Unavailable", status: 503 }, 503)
    );
    await started(view);
    expect(await view.dialog.findByRole("alert")).toHaveFocus();
  });
});

const MOVES = /taken again when you start/iu;
const UP = /start may move up/iu;
const UTC_AND_OFFSET = /2026-07-01T22:00:00Z.*UTC\+02:00/u;
const NEEDS_SCHEMA = /needs a schema/u;

describe("what the preview says", () => {
  it("says an open end moves only when it is open", async () => {
    const view = await open();
    const { dialog } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    type(dialog, UNTIL, "2026-01-03T00:00");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    expect(dialog.queryByText(MOVES)).toBeNull();
    type(dialog, UNTIL, "");
    await preview(view);
    expect(await dialog.findByText(MOVES)).toBeInTheDocument();
    expect(dialog.queryByText(UP)).toBeNull();
  });

  it("says the start may move up with what is left", async () => {
    const view = await open((body) =>
      body.from_log_start
        ? json(PREVIEWED)
        : json(
            {
              title: "Conflict",
              status: 409,
              code: "replay_range_trimmed",
              detail: "trimmed",
              partitions: [{ partition: 0, deleted: true, start: 2 }],
            },
            409
          )
    );
    const { dialog, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await user.click(await dialog.findByRole("button", { name: LEFT }));
    expect(await dialog.findByText(UP)).toBeInTheDocument();
  });

  it("keeps the pipeline it previewed when the list changes order", async () => {
    const view = await open(undefined, {
      "GET /api/v1/pipelines": () =>
        json([pipeline("orders"), pipeline("audit")]),
    });
    const { dialog, queryClient } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    act(() => {
      queryClient.setQueryData(
        ["pipelines"],
        [pipeline("audit"), pipeline("orders")]
      );
    });
    expect(dialog.getByLabelText("Pipeline")).toHaveValue("orders");
  });

  it("links the hints and errors to their fields", async () => {
    const view = await open();
    const { dialog } = view;
    type(dialog, SINCE, "2026-07-02T00:00");
    expect(dialog.getByLabelText(SINCE)).toHaveAccessibleDescription(
      UTC_AND_OFFSET
    );
    type(dialog, SINCE, "2026-03-29T02:30");
    expect(dialog.getByLabelText(SINCE)).toHaveAccessibleDescription(
      SKIPPED_HOUR
    );
    expect(dialog.getByLabelText(SINCE)).toBeInvalid();
    expect(dialog.getByRole("status")).toHaveTextContent(SKIPPED_HOUR);
    await addTable(view, "public.orders");
    expect(
      await dialog.findByLabelText("Key 1 id")
    ).toHaveAccessibleDescription("int8");
    type(dialog, TABLE, "users");
    fireEvent.click(dialog.getByRole("button", { name: ADD }));
    expect(dialog.getByLabelText(TABLE)).toHaveAccessibleDescription(
      NEEDS_SCHEMA
    );
  });
});

const options = (select: HTMLElement) =>
  within(select)
    .getAllByRole("option")
    .map((o) => o.textContent);

describe("the target select", () => {
  it("offers the pipeline's own sink first, then its named targets", async () => {
    const view = await open(undefined, TARGETS);
    const { dialog, sent } = view;
    const select = dialog.getByLabelText(TARGET);
    expect(options(select)).toEqual([
      "The pipeline's own sink (stdout, at_least_once)",
      "archive (kafka, exactly_once)",
      "warehouse (webhook, at_least_once)",
    ]);
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0]?.body.target).toBeUndefined();
    type(dialog, TARGET, "archive");
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1]?.body.target).toBe("archive");
  });

  it("shows only the own sink of a pipeline without targets", async () => {
    const { dialog } = await open();
    expect(options(dialog.getByLabelText(TARGET))).toEqual([
      "The pipeline's own sink (stdout, at_least_once)",
    ]);
  });

  it("keeps showing a chosen target that another pipeline does not have", async () => {
    const view = await open(undefined, {
      "GET /api/v1/pipelines": () => json([withTargets, pipeline("audit")]),
    });
    const { dialog, user } = view;
    type(dialog, TARGET, "archive");
    await user.selectOptions(dialog.getByLabelText("Pipeline"), "audit");
    const select = dialog.getByLabelText(TARGET);
    expect(select).toHaveValue("archive");
    expect(options(select)).toEqual([
      "The pipeline's own sink (stdout, at_least_once)",
      "archive (not a target of this pipeline)",
    ]);
  });
});

describe("key columns that could not be read", () => {
  const FAILING: Record<string, Handler> = {
    "GET /api/v1/sources/main/schemas": () =>
      json({ title: "Unavailable", status: 503 }, 503),
  };
  it("says so, and not that they changed", async () => {
    const view = await open(undefined, FAILING);
    const { dialog, sent } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    expect(await dialog.findByText(NOT_LOADED)).toBeInTheDocument();
    expect(dialog.queryByText(CHANGED)).toBeNull();
    type(dialog, "Keys (JSON)", '[{"id": 7}]');
    await preview(view);
    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0]?.raw).toContain('"keys":[{"id": 7}]');
  });

  it("refuses filled fields, saying that the columns could not be loaded", async () => {
    const view = await open(undefined, {
      "GET /api/v1/pipelines": () =>
        json([pipeline("orders"), { ...pipeline("audit"), source: "other" }]),
      "GET /api/v1/sources/other/schemas": () =>
        json({ title: "Unavailable", status: 503 }, 503),
    });
    const { dialog, sent, user } = view;
    await withKey(view);
    await user.selectOptions(dialog.getByLabelText("Pipeline"), "audit");
    expect(await dialog.findByText(NOT_LOADED)).toBeInTheDocument();
    await preview(view);
    expect(alertText(dialog)).toHaveTextContent("could not be loaded");
    expect(dialog.queryByText(CHANGED)).toBeNull();
    expect(sent).toHaveLength(0);
  });
});

describe("the message about JSON keys", () => {
  it("does not ask to tick a box that is not shown: the JSON shown is sent", async () => {
    const view = await open(undefined, {
      "GET /api/v1/pipelines": () =>
        json([pipeline("orders"), { ...pipeline("audit"), source: "other" }]),
      "GET /api/v1/sources/other/schemas": () => json([]),
      "POST /api/v1/pipelines/audit/replays": () => json(PREVIEWED),
    });
    const { dialog, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await addTable(view, "public.orders");
    await dialog.findByLabelText("Key 1 id");
    const box = () =>
      dialog.queryByRole("checkbox", { name: "Enter keys as JSON" });
    await user.click(box() as HTMLElement);
    type(dialog, "Keys (JSON)", '[{"id": 7}]');
    await user.click(box() as HTMLElement);
    await user.selectOptions(dialog.getByLabelText("Pipeline"), "audit");
    await dialog.findByLabelText("Keys (JSON)");
    await waitFor(() => expect(box()).toBeNull());
    await preview(view);
    expect(await dialog.findByText(BEFORE_FILTERS)).toBeInTheDocument();
    expect(dialog.queryByText(TICK)).toBeNull();
  });
});

describe("a partly filled time refused at start", () => {
  it.each([
    ["start", SINCE],
    ["end", UNTIL],
  ])("puts the focus on the %s input", async (_which, label) => {
    const view = await open();
    const { dialog, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await preview(view);
    await dialog.findByText(BEFORE_FILTERS);
    const input = dialog.getByLabelText(label);
    partly(input);
    await user.click(dialog.getByRole("button", { name: START }));
    expect(input).toHaveFocus();
  });
});
