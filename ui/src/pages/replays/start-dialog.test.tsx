import { fireEvent, screen, waitFor, within } from "@testing-library/react";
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
const TARGET_NAME = /^target name$/iu;
const ORDERING = /old value after a newer one/iu;
const BEFORE_FILTERS = /before the table, key and pipeline filters/iu;
const CHECK_LIST = /check the list of replays before trying again/iu;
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
    const { dialog, user } = await open();
    expect(dialog.getByText(ORDERING)).toBeInTheDocument();
    expect(dialog.getByTestId("replay-destination")).toHaveTextContent(
      "the pipeline's own stdout sink"
    );
    await user.selectOptions(dialog.getByLabelText(TARGET), "named");
    type(dialog, TARGET_NAME, "warehouse");
    expect(dialog.getByTestId("replay-destination")).toHaveTextContent(
      'the replay target "warehouse"'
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
    const view = await open();
    const { dialog, sent, user } = view;
    type(dialog, SINCE, "2026-01-02T00:00");
    await user.click(dialog.getByRole("radio", { name: OFFSETS }));
    type(dialog, "Range 1 partition", "0");
    type(dialog, "Range 1 first offset", "10");
    type(dialog, "Range 1 end offset", "20");
    await user.click(dialog.getByRole("button", { name: "Add range" }));
    type(dialog, "Range 2 partition", "1");
    type(dialog, "Range 2 first offset", "0");
    type(dialog, TARGET, "named");
    type(dialog, TARGET_NAME, "warehouse");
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
                { partition: 0, from: 1, start: 2 },
                { partition: 3, from: 4, start: 9 },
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
