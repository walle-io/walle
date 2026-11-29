import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../../api/schema.gen";
import {
  anonymous,
  json,
  operator,
  pipeline,
  viewer,
} from "../../../test/fixtures";
import { renderApp } from "../../../test/render-app";

type ParkedView = components["schemas"]["ParkedView"];
type Principal = components["schemas"]["Principal"];

const operatorReader: Principal = { ...operator, permissions: ["data:read"] };
const KEY_HEX = "6b65792d31";
const LAST_ERROR = "webhook answered 503: row ada@example.com";
const NEEDS_DATA_READ = /needs data:read/iu;
const RETRY_SELECTED = /^retry selected/iu;
const RETRY_ALL_DEAD = /^retry all dead/iu;
const DISCARD_ALL = /^discard all$/iu;
const LOAD_MORE = /load more/iu;
const STATUS = /^status$/iu;
const PARTITION = /^partition$/iu;
const DETAILS_PREFIX = /^details of change/iu;
const OUT_OF_ORDER = "retried dead changes are delivered out of order";
const RETRY_CONFIRM = /^retry$/iu;
const SKIP_CONFIRM = /^skip$/iu;
const SKIP_SELECTED = /^skip selected/iu;
const TWO_CHANGES = /2 changes/u;
const THREE_DEAD = /3 as of/u;
const ONE_CHANGE = /1 change/u;
const FIVE_CHANGES = /5 as of/u;
const NOTHING_PARKED = /nothing parked/iu;
const TYPE_ID = /type orders/iu;

function parked(id: number, over: Partial<ParkedView> = {}): ParkedView {
  return {
    id,
    partition: 0,
    offset: id * 10,
    status: "dead",
    attempts: 5,
    next_attempt_at: null,
    error_kind: "retryable",
    error_status: 503,
    created_at: "2026-11-29T10:00:00Z",
    bytes: 128,
    last_error: LAST_ERROR,
    key: KEY_HEX,
    change: { op: "insert", after: { email: "ada@example.com" } } as never,
    ...over,
  };
}

function orders() {
  const p = pipeline("orders");
  p.parked = {
    retrying: { messages: 2, bytes: 10 },
    dead: { messages: 3, bytes: 30 },
  };
  return p;
}

const main = () => within(screen.getByRole("main"));

function open(
  me: Principal,
  routes: Record<string, (req: Request) => Response | Promise<Response>>,
  query = ""
) {
  return renderApp({
    path: `/pipelines/orders?tab=dlq${query}`,
    me,
    routes: {
      "GET /api/v1/pipelines/orders": () => json(orders()),
      "GET /api/v1/pipelines/orders/dlq/tombstones": () => json([]),
      ...routes,
    },
  });
}

describe("DLQ browser", () => {
  it("filters by status and partition through the URL search params", async () => {
    const seen: string[] = [];
    const { router, user } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": (req) => {
        seen.push(new URL(req.url).search);
        return json({ items: [parked(1)], next_after: null });
      },
    });
    await main().findByText("1");
    await user.selectOptions(main().getByLabelText(STATUS), "retrying");
    await user.clear(main().getByLabelText(PARTITION));
    await user.type(main().getByLabelText(PARTITION), "3");
    await waitFor(() =>
      expect(router.state.location.search).toEqual({
        tab: "dlq",
        status: "retrying",
        partition: 3,
      })
    );
    await waitFor(() =>
      expect(seen.at(-1)).toContain("status=retrying&partition=3")
    );
    expect(seen[0]).toContain("limit=50");
  });

  it("reads the filters from the URL", async () => {
    const seen: string[] = [];
    await open(
      operator,
      {
        "GET /api/v1/pipelines/orders/dlq": (req) => {
          seen.push(new URL(req.url).search);
          return json({ items: [], next_after: null });
        },
      },
      "&status=dead&partition=2"
    );
    await waitFor(() => expect(seen.length).toBeGreaterThan(0));
    expect(seen[0]).toContain("status=dead");
    expect(seen[0]).toContain("partition=2");
    expect(main().getByLabelText(STATUS)).toHaveValue("dead");
  });

  it("load more passes after=<last id>", async () => {
    const afters: (string | null)[] = [];
    const { user } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": (req) => {
        const after = new URL(req.url).searchParams.get("after");
        afters.push(after);
        return after === null
          ? json({ items: [parked(1), parked(2)], next_after: 2 })
          : json({ items: [parked(3)], next_after: null });
      },
    });
    await user.click(await main().findByRole("button", { name: LOAD_MORE }));
    await waitFor(() => expect(afters).toContain("2"));
    expect(await main().findByLabelText("Select change 3")).toBeInTheDocument();
    expect(main().getByLabelText("Select change 1")).toBeInTheDocument();
    expect(main().queryByRole("button", { name: LOAD_MORE })).toBeNull();
  });

  it("without data:read shows error_kind and error_status, a needs data:read note, and never renders key or change", async () => {
    const { user } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1)], next_after: null }),
    });
    expect(await main().findByText("retryable")).toBeInTheDocument();
    expect(main().getByText("503")).toBeInTheDocument();
    expect(main().getAllByText(NEEDS_DATA_READ).length).toBeGreaterThan(0);
    await user.click(main().getByRole("button", { name: DETAILS_PREFIX }));
    const drawer = await screen.findByRole("dialog");
    expect(within(drawer).getByText(NEEDS_DATA_READ)).toBeInTheDocument();
    expect(document.body.textContent).not.toContain(KEY_HEX);
    expect(document.body.textContent).not.toContain("ada@example.com");
    expect(within(drawer).queryByLabelText("Change payload")).toBeNull();
  });

  it("with data:read shows key, last_error and the change JSON", async () => {
    const { user } = await open(operatorReader, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1)], next_after: null }),
      "GET /api/v1/pipelines/orders/dlq/1": () => json(parked(1)),
    });
    expect(await main().findByText(KEY_HEX)).toBeInTheDocument();
    await user.click(main().getByRole("button", { name: DETAILS_PREFIX }));
    const drawer = await screen.findByRole("dialog");
    expect(await within(drawer).findByText(LAST_ERROR)).toBeInTheDocument();
    const change = within(drawer).getByLabelText("Change payload");
    expect(change.textContent).toContain("ada@example.com");
    expect(within(drawer).queryByText(NEEDS_DATA_READ)).toBeNull();
  });

  it("retry selected posts ids; retry all dead posts all_dead and shows response warnings", async () => {
    const bodies: unknown[] = [];
    const { user, queryClient } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1), parked(2), parked(3)], next_after: null }),
      "POST /api/v1/pipelines/orders/dlq/retry": async (req) => {
        bodies.push(await req.json());
        return json({ retried: 2, warnings: [OUT_OF_ORDER] });
      },
    });
    await user.click(await main().findByLabelText("Select change 1"));
    await user.click(main().getByLabelText("Select change 3"));
    await user.click(main().getByRole("button", { name: RETRY_SELECTED }));
    let dialog = await screen.findByRole("dialog");
    expect(within(dialog).getByText(TWO_CHANGES)).toBeInTheDocument();
    await user.click(
      within(dialog).getByRole("button", { name: RETRY_CONFIRM })
    );
    await waitFor(() => expect(bodies).toEqual([{ ids: [1, 3] }]));
    expect(await main().findByText(OUT_OF_ORDER)).toBeInTheDocument();
    expect(
      queryClient.getQueryState(["pipeline", "orders"])?.isInvalidated
    ).toBe(false);

    await user.click(main().getByRole("button", { name: RETRY_ALL_DEAD }));
    dialog = await screen.findByRole("dialog");
    expect(within(dialog).getByText(THREE_DEAD)).toBeInTheDocument();
    await user.click(
      within(dialog).getByRole("button", { name: RETRY_CONFIRM })
    );
    await waitFor(() => expect(bodies).toHaveLength(2));
    expect(bodies[1]).toEqual({ all_dead: true });
  });

  it("skip selected posts ids after confirming the count", async () => {
    const bodies: unknown[] = [];
    const { user } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1), parked(2)], next_after: null }),
      "POST /api/v1/pipelines/orders/dlq/skip": async (req) => {
        bodies.push(await req.json());
        return json({ skipped: 1 });
      },
    });
    await user.click(await main().findByLabelText("Select change 2"));
    await user.click(main().getByRole("button", { name: SKIP_SELECTED }));
    const dialog = await screen.findByRole("dialog");
    expect(within(dialog).getByText(ONE_CHANGE)).toBeInTheDocument();
    await user.click(
      within(dialog).getByRole("button", { name: SKIP_CONFIRM })
    );
    await waitFor(() => expect(bodies).toEqual([{ ids: [2] }]));
  });

  it("discard all requires typing the pipeline id and posts {all: true, confirm: true}", async () => {
    const bodies: unknown[] = [];
    const { user } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1)], next_after: null }),
      "POST /api/v1/pipelines/orders/dlq/discard": async (req) => {
        bodies.push(await req.json());
        return json({ discarded: 5 });
      },
    });
    await user.click(await main().findByRole("button", { name: DISCARD_ALL }));
    const dialog = await screen.findByRole("dialog");
    // 2 retrying + 3 dead
    expect(within(dialog).getByText(FIVE_CHANGES)).toBeInTheDocument();
    const confirm = within(dialog).getByRole("button", {
      name: DISCARD_ALL,
    });
    expect(confirm).toBeDisabled();
    await user.type(within(dialog).getByLabelText(TYPE_ID), "orders");
    expect(confirm).toBeEnabled();
    await user.click(confirm);
    await waitFor(() => expect(bodies).toEqual([{ all: true, confirm: true }]));
  });

  it("shows a failed action inside the open dialog and the server count in the success toast", async () => {
    let fail = true as boolean;
    const { user } = await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1)], next_after: null }),
      "POST /api/v1/pipelines/orders/dlq/discard": () =>
        fail
          ? json(
              { title: "Conflict", status: 409, detail: "pipeline busy" },
              409
            )
          : json({ discarded: 7 }),
    });
    await user.click(await main().findByRole("button", { name: DISCARD_ALL }));
    const dialog = await screen.findByRole("dialog");
    await user.type(within(dialog).getByLabelText(TYPE_ID), "orders");
    await user.click(within(dialog).getByRole("button", { name: DISCARD_ALL }));
    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent("Conflict");
    expect(alert).toHaveTextContent("pipeline busy");
    fail = false;
    await user.click(within(dialog).getByRole("button", { name: DISCARD_ALL }));
    expect(await screen.findByText("Discarded 7 changes")).toBeInTheDocument();
  });

  it("viewer sees actions disabled", async () => {
    const { user } = await open(viewer, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [parked(1)], next_after: null }),
    });
    await user.click(await main().findByLabelText("Select change 1"));
    for (const name of [RETRY_SELECTED, RETRY_ALL_DEAD, DISCARD_ALL]) {
      expect(main().getByRole("button", { name })).toHaveAttribute(
        "aria-disabled",
        "true"
      );
    }
    await user.click(main().getByRole("button", { name: RETRY_SELECTED }));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("shows tombstones, with the key only with data:read", async () => {
    await open(anonymous, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [], next_after: null }),
      "GET /api/v1/pipelines/orders/dlq/tombstones": () =>
        json([
          {
            partition: 1,
            offset: 7,
            reason: "skipped_by_operator",
            at: "2026-11-29T10:00:00Z",
            key: "abcd",
          },
        ]),
    });
    expect(await main().findByText("skipped_by_operator")).toBeInTheDocument();
    expect(main().getByText("abcd")).toBeInTheDocument();
  });

  it("shows an empty state when nothing is parked", async () => {
    await open(operator, {
      "GET /api/v1/pipelines/orders/dlq": () =>
        json({ items: [], next_after: null }),
    });
    expect(await main().findByText(NOTHING_PARKED)).toBeInTheDocument();
  });
});
