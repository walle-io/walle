import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../api/schema.gen";
import {
  backlog,
  json,
  operator,
  pipeline,
  reader,
  viewer,
} from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

type PauseView = components["schemas"]["PauseView"];

const WARNING =
  "while paused the backlog grows by the source's change rate; at 10 GiB (backlog.max_bytes) its source stops reading and the WAL is retained on it (discard: block)";
const NO_LIMIT_CLAIM = /no size limit/iu;
const PAUSE_BUTTON = /^pause$/iu;
const RESUME_BUTTON = /^resume$/iu;
const REASON = /reason/iu;
const OPERATOR_ROLE = /needs the operator role/iu;
const NO_PAGE = /no page at this address/iu;
const STDOUT = /^stdout$/u;
const ONCE = /at least once/iu;
const EXACTLY_ONCE = /exactly once/iu;
const LAG = /lag/iu;
const PAUSE_APPLIED = /pause applied/iu;
const TAIL_TAB = /^tail$/iu;

const main = () => within(screen.getByRole("main"));

function detailed() {
  const p = pipeline("orders");
  p.sink = { kind: "webhook", delivery: "exactly_once" };
  p.tables = {
    include: ["public.orders", "public.items"],
    exclude: ["public.audit"],
  };
  p.ops = ["insert", "update"];
  p.filter = "amount > 100";
  p.columns = ["drop ssn", "mask email"];
  p.on_failure = "retry 5 times, then dead-letter";
  p.workers = [
    { instance: "0192-a", hostname: "walle-0", ready: true, degraded: [] },
  ];
  p.lag = {
    changes: 7,
    partitions: [{ partition: 0, end: 107, committed: 100 }],
  };
  return p;
}

describe("pipeline detail", () => {
  it("shows sink kind and delivery, tables, ops, filter, columns, on_failure as read-only text with the managed-by-yaml badge", async () => {
    await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: { "GET /api/v1/pipelines/orders": () => json(detailed()) },
    });
    expect(await main().findByText("webhook")).toBeInTheDocument();
    expect(main().getByText(EXACTLY_ONCE)).toBeInTheDocument();
    expect(main().getByText("public.orders, public.items")).toBeInTheDocument();
    expect(main().getByText("public.audit")).toBeInTheDocument();
    expect(main().getByText("insert, update")).toBeInTheDocument();
    expect(main().getByText("amount > 100")).toBeInTheDocument();
    expect(main().getByText("drop ssn")).toBeInTheDocument();
    expect(main().getByText("mask email")).toBeInTheDocument();
    expect(
      main().getByText("retry 5 times, then dead-letter")
    ).toBeInTheDocument();
    expect(main().getByText("managed by YAML")).toBeInTheDocument();
    expect(main().queryByRole("textbox")).toBeNull();
    // workers and lag
    expect(main().getByText("walle-0")).toBeInTheDocument();
    const lag = main().getByRole("table", { name: LAG });
    expect(within(lag).getByText("107")).toBeInTheDocument();
    expect(within(lag).getByText("100")).toBeInTheDocument();
  });

  it("shows stdout sink with at-least-once", async () => {
    await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
      },
    });
    expect(await main().findByText(STDOUT)).toBeInTheDocument();
    expect(main().getByText(ONCE)).toBeInTheDocument();
  });

  it("shows an sqs sink like any other kind, with at-least-once", async () => {
    const sqs = pipeline("orders");
    sqs.sink = { kind: "sqs", delivery: "at_least_once" };
    await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: { "GET /api/v1/pipelines/orders": () => json(sqs) },
    });
    expect(await main().findByText("sqs")).toBeInTheDocument();
    expect(main().getByText(ONCE)).toBeInTheDocument();
  });

  it("pause asks for an optional reason, posts JSON, and shows the long-pause warning from the response", async () => {
    let body: unknown;
    const view: PauseView = {
      requested: true,
      reason: "sink maintenance",
      changed_by: "ada",
      changed_at: "2026-11-29T10:00:00Z",
      observed: [],
      backlog: { changes: 12, ingest_per_sec: 3 },
      warnings: [WARNING],
    };
    const { user } = await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
        "POST /api/v1/pipelines/orders/pause": async (req) => {
          body = await req.json();
          expect(req.headers.get("content-type")).toContain("application/json");
          return json(view);
        },
      },
    });
    await user.click(await main().findByRole("button", { name: PAUSE_BUTTON }));
    const dialog = await screen.findByRole("dialog");
    await user.type(within(dialog).getByLabelText(REASON), "sink maintenance");
    await user.click(
      within(dialog).getByRole("button", { name: PAUSE_BUTTON })
    );
    expect(await main().findByText(WARNING)).toBeInTheDocument();
    expect(body).toEqual({ reason: "sink maintenance" });
  });

  it("the pause dialog states the pipeline's backlog limits instead of a pinned claim", async () => {
    const p = pipeline("orders");
    p.backlog = backlog({
      limits: {
        max_messages: null,
        max_bytes: 10 * 1024 ** 3,
        max_age_secs: null,
        discard: "block",
      },
    });
    const { user } = await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(p),
        "GET /api/v1/pipelines/orders/discards": () => json([]),
      },
    });
    await user.click(await main().findByRole("button", { name: PAUSE_BUTTON }));
    const dialog = await screen.findByRole("dialog");
    expect(dialog).toHaveTextContent("10 GiB; at a limit: block");
    expect(dialog).not.toHaveTextContent(NO_LIMIT_CLAIM);
  });

  it("pause with no reason posts an empty object", async () => {
    let body: unknown;
    const { user } = await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
        "POST /api/v1/pipelines/orders/pause": async (req) => {
          body = await req.json();
          return json({
            ...pipeline("orders", "paused").paused,
            warnings: [WARNING],
          });
        },
      },
    });
    await user.click(await main().findByRole("button", { name: PAUSE_BUTTON }));
    const dialog = await screen.findByRole("dialog");
    await user.click(
      within(dialog).getByRole("button", { name: PAUSE_BUTTON })
    );
    await waitFor(() => expect(body).toEqual({}));
  });

  it("resume is offered when paused", async () => {
    let resumed = false;
    const paused = pipeline("orders", "paused");
    paused.paused.warnings = [WARNING];
    paused.paused.backlog = { changes: 40, ingest_per_sec: 2 };
    const { user } = await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(paused),
        "POST /api/v1/pipelines/orders/resume": () => {
          resumed = true;
          return json(pipeline("orders").paused);
        },
      },
    });
    expect(await main().findByText(WARNING)).toBeInTheDocument();
    expect(main().queryByRole("button", { name: PAUSE_BUTTON })).toBeNull();
    await user.click(main().getByRole("button", { name: RESUME_BUTTON }));
    await waitFor(() => expect(resumed).toBe(true));
  });

  it("viewer sees pause disabled with the operator tooltip", async () => {
    const { user } = await renderApp({
      path: "/pipelines/orders",
      me: viewer,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
      },
    });
    const button = await main().findByRole("button", { name: PAUSE_BUTTON });
    expect(button).toHaveAttribute("aria-disabled", "true");
    await user.click(button);
    expect(screen.queryByRole("dialog")).toBeNull();
    await user.hover(button);
    expect((await screen.findAllByText(OPERATOR_ROLE)).length).toBeGreaterThan(
      0
    );
  });

  it("shows which instances applied the pause", async () => {
    const paused = pipeline("orders", "paused");
    paused.paused.observed = [
      { instance: "0192-a", hostname: "walle-0", paused: true },
      { instance: "0192-b", hostname: "walle-1", paused: false },
    ];
    await renderApp({
      path: "/pipelines/orders",
      me: operator,
      routes: { "GET /api/v1/pipelines/orders": () => json(paused) },
    });
    const list = await main().findByRole("list", { name: PAUSE_APPLIED });
    const items = within(list).getAllByRole("listitem");
    expect(items[0]).toHaveTextContent("walle-0");
    expect(items[0]).toHaveTextContent("paused");
    expect(items[1]).toHaveTextContent("walle-1");
    expect(items[1]).toHaveTextContent("still delivering");
  });

  it("404 pipeline renders NotFound", async () => {
    await renderApp({
      path: "/pipelines/nope",
      me: operator,
      routes: {
        "GET /api/v1/pipelines/nope": () =>
          json({ title: "Not Found", status: 404 }, 404),
      },
    });
    expect(await screen.findByText(NO_PAGE)).toBeInTheDocument();
  });

  it("tabs: DLQ and Tail placeholders, Tail hidden and silent without data:read", async () => {
    const hits: string[] = [];
    const routes = {
      "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
    };
    const first = await renderApp({
      path: "/pipelines/orders?tab=tail",
      me: operator,
      routes: {
        ...routes,
        "GET /api/v1/pipelines/orders/tail": () => {
          hits.push("tail");
          return json({});
        },
      },
    });
    await main().findByRole("tablist");
    expect(main().queryByRole("tab", { name: TAIL_TAB })).toBeNull();
    expect(main().getByRole("tab", { name: "Overview" })).toHaveAttribute(
      "aria-selected",
      "true"
    );
    expect(hits).toEqual([]);
    first.router.history.destroy();
  });

  it("tabs: reader sees Tail and can switch to DLQ", async () => {
    const { user, router } = await renderApp({
      path: "/pipelines/orders",
      me: reader,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
      },
    });
    expect(
      await main().findByRole("tab", { name: TAIL_TAB })
    ).toBeInTheDocument();
    await user.click(main().getByRole("tab", { name: "DLQ" }));
    await waitFor(() =>
      expect(router.state.location.search).toEqual({ tab: "dlq" })
    );
  });
});
