import { act, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { components } from "../../api/schema.gen";
import { json, operator, pipeline, source } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";
import { resetRateHistory } from "./use-rate-history";

type InstanceEntry = components["schemas"]["InstanceEntry"];

const DELIVERED = /^120\/s$/u;
const PAUSED = /paused/u;
const NO_READER = /no reader running/u;
const SLOT_LAG = /1\.5 MiB/u;
const THROTTLE_REASONS = /slot_lag, source_load/u;
const ONE_OF_FOUR = /1 of 4 reads/u;
const BACKFILL_READS = /backfill reads/iu;
const STALE = /^stale$/u;
const DIFFERS = /config differs/u;
const ORDERS_LINK = /^orders$/u;
const KNOWN_LATER = /not known yet/u;

function instance(host: string, over: Partial<InstanceEntry> = {}) {
  return {
    id: `0192-${host}`,
    hostname: host,
    version: "0.1.0",
    roles: ["reader", "worker", "api"],
    started_at: "2026-11-29T10:00:00Z",
    last_seen: "2026-11-29T10:05:00Z",
    stale: false,
    config_digest: "abc",
    config_matches: true,
    readiness: {
      ready: true,
      starting: false,
      shutting_down: false,
      components: [],
    },
    ...over,
  } satisfies InstanceEntry;
}

const main = () => within(screen.getByRole("main"));

beforeEach(() => {
  resetRateHistory();
});

afterEach(() => {
  vi.useRealTimers();
  Reflect.deleteProperty(document, "visibilityState");
});

describe("overview", () => {
  it("lists pipelines with state, lag, delivered/s and parked", async () => {
    const orders = pipeline("orders");
    orders.lag.changes = 37;
    orders.rates.delivered_per_sec = 120;
    orders.parked.retrying.messages = 2;
    orders.parked.dead.messages = 1;
    const { router } = await renderApp({
      me: operator,
      routes: { "GET /api/v1/pipelines": () => json([orders]) },
    });
    const row = (
      await main().findByRole("link", { name: ORDERS_LINK })
    ).closest("tr") as HTMLElement;
    expect(within(row).getByText("running")).toBeInTheDocument();
    expect(within(row).getByText("37")).toBeInTheDocument();
    expect(within(row).getByText(DELIVERED)).toBeInTheDocument();
    expect(within(row).getByText("2 retrying")).toBeInTheDocument();
    expect(within(row).getByText("1 dead")).toBeInTheDocument();
    expect(
      within(row).getByRole("link", { name: ORDERS_LINK })
    ).toHaveAttribute("href", "/pipelines/orders");
    expect(router.state.location.pathname).toBe("/");
  });

  it("shows paused pipelines with the paused badge and backlog", async () => {
    const billing = pipeline("billing", "paused");
    billing.lag.changes = 4200;
    await renderApp({
      me: operator,
      routes: { "GET /api/v1/pipelines": () => json([billing]) },
    });
    const row = (await main().findByRole("link", { name: "billing" })).closest(
      "tr"
    ) as HTMLElement;
    expect(within(row).getByText(PAUSED)).toBeInTheDocument();
    expect(within(row).getByText("4,200")).toBeInTheDocument();
    expect(within(row).getByText("backlog")).toBeInTheDocument();
  });

  it('shows slot lag, or "no reader running" when slot_stats is null', async () => {
    const withStats = source("main");
    withStats.slot_stats = {
      instance: "0192-a",
      lag_bytes: 1_572_864,
      wal_status: "reserved",
      active: true,
    };
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/sources": () => json([withStats, source("replica")]),
      },
    });
    const card = (await main().findByRole("link", { name: "main" })).closest(
      "section"
    ) as HTMLElement;
    expect(within(card).getByText(SLOT_LAG)).toBeInTheDocument();
    expect(within(card).getByRole("link", { name: "main" })).toHaveAttribute(
      "href",
      "/sources/main/schemas"
    );
    const idle = (await main().findByRole("link", { name: "replica" })).closest(
      "section"
    ) as HTMLElement;
    expect(within(idle).getByText(NO_READER)).toBeInTheDocument();
  });

  it("a source card shows its backfill throttle, only once one was recorded", async () => {
    const slow = source("main");
    slow.backfill_throttle = {
      state: "throttled",
      reasons: ["slot_lag", "source_load"],
      limit: 1,
      max: 4,
      updated_at: "2026-11-29T10:05:00Z",
    };
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/sources": () => json([slow, source("free")]),
      },
    });
    const card = (await main().findByRole("link", { name: "main" })).closest(
      "section"
    ) as HTMLElement;
    expect(within(card).getByText("Throttled")).toBeInTheDocument();
    expect(within(card).getByText(THROTTLE_REASONS)).toBeInTheDocument();
    expect(within(card).getByText(ONE_OF_FOUR)).toBeInTheDocument();
    const free = (await main().findByRole("link", { name: "free" })).closest(
      "section"
    ) as HTMLElement;
    expect(within(free).queryByText(BACKFILL_READS)).toBeNull();
  });

  it("a source card shows its own block only", async () => {
    const held = source("main");
    held.blocked = {
      pipelines: ["orders"],
      reasons: ["max_bytes"],
      sources: ["main"],
    };
    const idle = source("idle");
    idle.blocked = { pipelines: [], reasons: ["max_bytes"], sources: ["idle"] };
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/sources": () => json([held, source("free"), idle]),
      },
    });
    const card = async (id: string) =>
      within(
        (await main().findByRole("link", { name: id })).closest(
          "section"
        ) as HTMLElement
      );
    expect((await card("main")).getByRole("alert")).toHaveTextContent(
      "Reading is held: backlog of orders reached max_bytes"
    );
    expect((await card("free")).queryByRole("alert")).toBeNull();
    expect((await card("idle")).getByRole("alert")).toHaveTextContent(
      "Reading is held: no pipeline reads idle"
    );
  });

  it("instances panel warns on config_matches false and stale", async () => {
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/instances": () =>
          json([
            instance("walle-0"),
            instance("walle-1", { stale: true }),
            instance("walle-2", { config_matches: false }),
          ]),
      },
    });
    const panel = (await main().findByRole("region", {
      name: "Instances",
    })) as HTMLElement;
    const rows = within(panel).getAllByRole("row");
    expect(within(rows[2] as HTMLElement).getByText(STALE)).toBeInTheDocument();
    expect(
      within(rows[3] as HTMLElement).getByText(DIFFERS)
    ).toBeInTheDocument();
    expect(within(rows[1] as HTMLElement).queryByText(STALE)).toBeNull();
    expect(within(rows[1] as HTMLElement).queryByText(DIFFERS)).toBeNull();
  });

  it("rates null render as an em dash, not 0", async () => {
    await renderApp({
      me: operator,
      routes: { "GET /api/v1/pipelines": () => json([pipeline("orders")]) },
    });
    const row = (
      await main().findByRole("link", { name: ORDERS_LINK })
    ).closest("tr") as HTMLElement;
    expect(within(row).getByText("—")).toBeInTheDocument();
    expect(within(row).getByText(KNOWN_LATER)).toBeInTheDocument();
    expect(within(row).queryByText("0/s")).toBeNull();
  });

  it("polls every 5 s and stops when the document is hidden", async () => {
    vi.useFakeTimers();
    let calls = 0;
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/pipelines": () => {
          calls += 1;
          return json([pipeline("orders")]);
        },
      },
    });
    const tick = (ms: number) =>
      act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
      });
    await tick(0);
    const first = calls;
    expect(first).toBeGreaterThan(0);

    await tick(5000);
    expect(calls).toBe(first + 1);

    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "hidden",
    });
    document.dispatchEvent(new Event("visibilitychange"));
    await tick(30_000);
    expect(calls).toBe(first + 1);

    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "visible",
    });
    document.dispatchEvent(new Event("visibilitychange"));
    await tick(5000);
    expect(calls).toBeGreaterThan(first + 1);
  });
});
