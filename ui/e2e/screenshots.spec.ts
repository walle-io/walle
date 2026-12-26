import { resolve } from "node:path";
import type { APIRequestContext, Page } from "@playwright/test";
import type { Stacks } from "./fixtures";
import {
  expect,
  forBothThemes,
  insertOrders,
  test as it,
  signedIn,
  test,
} from "./fixtures";
import type { Stack } from "./stack";

/**
 * The docs site's UI screenshots, regenerated in place by `just screenshots` (the `screenshots`
 * project, which exists only with `WALLE_SCREENSHOTS=1`). They are not compared anywhere: fonts and
 * rendering differ across machines. The shots are made stable instead: a fixed viewport, animations
 * off, and every page waits for its data first. Relative times ("2 s ago") and the rate sparklines
 * still move; nothing freezes them.
 */
// The instances table shows each walle's host name: a demo one, not this machine's. walle reads
// `$HOSTNAME` first, and the stacks of this worker copy its environment.
process.env.HOSTNAME = "walle-demo";

const OUT = resolve(import.meta.dir, "../../site/src/assets/screenshots");
const CONFIG = "screenshots";
const BLOCKED_CONFIG = "screenshots-blocked";
const TRY_CONFIG = "screenshots-try";
const REPLAYS_CONFIG = "screenshots-replays";
const MOBILE = { width: 375, height: 812 };
/** A rate above zero, as the overview and pipeline pages print it (`14/s`, `0.7/s`). */
const LIVE_RATE = /(?:[1-9]\d*|0\.\d*[1-9]\d*)\/s$/u;

async function shoot(
  page: Page,
  name: string,
  { idle = true, fullPage = false }: { idle?: boolean; fullPage?: boolean } = {}
): Promise<void> {
  // The tail's event stream never goes idle; its page waits on its events instead.
  if (idle) {
    // biome-ignore lint/suspicious/noPlaywrightNetworkidle: not a correctness wait (each shot first waits for its data); it lets the last poll's render settle before the image is taken
    await page.waitForLoadState("networkidle");
  }
  await page.screenshot({
    animations: "disabled",
    fullPage,
    path: `${OUT}/${name}.png`,
  });
}

/** Inserts an order every 200 ms until the returned function is called, so rates stay above 0. */
function trickle(stack: Stack): () => Promise<void> {
  let running = true;
  const loop = (async () => {
    while (running) {
      await insertOrders(stack, "demo");
      await new Promise((done) => setTimeout(done, 200));
    }
  })();
  return async () => {
    running = false;
    await loop;
  };
}

/** Calls the API as the operator token: bearer tokens skip the session's CSRF rules. */
function asOperator(stack: Stack) {
  return { Authorization: `Bearer ${stack.tokens.operator ?? ""}` };
}

async function pause(
  request: APIRequestContext,
  stack: Stack,
  pipeline: string,
  reason: string
): Promise<void> {
  const response = await request.post(
    `${stack.baseURL}/api/v1/pipelines/${pipeline}/pause`,
    { data: { reason }, headers: asOperator(stack) }
  );
  expect(response.ok(), `pause ${pipeline}`).toBe(true);
}

async function resume(
  request: APIRequestContext,
  stack: Stack,
  pipeline: string
): Promise<void> {
  const response = await request.post(
    `${stack.baseURL}/api/v1/pipelines/${pipeline}/resume`,
    { data: {}, headers: asOperator(stack) }
  );
  expect(response.ok(), `resume ${pipeline}`).toBe(true);
}

/** The `screenshots` stack, with `page` signed in as the operator token. */
async function screenshotStack(page: Page, stacks: Stacks): Promise<Stack> {
  const stack = await stacks.get("tokens", CONFIG);
  await signedIn(page, stack);
  return stack;
}

test.describe("desktop", () => {
  it("overview and pipeline", async ({ page, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    const stop = trickle(stack);
    try {
      await page.goto(`${stack.baseURL}/`);
      const row = (id: string) =>
        page
          .getByRole("row")
          .filter({ has: page.getByRole("link", { name: id, exact: true }) });
      await expect(row("orders").getByRole("cell").nth(3)).toHaveText(
        LIVE_RATE,
        { timeout: 90_000 }
      );
      await expect(row("failing")).toContainText(/[1-9][\d,]* dead/u, {
        timeout: 60_000,
      });
      await expect(page.getByText("Changes read").locator("..")).toContainText(
        /\d\/s/u
      );
      // A few polls, so the sparklines have a history.
      const history = page
        .getByRole("img", { name: /^orders delivered per second/u })
        .locator("polyline");
      await expect
        .poll(
          async () =>
            ((await history.getAttribute("points")) ?? "").split(" ").length,
          { timeout: 60_000 }
        )
        .toBeGreaterThanOrEqual(6);
      await forBothThemes(page, async (scheme) => {
        await shoot(page, `overview-${scheme}`);
      });

      await page.goto(`${stack.baseURL}/pipelines/orders`);
      await expect(
        page.getByRole("heading", { name: "Backlog" })
      ).toBeVisible();
      await expect(page.getByRole("table", { name: "Discards" })).toHaveCount(
        0
      );
      await forBothThemes(page, async (scheme) => {
        await shoot(page, `pipeline-${scheme}`);
      });
    } finally {
      await stop();
    }
  });

  it("dead-letter queue", async ({ page, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    await insertOrders(stack, "demo", 5);
    await page.goto(`${stack.baseURL}/pipelines/failing?tab=dlq`);
    await expect(
      page.getByRole("checkbox", { name: /^Select change \d+$/u }).first()
    ).toBeVisible({ timeout: 60_000 });
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `dlq-${scheme}`);
    });
  });

  it("backfills", async ({ page, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    await page.goto(`${stack.baseURL}/backfills`);
    await page.getByRole("button", { name: "Start backfill" }).click();
    const dialog = page.getByRole("dialog", { name: "Start a backfill" });
    await dialog.getByLabel("Table").fill("public.orders");
    await dialog.getByRole("button", { name: "Add" }).click();
    // Deliver to `orders` only: the failing pipeline would park every copied row.
    await dialog.getByRole("checkbox", { name: "orders", exact: true }).check();
    await dialog.getByRole("button", { name: "Start", exact: true }).click();
    await expect(
      page.getByText("Started 1 backfill", { exact: true })
    ).toBeVisible();
    // Until the toast is gone and the row shows progress.
    await expect(
      page.getByText("Started 1 backfill", { exact: true })
    ).toHaveCount(0, { timeout: 30_000 });
    const row = page
      .getByRole("row")
      .filter({ hasText: "public.orders" })
      .first();
    await expect(row).toContainText("running", { timeout: 30_000 });
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `backfills-${scheme}`);
    });
    // Its copied rows would keep the `capped` pipeline's backlog at its limit in the later shots.
    await row.getByRole("button", { name: /^Cancel /u }).click();
    const confirm = page.getByRole("dialog", { name: /^Cancel .+\?$/u });
    await confirm.getByRole("button", { name: "Cancel backfill" }).click();
    await expect(page.getByText(/^Cancelled /u)).toBeVisible();
  });

  it("replays", async ({ page, request, stacks }) => {
    const stack = await stacks.get("tokens", REPLAYS_CONFIG);
    await signedIn(page, stack);
    const replays = `${stack.baseURL}/api/v1/pipelines/orders/replays`;
    const start = async (body: Record<string, unknown>) => {
      const response = await request.post(replays, {
        data: { since: "2020-01-01T00:00:00Z", target: "staging", ...body },
        headers: asOperator(stack),
      });
      expect(response.status(), await response.text()).toBe(201);
      return (await response.json()).id as string;
    };
    await stack.sql(
      `insert into public.orders (customer, total)
         select 'demo', n from generate_series(1, 600) as n;`
    );
    // Until all of them are in the log: a dry run counts them.
    await expect
      .poll(
        async () => {
          const response = await request.post(replays, {
            data: { dry_run: true, since: "2020-01-01T00:00:00Z" },
            headers: asOperator(stack),
          });
          return (await response.json()).max_entries;
        },
        { timeout: 60_000 }
      )
      .toBe(600);
    const done = await start({});
    await page.goto(`${stack.baseURL}/replays`);
    const row = (id: string) => page.getByRole("row").filter({ hasText: id });
    await expect(row(done)).toContainText("completed", { timeout: 60_000 });
    // Slow enough to be under way in every shot.
    const open = await start({ rate: 5, tables: ["public.orders"] });
    await expect(row(open)).toContainText(/[1-9]\d* delivered/u, {
      timeout: 60_000,
    });
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `replays-${scheme}`);
    });
    await page.goto(`${stack.baseURL}/replays/${open}`);
    await expect(page.getByRole("table", { name: "Ranges" })).toBeVisible();
    await expect(page.getByRole("main")).toContainText("running");
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `replay-${scheme}`);
    });
  });

  it("live tail", async ({ page, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    await page.goto(`${stack.baseURL}/pipelines/orders?tab=tail`);
    await expect(page.getByText("Streaming live")).toBeVisible();
    // The stream starts at the log's end when it opens: insert until it shows a screenful.
    const events = page.getByRole("list", { name: "Events" });
    const stop = trickle(stack);
    try {
      await expect
        .poll(() => events.getByRole("listitem").count(), { timeout: 60_000 })
        .toBeGreaterThanOrEqual(12);
    } finally {
      await stop();
    }
    await events.getByRole("button", { name: "Show payload" }).first().click();
    await expect(events).toContainText("demo");
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `tail-${scheme}`, { idle: false });
    });
  });

  it("try", async ({ page, stacks }) => {
    const stack = await stacks.get("tokens", TRY_CONFIG);
    await signedIn(page, stack);
    // `trial` casts `customer` to an integer and drops totals from 100: two rows are delivered,
    // one is filtered and one fails at the cast (so the export is partial).
    await stack.sql(
      `insert into public.orders (customer, total) values
         ('1001', 12), ('1002', 30), ('1003', 250), ('not-a-number', 7);`
    );
    await page.goto(`${stack.baseURL}/pipelines/trial?tab=try`);
    await expect(page.getByRole("button", { name: "Run" })).toBeVisible();
    // The pipeline's state comes from the instance's heartbeat (every 5 s). A fresh stack's first
    // one was sent before the worker's partitions started, so it reads "degraded" (a worker not
    // ready) until the next. Wait for it: the shots must show the pipeline as it runs.
    await expect(
      page.getByText("running", { exact: true }).first()
    ).toBeVisible({
      timeout: 30_000,
    });
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `try-empty-${scheme}`);
    });

    await page.getByLabel("Table").fill("public.orders");
    await page.getByLabel("Limit").fill("4");
    await page.getByLabel("Wait (seconds)").fill("5");
    const samples = page.getByRole("list", { name: "Samples" });
    await expect(async () => {
      await page.getByRole("button", { name: "Run" }).click();
      await expect(
        samples.getByText("Delivered: 1 output").first()
      ).toBeVisible({ timeout: 8000 });
      await expect(
        samples.getByText("Filtered", { exact: true }).first()
      ).toBeVisible();
      await expect(
        samples.getByText("Failed", { exact: true }).first()
      ).toBeVisible();
    }).toPass({ timeout: 60_000 });
    await forBothThemes(page, async (scheme) => {
      // Full page: each card holds its change and outputs, so the list is taller than the window.
      await shoot(page, `try-results-${scheme}`, { fullPage: true });
    });

    await page.getByRole("button", { name: "Download for pytest" }).click();
    const dialog = page.getByRole("dialog", { name: "Save a partial file?" });
    await expect(dialog).toContainText(/\d+ changes? skipped: /u);
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `try-partial-download-${scheme}`);
    });
  });

  it("schemas", async ({ page, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    await insertOrders(stack, "demo");
    await stack.sql("alter table public.orders add column note text;");
    await stack.sql(
      "insert into public.orders (customer, total, note) values ('demo', 1, 'gift wrap');"
    );
    await page.goto(`${stack.baseURL}/sources/main/schemas`);
    // A version is recorded when its first change is read; the page does not poll.
    await expect(async () => {
      await page.reload();
      await expect(
        page.getByRole("heading", { name: /^Version \d+$/u })
      ).toHaveCount(2, { timeout: 3000 });
    }).toPass({ timeout: 60_000 });
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `schemas-${scheme}`);
    });
  });

  it("backlog and discards", async ({ page, request, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    // `capped` keeps at most 10 entries with `discard: old`: paused, its backlog passes the limit
    // and the janitor raises its floor past the oldest batches.
    await pause(request, stack, "capped", "sink maintenance");
    try {
      await page.goto(`${stack.baseURL}/`);
      const capped = page.getByRole("row").filter({
        has: page.getByRole("link", { name: "capped", exact: true }),
      });
      await expect(async () => {
        await insertOrders(stack, "demo", 5);
        await expect(capped).toContainText(/[1-9][\d,]*\s*backlog/u, {
          timeout: 4000,
        });
      }).toPass({ timeout: 60_000 });
      await insertOrders(stack, "demo", 20);
      await expect(capped.getByText("paused", { exact: true })).toBeVisible({
        timeout: 30_000,
      });
      await forBothThemes(page, async (scheme) => {
        await shoot(page, `overview-backlog-${scheme}`);
      });

      await expect
        .poll(
          async () => {
            const response = await request.get(
              `${stack.baseURL}/api/v1/pipelines/capped/discards`,
              { headers: asOperator(stack) }
            );
            return ((await response.json()) as unknown[]).length;
          },
          { timeout: 60_000 }
        )
        .toBeGreaterThan(0);
    } finally {
      await resume(request, stack, "capped");
    }

    await page.goto(`${stack.baseURL}/pipelines/capped`);
    const discards = page.getByRole("table", { name: "Discards" });
    // The janitor's `floor_raised` ranges (the worker's `skipped` ones follow only when it lands
    // in a trimmed gap, so they are not waited for).
    await expect(discards).toContainText("floor_raised", { timeout: 60_000 });
    await expect(
      page.getByText("running", { exact: true }).first()
    ).toBeVisible({ timeout: 30_000 });
    // Drained again: the panel shows the discards so far, not a backlog still at its limit.
    await expect(
      page.getByText("under its limits", { exact: true })
    ).toBeVisible({ timeout: 60_000 });
    // The backlog panel at the top, the discards table under it.
    await page.getByRole("heading", { name: "Backlog" }).evaluate((heading) => {
      heading.closest("section")?.scrollIntoView({ block: "start" });
      window.scrollBy(0, -24);
    });
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `pipeline-discards-${scheme}`);
    });
  });

  it("blocked backlog", async ({ page, request, stacks }) => {
    const stack = await stacks.get("tokens", BLOCKED_CONFIG);
    await signedIn(page, stack);
    // `capped` keeps at most 10 entries with `discard: block`: paused, it holds its source.
    await pause(request, stack, "capped", "sink maintenance");
    await page.goto(`${stack.baseURL}/pipelines/capped`);
    const badge = page.getByText("blocking its source", { exact: true });
    await expect(async () => {
      await insertOrders(stack, "demo", 5);
      await expect(badge).toBeVisible({ timeout: 4000 });
    }).toPass({ timeout: 90_000 });
    await shoot(page, "pipeline-blocked-light");
  });

  it("sign-in", async ({ page, stacks }) => {
    const stack = await stacks.get("tokens", CONFIG);
    await page.goto(`${stack.baseURL}/sign-in`);
    await expect(
      page.getByRole("button", { name: "Sign in with token" })
    ).toBeVisible();
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `sign-in-${scheme}`);
    });
  });

  it("signed out", async ({ page, stacks }) => {
    const stack = await stacks.get("tokens", CONFIG);
    await page.goto(`${stack.baseURL}/signed-out`);
    await expect(
      page.getByRole("heading", { name: "Signed out" })
    ).toBeVisible();
    await forBothThemes(page, async (scheme) => {
      await shoot(page, `signed-out-${scheme}`);
    });
  });
});

test.describe("mobile", () => {
  it.use({
    deviceScaleFactor: 2,
    hasTouch: true,
    isMobile: true,
    viewport: MOBILE,
  });

  it("overview and pipeline at 375 px", async ({ page, stacks }) => {
    const stack = await screenshotStack(page, stacks);
    const stop = trickle(stack);
    try {
      await page.goto(`${stack.baseURL}/`);
      await expect(
        page.getByRole("heading", { name: "Overview", level: 1 })
      ).toBeVisible();
      await expect(page.getByText("Changes read").locator("..")).toContainText(
        LIVE_RATE,
        { timeout: 90_000 }
      );
      await shoot(page, "overview-mobile-light");

      await page.goto(`${stack.baseURL}/pipelines/orders`);
      await expect(
        page.getByRole("heading", { name: "Configuration" })
      ).toBeVisible();
      await shoot(page, "pipeline-mobile-light");
    } finally {
      await stop();
    }
  });
});
