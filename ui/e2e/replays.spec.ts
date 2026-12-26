import type { Server } from "node:http";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import type { APIRequestContext, Locator, Page } from "@playwright/test";
import type { Stacks } from "./fixtures";
import {
  expect,
  forBothThemes,
  test as it,
  seriousViolations,
  signedIn,
  test,
} from "./fixtures";
import type { Stack } from "./stack";

/** What a replay to the target `receiver` sent, as it came. */
interface Received {
  body: string;
  replay: string;
}

/** The target's receiver: it answers at once, or once the held requests are released. */
class Receiver {
  readonly got: Received[] = [];
  /** The answers that wait; `null` while it answers at once. */
  private held: (() => void)[] | null = null;
  private readonly server: Server;

  constructor() {
    this.server = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        this.got.push({
          body: Buffer.concat(chunks).toString(),
          replay: String(request.headers["walle-replay-id"]),
        });
        const answer = () => response.writeHead(200).end();
        if (this.held) {
          this.held.push(answer);
        } else {
          answer();
        }
      });
    });
  }

  async start(): Promise<string> {
    await new Promise<void>((done) => this.server.listen(0, "127.0.0.1", done));
    const { port } = this.server.address() as AddressInfo;
    return `http://127.0.0.1:${port}/`;
  }

  stop(): void {
    this.release();
    this.server.close();
  }

  hold(): void {
    this.held ??= [];
  }

  release(): void {
    const held = this.held ?? [];
    this.held = null;
    for (const answer of held) {
      answer();
    }
  }

  /** The `customer` of every change of `replay`, sorted. */
  customers(replay: string): string[] {
    return this.got
      .filter((r) => r.replay === replay)
      .flatMap((r) => JSON.parse(r.body).changes)
      .map((change) => String(change.after.customer.v))
      .sort();
  }
}

const receiver = new Receiver();

// Not UTC, so that a time that is not converted shows.
test.use({ timezoneId: "America/New_York" });

test.beforeAll(async () => {
  // The stacks of this worker copy its environment.
  process.env.WALLE_E2E_RECEIVER = await receiver.start();
});
test.afterEach(() => receiver.release());
test.afterAll(() => receiver.stop());

const asOperator = (stack: Stack) => ({
  Authorization: `Bearer ${stack.tokens.operator ?? ""}`,
});

/** Starts a replay of `orders` to the receiver through the API; its id. */
async function startReplay(
  request: APIRequestContext,
  stack: Stack,
  body: Record<string, unknown> = {}
): Promise<string> {
  const response = await request.post(
    `${stack.baseURL}/api/v1/pipelines/orders/replays`,
    {
      data: { since: "2020-01-01T00:00:00Z", target: "receiver", ...body },
      headers: asOperator(stack),
    }
  );
  expect(response.status(), await response.text()).toBe(201);
  return (await response.json()).id;
}

async function replayState(
  request: APIRequestContext,
  stack: Stack,
  id: string
): Promise<string> {
  const response = await request.get(`${stack.baseURL}/api/v1/replays/${id}`, {
    headers: asOperator(stack),
  });
  return (await response.json()).state;
}

/** How many replays there are, of any state. */
async function replayCount(stack: Stack): Promise<string | undefined> {
  return (await stack.querySystem("select count(*) from walle.replays;"))[0];
}

/** The rows of `walle.<table>` as `t`, those of the source's own partitions, `n.base` the first. */
const ofSource = (table: string) =>
  `walle.${table} t join walle.log_namespaces n
     on n.namespace = 'main'
       and t.partition >= n.base and t.partition < n.base + n.partitions`;

/** Runs `sql`, which makes `count` changes, and waits until they are in the log. */
async function logged(stack: Stack, sql: string, count: number): Promise<void> {
  // What has been trimmed counts too.
  const query = `select sum(next_offset) from ${ofSource("log_heads")};`;
  const entries = async () => Number((await stack.querySystem(query))[0]);
  const before = await entries();
  await stack.sql(sql);
  await expect.poll(entries, { timeout: 60_000 }).toBe(before + count);
}

/** Inserts orders `<customer>-1` to `-<count>` and waits until they are in the log. */
const insertLogged = (stack: Stack, customer: string, count: number) =>
  logged(
    stack,
    `insert into public.orders (customer, total)
       select '${customer}-' || n, n from generate_series(1, ${count}) as n;`,
    count
  );

/** The stack of `config`, once walle streams: what is written before is not captured. */
async function streaming(stacks: Stacks, config: string): Promise<Stack> {
  const stack = await stacks.get("tokens", config);
  await expect
    .poll(
      () =>
        stack.querySystem(
          "select count(*) from pg_replication_slots where active;"
        ),
      { timeout: 60_000 }
    )
    .toEqual(["1"]);
  return stack;
}

/** A whole second after everything in the log, by the log's clock, once it has passed. */
async function nextSecond(stack: Stack): Promise<Date> {
  const [at] = await stack.querySystem(
    "select ceil(extract(epoch from clock_timestamp()))::bigint;"
  );
  await expect
    .poll(
      async () =>
        (
          await stack.querySystem(
            `select clock_timestamp() > to_timestamp(${at});`
          )
        )[0]
    )
    .toBe("t");
  return new Date(Number(at) * 1000);
}

/** The parts of a `datetime-local` input, in the order of the browser's own language. */
interface Clock {
  dayFirst: boolean;
  twelveHours: boolean;
}

/** Types `parts` into `input` from its first part on, as a person does. */
async function typeParts(input: Locator, parts: string[]): Promise<void> {
  const { keyboard } = input.page();
  // It starts at the first part only when it gets the focus anew.
  await input.blur();
  await input.focus();
  for (const part of parts) {
    await keyboard.type(part);
    // A full part moves on by itself, but a year can have more digits.
    if (part.length === 4) {
      await keyboard.press("ArrowRight");
    }
  }
}

/** Empties every part of `input`. */
async function clearTime(input: Locator): Promise<void> {
  const { keyboard } = input.page();
  await input.blur();
  await input.focus();
  for (let part = 0; part < 7; part += 1) {
    await keyboard.press("Backspace");
    await keyboard.press("ArrowRight");
  }
  expect(
    await input.evaluate((e) => (e as HTMLInputElement).validity.badInput)
  ).toBe(false);
}

/** How `input` takes a time: Playwright's `locale` does not decide it. Leaves it empty. */
async function clockOf(input: Locator): Promise<Clock> {
  await typeParts(input, ["01", "02", "2024", "03", "04", "05"]);
  // It has no value while the part after the seconds is missing.
  const twelveHours = (await input.inputValue()) === "";
  if (twelveHours) {
    await input.page().keyboard.type("AM");
  }
  await expect(input).toHaveValue(/^2024-(?:01-02|02-01)T03:04:05$/u);
  const dayFirst = (await input.inputValue()).startsWith("2024-02");
  await clearTime(input);
  return { dayFirst, twelveHours };
}

/** What to type for `at`, in the zone of the page. */
function partsOf(at: Date, { dayFirst, twelveHours }: Clock): string[] {
  const parts = new Intl.DateTimeFormat("en-US", {
    day: "2-digit",
    hour: "2-digit",
    hourCycle: twelveHours ? "h12" : "h23",
    minute: "2-digit",
    month: "2-digit",
    second: "2-digit",
    timeZone: "America/New_York",
    year: "numeric",
  }).formatToParts(at);
  const part = (type: string) => parts.find((p) => p.type === type)?.value;
  return [
    part(dayFirst ? "day" : "month"),
    part(dayFirst ? "month" : "day"),
    part("year"),
    part("hour"),
    part("minute"),
    part("second"),
    part("dayPeriod"),
  ].filter((text) => text !== undefined);
}

async function typeTime(input: Locator, at: Date): Promise<void> {
  await typeParts(input, partsOf(at, await clockOf(input)));
}

async function openDialog(page: Page, stack: Stack): Promise<Locator> {
  await page.goto(`${stack.baseURL}/replays`);
  await page.getByRole("button", { name: "Start replay" }).click();
  const dialog = page.getByRole("dialog", { name: "Start a replay" });
  await expect(dialog).toBeVisible();
  await dialog.getByLabel("Pipeline").selectOption("orders");
  await dialog.getByLabel("Target").selectOption("receiver");
  return dialog;
}

/** The id of the replay whose page is open. */
async function shownReplay(page: Page): Promise<string> {
  await expect(page).toHaveURL(/\/replays\/rp-[0-9a-f-]+$/u);
  return new URL(page.url()).pathname.split("/").at(-1) ?? "";
}

test.describe("with a log that keeps its entries", () => {
  it("a time range from the preview to its end, with a half-typed end refused", async ({
    page,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    await signedIn(page, stack);
    await insertLogged(stack, "early", 5);
    const since = await nextSecond(stack);
    await insertLogged(stack, "within", 20);
    const until = await nextSecond(stack);
    await insertLogged(stack, "late", 5);

    const dialog = await openDialog(page, stack);
    const from = dialog.getByLabel("Since", { exact: true });
    const to = dialog.getByLabel("Until (optional)");
    await typeTime(from, since);
    const utc = (at: Date) => at.toISOString().replace(".000Z", "Z");
    await expect(dialog).toContainText(`UTC: ${utc(since)}`);

    const day = partsOf(until, await clockOf(to)).slice(0, 3);
    // Only a part of the end: for the page the field is as empty as one never touched.
    await typeParts(to, day);
    await expect(to).toHaveValue("");
    const preview = dialog.getByRole("region", {
      name: "What would be replayed",
    });
    await dialog.getByRole("button", { name: "Preview" }).click();
    const refusal = dialog.getByRole("alert");
    await expect(refusal).toHaveText("Complete the end time, or clear it.");
    await expect(to).toBeFocused();
    await expect(preview).toHaveCount(0);

    // Cleared, the end is open. A part typed after the preview changes nothing the page can see,
    // and the start is refused all the same.
    await clearTime(to);
    await dialog.getByRole("button", { name: "Preview" }).click();
    await expect(preview).toContainText("At most 25 changes");
    await typeParts(to, day);
    const count = await replayCount(stack);
    await dialog.getByRole("button", { name: "Start replay" }).click();
    await expect(refusal).toHaveText("Complete the end time, or clear it.");
    await expect(to).toBeFocused();
    expect(await replayCount(stack)).toBe(count);

    await clearTime(to);
    await typeTime(to, until);
    await expect(dialog).toContainText(`UTC: ${utc(until)}`);
    await dialog.getByRole("button", { name: "Preview" }).click();
    await expect(preview).toContainText("At most 20 changes");
    await expect(preview).not.toContainText("The end is open");
    await dialog.getByRole("button", { name: "Start replay" }).click();

    const id = await shownReplay(page);
    const main = page.getByRole("main");
    await expect(main.getByText("completed", { exact: true })).toBeVisible({
      timeout: 60_000,
    });
    await expect(main).toContainText("20 delivered, 0 filtered, 0 skipped");
    await expect(main).toContainText("0 of 20 entries left");
    const expected = Array.from({ length: 20 }, (_, n) => `within-${n + 1}`);
    expect(receiver.customers(id)).toEqual(expected.sort());
  });

  it("a key above 2^53 reaches the sink and the detail view as typed", async ({
    page,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    await signedIn(page, stack);
    // As JavaScript numbers these two are the same.
    const [key, neighbour] = ["9007199254740993", "9007199254740992"];
    await insertLogged(stack, "other", 3);
    await logged(
      stack,
      `insert into public.orders (id, customer, total)
         values (${neighbour}, 'neighbour', 1), (${key}, 'exact', 2);`,
      2
    );

    const dialog = await openDialog(page, stack);
    await typeTime(
      dialog.getByLabel("Since", { exact: true }),
      new Date("2024-01-02T15:04:05Z")
    );
    await dialog.getByLabel("Table").fill("public.orders");
    await dialog.getByRole("button", { name: "Add table" }).click();
    await dialog.getByLabel("Key 1 id").fill(key);
    const preview = dialog.getByRole("region", {
      name: "What would be replayed",
    });
    await dialog.getByRole("button", { name: "Preview" }).click();
    await expect(preview).toContainText("Keys: 1 key.");
    await dialog.getByRole("button", { name: "Start replay" }).click();

    const id = await shownReplay(page);
    const main = page.getByRole("main");
    await expect(main.getByText("completed", { exact: true })).toBeVisible({
      timeout: 60_000,
    });
    await expect(main).toContainText("1 delivered");
    await expect(main).toContainText(`id=${key}`);
    expect(receiver.customers(id)).toEqual(["exact"]);
    const sent = receiver.got.find((r) => r.replay === id)?.body ?? "";
    expect(sent).toMatch(new RegExp(`"id":\\{[^}]*"v":"?${key}"?\\D`, "u"));
  });

  it("cancel an open replay from the filtered list", async ({
    page,
    request,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    await signedIn(page, stack);
    await insertLogged(stack, "slow", 120);
    const id = await startReplay(request, stack, { rate: 1 });
    await page.goto(`${stack.baseURL}/replays?state=running`);
    const row = page.getByRole("row").filter({ hasText: id });
    await expect(row).toContainText("running", { timeout: 60_000 });
    await row.getByRole("button", { name: `Cancel ${id}` }).click();
    const question = page.getByRole("dialog", { name: `Cancel ${id}?` });
    await question.getByRole("button", { name: "Cancel replay" }).click();
    await expect(
      page.getByText(`${id} is cancelled`, { exact: true })
    ).toBeVisible();
    await expect(question).toHaveCount(0);
    await expect(row).toHaveCount(0);
    expect(await replayState(request, stack, id)).toBe("cancelled");
    await page.goto(`${stack.baseURL}/replays?state=cancelled`);
    await expect(row).toContainText("cancelled");
    await expect(row.getByRole("button")).toHaveCount(0);
  });

  it("a replay that ends while its cancel is asked about", async ({
    page,
    request,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    await signedIn(page, stack);
    await insertLogged(stack, "ends", 5);
    receiver.hold();
    const id = await startReplay(request, stack);
    await page.goto(`${stack.baseURL}/replays?state=running`);
    const row = page.getByRole("row").filter({ hasText: id });
    await expect(row).toContainText("running", { timeout: 60_000 });
    await row.getByRole("button", { name: `Cancel ${id}` }).click();
    const question = page.getByRole("dialog", { name: `Cancel ${id}?` });
    await expect(question).toBeVisible();

    receiver.release();
    await expect
      .poll(() => replayState(request, stack, id), { timeout: 60_000 })
      .toBe("completed");
    // The list drops it; the question stays, and its answer says what became of the replay.
    await expect(row).toHaveCount(0);
    await expect(question).toBeVisible();
    await question.getByRole("button", { name: "Cancel replay" }).click();
    await expect(question.getByRole("alert")).toContainText("completed");
    await question.getByRole("button", { name: "Cancel", exact: true }).click();
    await expect(question).toHaveCount(0);
    expect(await replayState(request, stack, id)).toBe("completed");
  });

  it("a viewer sees replays, but no key and nothing to change them with", async ({
    page,
    request,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    // A key that is nowhere else on the page.
    const key = "8007199254740881";
    await logged(
      stack,
      `insert into public.orders (id, customer, total) values (${key}, 'secret', 1);`,
      1
    );
    await signedIn(page, stack, "operator");
    receiver.hold();
    const id = await startReplay(request, stack, {
      keys: [{ id: key }],
      tables: ["public.orders"],
    });
    await expect
      .poll(() => receiver.got.some((r) => r.replay === id), {
        timeout: 60_000,
      })
      .toBe(true);
    const main = page.getByRole("main");
    const row = page.getByRole("row").filter({ hasText: id });
    const start = main.getByRole("button", { name: "Start replay" });
    const cancel = `Cancel ${id}`;
    /** Opens `path`; what the page offers is settled once it says who is signed in. */
    const open = async (path: string, who: "operator" | "viewer") => {
      await page.goto(`${stack.baseURL}${path}`);
      await expect(page.getByText(who, { exact: true })).toBeVisible();
    };

    // The same pages as an operator first, so that what the viewer misses is known to be there.
    await open("/replays", "operator");
    await expect(row).toContainText("running");
    await expect(row.getByRole("button", { name: cancel })).toBeVisible();
    await expect(start).toBeVisible();
    await open(`/replays/${id}`, "operator");
    await expect(main.getByRole("button", { name: cancel })).toBeVisible();
    await expect(main).toContainText(`id=${key}`);

    await page.context().clearCookies();
    await signedIn(page, stack, "viewer");
    await open("/replays", "viewer");
    await expect(row).toContainText("running");
    await expect(row.getByRole("button")).toHaveCount(0);
    await expect(start).toHaveCount(0);
    await open(`/replays/${id}`, "viewer");
    await expect(main.getByRole("heading", { name: id })).toBeVisible();
    await expect(main.getByText("running", { exact: true })).toBeVisible();
    await expect(main).toContainText("1 key");
    await expect(main).toContainText("Needs data:read");
    await expect(main.getByRole("button", { name: cancel })).toHaveCount(0);
    expect(await page.content()).not.toContain(key);
  });

  it("the list, a replay and the dialog have no serious violations", async ({
    page,
    request,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    await signedIn(page, stack);
    await insertLogged(stack, "axe", 5);
    receiver.hold();
    const id = await startReplay(request, stack);
    await expect
      .poll(() => replayState(request, stack, id), { timeout: 60_000 })
      .toBe("running");
    await forWidthsAndThemes(page, async (check) => {
      await page.goto(`${stack.baseURL}/replays`);
      await expect(page.getByRole("link", { name: id })).toBeVisible();
      await check("list");
      await page.getByRole("button", { name: `Cancel ${id}` }).click();
      await expect(
        page.getByRole("dialog", { name: `Cancel ${id}?` })
      ).toBeVisible();
      await check("question");
      await page.goto(`${stack.baseURL}/replays/${id}`);
      await expect(page.getByRole("table", { name: "Ranges" })).toBeVisible();
      await check("detail");
      const dialog = await openDialog(page, stack);
      await dialog.getByLabel("Offset ranges").check();
      await dialog.getByLabel("Range 1 partition").fill("0");
      await dialog.getByLabel("Range 1 first offset").fill("0");
      await dialog.getByRole("button", { name: "Preview" }).click();
      await expect(
        dialog.getByRole("table", { name: "Preview" })
      ).toBeVisible();
      await check("dialog with a preview");
    });
  });

  it("the keyboard gets its place back on Escape, and starts a replay", async ({
    page,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays");
    await signedIn(page, stack);
    await insertLogged(stack, "keyboard", 3);
    await page.goto(`${stack.baseURL}/replays`);
    const open = page.getByRole("button", { name: "Start replay" });
    const dialog = page.getByRole("dialog", { name: "Start a replay" });
    const { keyboard } = page;
    /** Tabs on until `target` has the focus. */
    const tabTo = async (target: Locator) => {
      for (let presses = 0; presses < 40; presses += 1) {
        if (await target.evaluate((e) => e === document.activeElement)) {
          return;
        }
        await keyboard.press("Tab");
      }
      await expect(target).toBeFocused();
    };
    await tabTo(open);
    await keyboard.press("Enter");
    await expect(dialog).toBeVisible();
    await keyboard.press("Escape");
    await expect(dialog).toHaveCount(0);
    await expect(open).toBeFocused();

    await keyboard.press("Enter");
    await tabTo(dialog.getByLabel("Pipeline"));
    await keyboard.type("orders");
    await tabTo(dialog.getByLabel("Since", { exact: true }));
    await typeTime(
      dialog.getByLabel("Since", { exact: true }),
      new Date("2024-01-02T15:04:05Z")
    );
    await tabTo(dialog.getByRole("button", { name: "Preview" }));
    await keyboard.press("Enter");
    // The preview takes the focus, so that it is read out.
    await expect(
      dialog.getByRole("region", { name: "What would be replayed" })
    ).toBeFocused();
    await tabTo(dialog.getByRole("button", { name: "Start replay" }));
    await keyboard.press("Enter");
    await shownReplay(page);
    await expect(
      page.getByRole("main").getByText("completed", { exact: true })
    ).toBeVisible({ timeout: 60_000 });
  });
});

/** Runs `screens` at two widths in both themes, with a check for axe's findings and overflow. */
async function forWidthsAndThemes(
  page: Page,
  screens: (check: (screen: string) => Promise<void>) => Promise<void>
): Promise<void> {
  for (const width of [1280, 375]) {
    await page.setViewportSize({ width, height: 900 });
    await forBothThemes(page, async (scheme) => {
      await screens(async (screen) => {
        const where = `${screen}, ${scheme}, ${width} px`;
        await expect(page.locator('[aria-busy="true"]')).toHaveCount(0);
        // A button that changes its colour has neither of the two for a moment.
        await page.evaluate(async () => {
          await Promise.allSettled(
            document.getAnimations().map((a) => a.finished)
          );
        });
        expect(await seriousViolations(page), where).toEqual([]);
        const overflow = await page.evaluate(
          () => document.documentElement.scrollWidth - window.innerWidth
        );
        expect(overflow, `horizontal scroll: ${where}`).toBeLessThanOrEqual(0);
      });
    });
  }
}

test.describe("with a log that was trimmed", () => {
  const SINCE = new Date("2024-01-02T15:04:05Z");

  /** The first rows are gone from the log, and `left-*` are kept by the paused pipeline `slow`. */
  async function trimmed(
    request: APIRequestContext,
    stack: Stack
  ): Promise<void> {
    const starts = async () => {
      const [gone] = await stack.querySystem(
        `select count(*) from ${ofSource("log_starts")} where start_offset > 0;`
      );
      return Number(gone);
    };
    if ((await starts()) === 4) {
      return;
    }
    await insertLogged(stack, "gone", 40);
    await expect.poll(starts, { timeout: 60_000 }).toBe(4);
    const response = await request.post(
      `${stack.baseURL}/api/v1/pipelines/slow/pause`,
      { data: { reason: "keeps the log" }, headers: asOperator(stack) }
    );
    expect(response.ok()).toBe(true);
    // Until its workers have stopped.
    await expect
      .poll(
        async () => {
          const status = await request.get(
            `${stack.baseURL}/api/v1/pipelines/slow`,
            { headers: asOperator(stack) }
          );
          const { observed } = (await status.json()).paused;
          return observed.map((o: { paused: boolean }) => o.paused);
        },
        { timeout: 60_000 }
      )
      .toEqual([true]);
    await insertLogged(stack, "left", 10);
  }

  it("a trimmed selection is explained, and what is left can be replayed", async ({
    page,
    request,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays-trimmed");
    await trimmed(request, stack);
    await signedIn(page, stack);
    const dialog = await openDialog(page, stack);
    await typeTime(dialog.getByLabel("Since", { exact: true }), SINCE);
    const count = await replayCount(stack);
    await dialog.getByRole("button", { name: "Preview" }).click();
    const gone = dialog.getByRole("region", { name: "Trimmed entries" });
    await expect(gone.getByRole("alert")).toHaveText(
      "Part of this selection is no longer in the log. Nothing was started."
    );
    const starts = await stack.querySystem(
      `select start_offset from ${ofSource("log_starts")} order by partition;`
    );
    const rows = gone
      .getByRole("table", { name: "Trimmed partitions" })
      .getByRole("row");
    await expect(rows).toHaveCount(5);
    for (const [partition, start] of starts.entries()) {
      const cells = rows.nth(partition + 1).getByRole("cell");
      await expect(cells.nth(0)).toHaveText(String(partition));
      await expect(cells.nth(1)).toHaveText("since 2024-01-02T15:04:05Z");
      await expect(cells.nth(2)).toHaveText(start);
    }
    await expect(
      dialog.getByRole("button", { name: "Start replay" })
    ).toHaveCount(0);
    expect(await replayCount(stack)).toBe(count);

    await gone.getByRole("button", { name: "Preview what is left" }).click();
    const preview = dialog.getByRole("region", {
      name: "What would be replayed",
    });
    await expect(preview).toContainText("Trimmed entries are left out");
    await dialog.getByRole("button", { name: "Start replay" }).click();
    const id = await shownReplay(page);
    await expect(
      page.getByRole("main").getByText("completed", { exact: true })
    ).toBeVisible({ timeout: 60_000 });
    const expected = Array.from({ length: 10 }, (_, n) => `left-${n + 1}`);
    expect(receiver.customers(id)).toEqual(expected.sort());
  });

  it("the dialog with a trimmed result has no serious violations", async ({
    page,
    request,
    stacks,
  }) => {
    const stack = await streaming(stacks, "replays-trimmed");
    await trimmed(request, stack);
    await signedIn(page, stack);
    await forWidthsAndThemes(page, async (check) => {
      const dialog = await openDialog(page, stack);
      await typeTime(dialog.getByLabel("Since", { exact: true }), SINCE);
      await dialog.getByRole("button", { name: "Preview" }).click();
      const gone = dialog.getByRole("region", { name: "Trimmed entries" });
      await expect(gone).toBeFocused();
      await check("dialog with a trimmed result");
      await page.keyboard.press("Escape");
      await expect(dialog).toHaveCount(0);
      await expect(
        page.getByRole("button", { name: "Start replay" })
      ).toBeFocused();
    });
  });
});
