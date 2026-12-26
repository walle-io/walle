import AxeBuilder from "@axe-core/playwright";
import type { Page } from "@playwright/test";
import { test as base } from "@playwright/test";
import type { Mode, Stack } from "./stack";
import { startStack } from "./stack";

export const { expect } = base;

/**
 * Hands out the stack of a mode (with the mode's config, or `config` from `e2e/configs/`), starting
 * it on first use; the worker stops them all at its end.
 */
export interface Stacks {
  get: (mode: Mode, config?: string) => Promise<Stack>;
}

type Scheme = "light" | "dark";

/** A CSP report: a `securitypolicyviolation` event, or a console error that names the policy. */
const CSP_CONSOLE = /content[ -]security[ -]policy/iu;

export const test = base.extend<{ cspGuard: undefined }, { stacks: Stacks }>({
  stacks: [
    // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the fixtures a function uses from its parameter pattern
    async ({}, use) => {
      const started = new Map<string, Promise<Stack>>();
      await use({
        get(mode, config = mode) {
          const key = `${mode}/${config}`;
          let stack = started.get(key);
          if (!stack) {
            stack = startStack(mode, config);
            started.set(key, stack);
          }
          return stack;
        },
      });
      await Promise.all(
        [...started.values()].map((s) => s.then((it) => it.stop()))
      );
    },
    { scope: "worker", timeout: 120_000 },
  ],

  /**
   * Review Focus 5: a library that injects a `<style>`, evals, or sets an inline handler breaks the
   * CSP at run time. Every test collects `securitypolicyviolation` events (through an init script,
   * which runs on every navigation) and console errors naming the policy, and fails on any.
   */
  cspGuard: [
    async ({ page }, use) => {
      const reports: string[] = [];
      await page.exposeFunction("__walleCspReport", (report: string) => {
        reports.push(report);
      });
      await page.addInitScript(() => {
        document.addEventListener("securitypolicyviolation", (event) => {
          (
            window as unknown as { __walleCspReport: (report: string) => void }
          ).__walleCspReport(
            `${event.violatedDirective} blocked ${event.blockedURI || "inline"} (${event.sample})`
          );
        });
      });
      page.on("console", (message) => {
        if (message.type() === "error" && CSP_CONSOLE.test(message.text())) {
          reports.push(`console: ${message.text()}`);
        }
      });
      page.on("pageerror", (error) => {
        if (CSP_CONSOLE.test(error.message)) {
          reports.push(`pageerror: ${error.message}`);
        }
      });
      await use(undefined);
      expect(reports, "CSP violations").toEqual([]);
    },
    { auto: true },
  ],
});

/**
 * Signs `page` in without the UI: the page posts a token to `/auth/token`, which sets the session
 * cookie in its context. `none` mode needs no sign-in.
 */
export async function signedIn(
  page: Page,
  stack: Stack,
  who: "operator" | "viewer" = "operator"
): Promise<void> {
  if (stack.mode === "none") {
    return;
  }
  const token = stack.tokens[who];
  if (!token) {
    throw new Error(`the ${stack.mode} stack has no ${who} token`);
  }
  // From inside the page: Playwright's own request client, run by bun, cannot take this
  // response's Set-Cookie (it fails parsing the cookie's path as a URL).
  await page.goto(`${stack.baseURL}/auth/options`);
  const status = await page.evaluate(async (credential) => {
    const response = await fetch("/auth/token", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token: credential }),
    });
    return response.status;
  }, token);
  expect(status, "POST /auth/token").toBe(204);
}

/** Runs `fn` with the page's `prefers-color-scheme` light, then dark. */
export async function forBothThemes(
  page: Page,
  fn: (scheme: Scheme) => Promise<void>
): Promise<void> {
  for (const scheme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme: scheme });
    await fn(scheme);
  }
}

/** What axe finds on the page as it is, of the impacts `serious` and `critical`. */
export async function seriousViolations(page: Page): Promise<string[]> {
  const { violations } = await new AxeBuilder({ page }).analyze();
  return violations
    .filter((v) => v.impact === "serious" || v.impact === "critical")
    .map(
      (v) =>
        `${v.impact} ${v.id}: ${v.help}\n${v.nodes
          .map((n) => `  ${n.target.join(" ")}  ${n.failureSummary ?? ""}`)
          .join("\n")}`
    );
}

/** Inserts `count` orders, one statement each, so they arrive as separate changes. */
export async function insertOrders(
  stack: Stack,
  customer: string,
  count = 1
): Promise<void> {
  for (let i = 1; i <= count; i += 1) {
    await stack.sql(
      `insert into public.orders (customer, total) values ('${customer}', ${i});`
    );
  }
}

/**
 * Signs in through the UI and Dex: the sign-in page's button, then Dex's login form. Returns the
 * main-frame navigation URLs from the click on (the page keeps recording), in order.
 */
export async function signInWithDex(
  page: Page,
  stack: Stack,
  user: "alice" | "bob",
  returnTo = "/"
): Promise<string[]> {
  const { dex } = stack;
  if (!dex) {
    throw new Error("this stack has no Dex");
  }
  await page.goto(
    `${stack.baseURL}/sign-in?return_to=${encodeURIComponent(returnTo)}`
  );
  const visited: string[] = [];
  // Navigation requests, so a redirect that never commits a page (Dex's logout) is still seen.
  page.on("request", (request) => {
    if (request.isNavigationRequest() && request.frame() === page.mainFrame()) {
      visited.push(request.url());
    }
  });
  // Committed URLs too: the app's own bounce to /sign-in is a history-API navigation, which
  // makes no request.
  page.on("framenavigated", (frame) => {
    if (frame === page.mainFrame()) {
      visited.push(frame.url());
    }
  });
  await page.getByRole("button", { name: "Sign in with Dex" }).click();
  await page.getByLabel("Email Address").fill(dex[user].email);
  await page.getByLabel("Password").fill(dex[user].password);
  await page.getByRole("button", { name: "Login" }).click();
  return visited;
}
