import { defineConfig, devices } from "@playwright/test";

/**
 * The end-to-end suite: a real walle with Postgres (and Dex) from `e2e/stack.ts`, driven in
 * Chromium. Run it with `bun run e2e` after `cargo build -p walle` and `bun run build`
 * (`just ui-e2e` does all three). `WALLE_E2E_CHROMIUM` points at a Chromium or Chrome for Testing
 * binary when `playwright install chromium` cannot be used (bun 1.3's fetch fails its download).
 */
const executablePath = process.env.WALLE_E2E_CHROMIUM;
const launchOptions = executablePath ? { executablePath } : {};

/**
 * The docs screenshots (`e2e/screenshots.spec.ts`) are a project of their own that exists only with
 * `WALLE_SCREENSHOTS=1` (`just screenshots`), so the normal suite neither lists nor runs them.
 */
const SCREENSHOTS = "screenshots.spec.ts";
const screenshots = process.env.WALLE_SCREENSHOTS === "1";

export default defineConfig({
  testDir: "e2e",
  outputDir: "test-results/artifacts",
  globalSetup: "./e2e/global-setup.ts",
  globalTeardown: "./e2e/global-teardown.ts",
  // One worker: the stacks (Postgres, Dex, walle) are shared by every spec of a mode.
  workers: 1,
  fullyParallel: false,
  forbidOnly: Boolean(process.env.CI),
  retries: 0,
  // A first use of a mode starts its stack: Postgres, then walle until it is ready.
  timeout: 180_000,
  expect: { timeout: 20_000 },
  reporter: [["list"]],
  use: {
    colorScheme: "light",
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
  },
  projects: [
    {
      name: "chromium",
      testIgnore: SCREENSHOTS,
      use: { ...devices["Desktop Chrome"], launchOptions },
    },
    ...(screenshots
      ? [
          {
            name: "screenshots",
            testMatch: SCREENSHOTS,
            // The framing of the committed images: 1280x800 at 2x.
            use: {
              ...devices["Desktop Chrome"],
              deviceScaleFactor: 2,
              launchOptions,
              viewport: { width: 1280, height: 800 },
            },
          },
        ]
      : []),
  ],
});
