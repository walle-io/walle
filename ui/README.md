# walle web UI

React + Vite single-page app, built and tested with bun only (no Node, npm or pnpm).

| Command           | What it does                                                        |
| ----------------- | ------------------------------------------------------------------- |
| `just ui-install` | `bun install --frozen-lockfile`                                     |
| `just ui`         | production build into `dist/` (`.br` copies, budget, license page)  |
| `just ui-check`   | drift check of the generated client, lint, types, tests, build      |
| `just ui-dev`     | Vite on 5173, proxying `/api` and `/auth` to `127.0.0.1:8464`       |
| `just ui-e2e`     | Playwright against a real walle, Postgres 17 and Dex (needs Docker) |

`src/api/schema.gen.ts` is generated from `../openapi.json` (`bun run gen:api`) and committed;
`just ui-check` fails when it is stale.

Tests run under the bun runtime with happy-dom and the forks pool (jsdom does not start under bun).
Lint is Biome with the Ultracite preset; never run `ultracite init`.

Build budget: initial JS 180 KB gzip, CSS 25 KB gzip, `dist` 1.5 MB raw (`scripts/budget.ts`).
Bundled JS licenses are limited to MIT, ISC, Apache-2.0, BSD-2/3-Clause, 0BSD and OFL-1.1
(`scripts/licenses.ts`).

## End-to-end tests

`e2e/` runs Playwright (Chromium) against a real `target/debug/walle`, with Postgres 17 (and Dex for
the `oidc` mode) started by `e2e/stack.ts` through `docker run`. The three modes are the configs in
`e2e/configs/`: `none`, `tokens` and `oidc`. `just ui-e2e` builds walle and `dist`, checks that the
Dex digest is the same in the testkit, the compose file and `stack.ts`, then runs `bun run e2e`.
Every test fails on a CSP violation (the `cspGuard` fixture), and `a11y.spec.ts` runs axe over every
page in both themes at 1280 and 375 px.

`bun --bun x playwright install chromium` downloads the browser (bun 1.3's fetch fails the download
with `ERR_TLS_CERT_ALTNAME_INVALID`; CI uses bun 1.4). Where it cannot be used, set
`WALLE_E2E_CHROMIUM` to a Chromium or Chrome for Testing binary. Traces of failed tests are in
`test-results/`, and each stack's walle log is `test-results/walle-<mode>.log`.
