# Plan 8b decisions: open questions and recommended answers

For [plan 8b](2026-12-02-ui.md). Each entry gives the question, the recommendation the plan implements, the alternatives, and the cost if the recommendation is wrong. Entries marked **(owner)** need an explicit answer. For the rest, "as recommended" is enough. The plan is adjusted before Phase 2 starts.

Library facts were checked on crates.io, npm, GitHub and RustSec on 2026-11-29 (table at the end).

**Revision 2 (owner answers, 2026-11-29).** Approved as recommended:
- D1: one plan.
- D3: `ui` on by default with the committed placeholder; release builds fail without the real UI.
- D8: the token is exchanged for a server session.
- D9: 1 h idle and 12 h maximum, both configurable; no refresh tokens.
- D10: the `Lax` sign-in-state cookie.
- D13: refuse, and audit as `denied`.
- D18: no audit page in 8b.
- D19: root only for now; sub-path support is a later item.
- D25: ignore RUSTSEC-2023-0071, with the reason (public-key verification only).

Two changes:
- **bun exclusively** (D27): no pnpm, npm, npx or node CLI anywhere, not in the justfile, CI, the Dockerfile or the docs. D2, D3, D5, D6, D7, D22 and D23 are updated.
- **Ultracite** on Biome (D28).

## Scope

**D1. What Phase 2 covers (owner: one plan).** Recommended: one plan of 16 tasks, ordered so that the UI is usable (in `none`, `tokens` and `proxy` modes) before OIDC lands:
1. UI workspace, typed client and drift check
2. required roles in the OpenAPI document, and the UI's permission table
3. the `walle-ui` crate: embedded assets, SPA fallback, cache headers, CSP
4. app shell, design tokens, themes and shared components
5. overview
6. pipeline detail, with pause and resume
7. DLQ browser
8. backfills
9. schema history
10. live tail
11. sessions: store, cookie, CSRF, token sign-in, sign-in audit
12. OIDC sign-in and logout
13. sign-in and sign-out in the UI
14. packaging: Dockerfile, CI jobs, compose with a Dex profile
15. end-to-end tests with Playwright and axe
16. docs, screenshots and final verification

Not in scope: config editing, an audit page (D18), serving under a sub-path (D19), OIDC back-channel logout, refresh tokens, a pipeline graph, and per-message traces.

Alternative: split into 8b-1 (Tasks 1–10, 14–16 without OIDC) and 8b-2 (Tasks 11–13). That makes two reviews and two merges, but the UI ships sooner. — Owner: one plan, or two?

## Layout

**D2. Where the code lives.** Recommended:
- `ui/` at the repository root: the bun project (React app, tests, Playwright suite, build scripts). It holds no Rust code.
- `crates/ui` (`walle-ui`): a small crate that embeds `ui/dist` and serves it as an axum `Router`. It has no dependency on `walle-api`.
- `walle-api` gains `session.rs`, `oidc/` and `routes/auth.rs`, plus `app.rs`, which joins `/api/v1`, `/auth` and the UI into one router. OIDC is one more `Authenticator`, as 8a planned. The chain, `Principal` and `Authorizer` keep their shape.
- Browser-flow endpoints live under `/auth/*`. They are outside `/api/v1` and outside the OpenAPI document. They are redirects and cookies, not part of the automation contract, and a generated client has no use for them.

— Cost if wrong: files move.

## Embedding and serving

**D3. Embedding crate (owner, for the default).** Recommended: `rust-embed` 8.14 (72.6M downloads, released 2026-11-11, MIT), plus a serving handler of about 150 lines in `walle-ui`.
- **Compression:** `bun run build` writes a `.br` file next to every text asset, using bun's built-in brotli (D27; no extra dependency). The handler serves the `.br` file when `Accept-Encoding` includes `br`, and the raw file otherwise.
- **Feature:** a cargo feature `ui` in `walle` (→ `walle-api/ui` → optional `walle-ui`), **on by default**.
- **Builds without bun:** `walle-ui`'s `build.rs` points rust-embed at `ui/dist` when `ui/dist/index.html` exists. Otherwise it uses a committed placeholder page ("this walle was built without the web UI; run `just ui`") and prints a cargo warning. So `just ci` builds and tests the serving code without bun.
- **Release builds:** `WALLE_UI_REQUIRE_DIST=1` makes `build.rs` fail when `ui/dist` is missing. It is set in the Dockerfile and `release.yml`, so a release cannot ship the placeholder.
- **Opting out:** `--no-default-features --features kafka` builds without any UI code.
- **Debug builds:** rust-embed reads the files from disk at run time, so `bun run build` is enough to see a change without recompiling walle.

Alternatives:
- `memory-serve` 2.4 (tweedegolf). It has compression, ETags and SPA fallback built in, but only 0.1M downloads.
- `axum-embed` 0.1: last release 2023-12, stale.
- Feature `ui` **off** by default, enabled only by the release builds. This is simpler, but `just ci` then never compiles the serving code, and `cargo build` gives no UI.

— Owner: on by default with the placeholder (recommended), or off by default?

**D4. Routing, caching and headers.** Recommended:
- **Routing order:**
  - `/api/v1/*`: the API as today, with `401` before `404` and problem errors.
  - `/auth/*`: the sign-in flow.
  - Every other path is the UI. An existing file is served as is. Any other `GET` or `HEAD` whose `Accept` includes `text/html` gets `index.html` (the SPA fallback). Anything else is a plain `404`, so a missing `/assets/x.js` never returns HTML that a browser would then cache as JavaScript.
- **Caching:** files under `/assets/` have hashed names and get `Cache-Control: public, max-age=31536000, immutable`. Everything else, including `index.html`, gets `no-cache`. ETags come from rust-embed's SHA-256 of each file, and `If-None-Match` returns `304`.
- **Auth:** UI assets are served without authentication, since they contain no data and the sign-in page must load. The browser guard still applies, so `none` mode still requires a loopback `Host`.
- **Headers on every UI response:**
  - `Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'`
  - `X-Content-Type-Options: nosniff`
  - `Referrer-Policy: no-referrer`
  - `Cross-Origin-Opener-Policy: same-origin`
  - `Permissions-Policy: camera=(), microphone=(), geolocation=()`
- **What the CSP rules out:** no inline scripts or inline `<style>` elements. React's `style` props are set through the CSSOM, which CSP allows. Libraries that inject `<style>` elements are excluded. The Playwright suite fails on any `securitypolicyviolation` event.
- **Theme before first paint:** a small external `/theme-init.js`, loaded with a blocking `<script>` in `<head>`, sets the theme. That avoids a flash of the wrong theme without an inline script.

— Cost if wrong: header tweaks.

## UI stack

**D5. Framework and tools.** The owner-approved stack, with versions and the refinements below:

| Piece | Choice | Why |
|---|---|---|
| UI | React 19.3, react-dom 19.3 | approved |
| Build | Vite 8.4, `@vitejs/plugin-react` 6.3 | approved |
| Language | **TypeScript 5.9.3, not 7.0** | `openapi-typescript` 7.13 declares a peer dependency on `typescript ^5.x` and builds its output with the TypeScript 5 compiler API. TypeScript 7 (the native port) does not offer that API the same way. Move to 7 when openapi-typescript supports it. |
| Data | TanStack Query 5.108 | approved; polling, cache, retries, mutations |
| Routing | TanStack Router 1.170, **code-based route tree** | About 10 routes, so file-based routing's code generator (`@tanstack/router-plugin`, 9 dependencies, and a generated file to keep in sync) is not needed. Typed params and search work the same. |
| Styles | Tailwind 4.3 with `@tailwindcss/vite` | approved; CSS-first tokens, one CSS file, CSP-safe |
| Components | `radix-ui` 1.8 (the unified package, tree-shaken) plus shadcn-style components copied into `ui/src/components/ui` | approved; accessible primitives, no shadcn CLI dependency |
| Class helpers | `clsx` 2.1, `tailwind-merge` 3.7 | standard pair; no `class-variance-authority`, since plain variant maps are enough |
| Icons | `lucide-react` (ISC) | tree-shaken SVG icons |
| Charts | none: one own SVG sparkline component | Only the rate history kept in the browser is drawn, so a chart library would mostly add bundle weight. |
| SSE | `fetch` plus `eventsource-parser` 4.1 (0 dependencies, 117M/week) | `EventSource` hides HTTP statuses (the tail's `429` and `403`), reconnects by itself (the tail has no resume), and cannot be aborted cleanly. |
| Client | `openapi-typescript` 7.13 plus `openapi-fetch` 0.17 | approved; types only and a 6 KB runtime |
| Lint and format | **Biome 2.6 with the Ultracite 8.3 preset** (D28) | One tool instead of ESLint 10, typescript-eslint, Prettier and their plugins (about 30 transitive packages). Ultracite supplies a strict, maintained rule set for TS, React, a11y and Vitest. |
| Unit tests | Vitest 5.1 (forks pool), Testing Library (react 16.3, user-event 14.6, jest-dom 8.0), **happy-dom 21** | approved. Under the bun runtime, jsdom 31 fails to start (D27), and happy-dom passes. happy-dom has one maintainer but 35M downloads a week. |
| API fakes | a small `fakeFetch` helper passed to `openapi-fetch`'s `fetch` option | no MSW: fewer dependencies, and the client already takes a `fetch` |
| E2E | Playwright 1.65 (Chromium), `@axe-core/playwright` 4.14 | approved; axe is MPL-2.0, used in tests only and never shipped |
| Package manager and runtime | **bun 1.4.5** (`packageManager: "bun@1.4.5"`, `bun.lock`) | owner: bun exclusively; no npm, npx, pnpm or node CLI anywhere (D27) |
| Fonts | system UI and monospace stacks by default; at most one self-hosted `woff2` subset (≤ 60 KB) if the design pass (Task 4) asks for one | No external font host, which the CSP forbids anyway. |

**License policy for JS:** packages that ship in the bundle must be MIT, ISC, Apache-2.0, BSD-2/3-Clause, 0BSD, OFL-1.1 (fonts) or Unlicense. **Revision 3 (owner, 2026-11-29): Unlicense is allowed.** It is OSI-approved and a permissive public-domain dedication. It was first needed by `isbot`, which TanStack Router uses only for SSR. `ui/scripts/licenses.ts` (run with `bun`) walks the production dependency tree from `package.json` through each installed package's `package.json`, checks this, and writes `dist/THIRD-PARTY-LICENSES.txt`. The image ships that file next to the Rust license page. Dev-only tools may also be MPL-2.0 (axe).

**Vulnerabilities:** `bun audit --audit-level=high` runs in CI, on all dependencies including dev ones (bun has no production-only filter); an ignored advisory needs `--ignore=<id>` with a reason in `ui/README.md`. grype cannot see JavaScript embedded in the binary.

— Cost if wrong: one dependency swap each.

**D6. Typed client and drift check.** Recommended:
- `bun run gen:api` runs `openapi-typescript ../openapi.json -o src/api/schema.gen.ts` and the permission generator (D17). Both outputs are committed.
- CI job `ui` regenerates them and runs `git diff --exit-code ui/src/api`. A Rust change to `openapi.json` without a regenerated client therefore fails CI.
- `just ui-check` does the same locally (it needs bun, so it is not part of `just ci`).
- `ui/src/api/client.ts` is the only `createClient` call. Its middleware adds `x-walle-csrf` to unsafe requests (D11) and turns a `401` into a sign-in redirect.

— Cost if wrong: small.

**D7. Bundle budget.** Recommended:
- initial JavaScript (entry chunk plus its static imports) ≤ **180 KB gzip**
- CSS ≤ **25 KB gzip**
- the whole `dist`, raw files only (not the `.br` copies), ≤ **1.5 MB**

`ui/scripts/budget.ts` reads Vite's manifest, gzips with `Bun.gzipSync`, and fails the build when a limit is exceeded. No `size-limit` dependency.

Routes other than the overview are lazy chunks. Expected size: React and react-dom about 60 KB gzip, Router about 25, Query about 13, Radix pieces about 20, the app about 30 to 40.

The image gate stays at 80 MB. The image is 69.1 MB today; the UI adds about 1 MB, OIDC crypto about 1–2 MB.

— Cost if wrong: a limit changed in one file.

## Authentication in the browser

**D8. How the UI authenticates under each method (owner).** Recommended:
- **`none`:** no sign-in. The anonymous admin with `data:read` is shown as "local access (no auth)". The loopback `Host` guard keeps working.
- **`proxy`:** the proxy authenticates every request, including the static files, and the UI just calls `/api/v1/me`. An optional `api.ui.proxy_logout_url` (for example an oauth2-proxy `/oauth2/sign_out`) becomes the sign-out link.
- **`oidc`:** a session cookie (D9–D14).
- **`tokens` (owner):** "Sign in with a token" on the sign-in page. `POST /auth/token {token}` verifies the token through the existing `TokenAuthenticator` and creates the same kind of server-side session. The token itself is never stored in the browser. Every request checks that the token id is still configured, with the same hash fingerprint, so removing or rotating the token in the config ends its sessions at once. The same sign-in audit applies.

Alternatives for tokens:
- (b) keep the token in `sessionStorage` and send it as a `Bearer` header. No session store is needed, but the token can be read by any script on the page.
- (c) no UI in tokens-only mode.

— Owner: (a) session exchange (recommended), (b), or (c)?

**D9. Sessions.** Recommended:
- **Libraries:** `tower-sessions` 0.15 with features `private` and `axum-core`, and `tower-sessions-sqlx-store` 0.16 `PostgresStore` with schema `walle` and table `sessions`.
- **Table:** created by migration `0014_sessions.sql`, with the store's exact shape (`id text primary key, data bytea, expiry_date timestamptz`) plus an index on `expiry_date`. The store's own `migrate()` is never called, so the downgrade guard covers the table.
- **Clean-up:** every API instance runs the store's `continuously_delete_expired` every 10 minutes.
- **Enabling:** sessions exist only when an `api.session` section is present. It is required by `oidc` and by token sign-in.
- **Key:** `api.session.key` is a base64 key of at least 64 bytes, normally `${WALLE_API_SESSION_KEY}`. It encrypts the session cookie (tower-sessions `private`) and the sign-in flow cookie (D10).
  - Every instance behind one URL must share the key.
  - Changing the key signs everyone out. There is no key ring in 8b.
  - `walle session-key` prints a new key, as `walle token create` does.
- **Lifetime:** idle timeout `api.session.idle_timeout` 1 h (`Expiry::OnInactivity`). Absolute lifetime `api.session.max_age` 12 h, checked against the session's stored `issued_at`. No refresh tokens: once a session expires, the user signs in again (one click with an IdP session). **(owner: confirm 1 h and 12 h)**
- **Contents:**
  - `subject`
  - `kind` (`oidc` or `token`)
  - `groups`
  - `issuer` and `sub`
  - the raw ID token, server-side only, used as `id_token_hint` at logout
  - the token fingerprint (for token sessions)
  - `issued_at`
  - `csrf_token`
- **Roles:** the role and permissions are recomputed from `groups` on **every** request with the current config, so a config change applies at once. They are not frozen at sign-in.
- **Session id:** a new session is created at sign-in (never reused), so session fixation is not possible.

Alternatives:
- a hand-written store in `walle-log-sql`: more code, and the owner asked for maintained libraries.
- signed stateless cookies: no server-side revocation, and the ID token is too large for a cookie.

— Cost if wrong: lifetimes are config values.

**D10. Cookies, and what `SameSite=Strict` implies.** Recommended:
- **Session cookie:** `__Host-walle_session`, `HttpOnly`, `Secure`, `SameSite=Strict`, `Path=/`, no `Domain`.
- **`Secure` is automatic:** on, unless the OIDC `redirect_url` (or, for token-only setups, the listener) is plain `http://` on a loopback host. Without `Secure`, the cookie is named `walle_session`, because the `__Host-` prefix requires `Secure`.
- **Why the flow needs a second cookie:** a `Strict` cookie is not sent on the cross-site redirect back from the IdP. The state, nonce, PKCE verifier and `return_to` therefore travel in a separate **flow cookie**:
  - name `__Host-walle_oidc`
  - `SameSite=Lax`, `HttpOnly`
  - `Max-Age` 600 s, removed after the callback
  - encrypted with the session key through the `cookie` crate's private jar
- **Landing after sign-in:** a `Strict` cookie set during that cross-site navigation would also not be sent on a `302` that follows it. So the callback answers `200` with a tiny HTML page whose `<meta http-equiv="refresh">` points at `return_to`. The browser then makes a same-site navigation and sends the cookie on the first try. The page needs no script, so the CSP still holds.
- **`return_to`:** must be a path that starts with `/`, not `//` or `/\`, with no scheme or authority. Anything else becomes `/`.

— Cost if wrong: `Lax` on the session cookie would remove the meta-refresh page. The owner asked for `Strict`, and the CSRF token (D11) is there either way.

**D11. CSRF.** Recommended: three layers.
1. `SameSite=Strict`.
2. The 8a browser guard: unsafe methods need a JSON body type and their own (or an allowed) `Origin`.
3. A synchronizer token: a random 32-byte `csrf_token` per session, returned to the UI by `GET /api/v1/me` in a new `session` object. On unsafe methods with a session principal, the request must send it in `x-walle-csrf`, or it gets `403`. The comparison hashes both values with blake3 and compares the hashes, which is constant time, so no new dependency is needed.

`POST /auth/logout` needs the token too. `POST /auth/token` and the OIDC callback create sessions and do not need it, since there is no session yet. Bearer and proxy requests are unaffected.

— Cost if wrong: small.

## OIDC

**D12. Flow and validation.** Recommended:
- **Library:** `openidconnect` 4.1 with `default-features = false`.
- **HTTP:** a small adapter implements `oauth2::AsyncHttpClient` on walle's reqwest 0.13, as 8a planned (the crate's `reqwest` feature would add reqwest 0.12). The adapter follows no redirects (spec requirement, and SSRF hygiene), times out after 10 s, and uses rustls.
- **Flow:** authorization code with PKCE `S256`, plus `state` and `nonce`.
- **Client:** confidential (`client_secret_basic`) when `client_secret` is set, which is normally `${WALLE_OIDC_CLIENT_SECRET}`. Without a secret it is a public client.
- **ID token checks:** signature, `iss`, `aud`, `azp`, `exp` and `nonce`, through openidconnect, with 60 s of clock skew. Algorithms `RS256` and `ES256` are accepted by default (`id_token_algs`).
- **Scopes:** default `openid profile email`, plus `api.auth.oidc.scopes` (e.g. `groups`).
- **Groups:** read from the claim named by `groups_claim` (default `groups`), which may be an array of strings or a single string. When `userinfo: true`, or the claim is missing from the ID token, the userinfo endpoint is read too.
- **Username:** shown in the UI and used as the audit actor. It comes from `username_claim` (default `email`), falling back to `preferred_username` and then `sub`. The audit params always carry `iss` and `sub`.
- **Role mapping:** groups map to roles through the **existing** `api.auth.group_roles` and `group_permissions`, which the proxy method already uses. One mapping serves both methods.
- **Plain `http://` issuers:** refused unless `allow_http: true` or the host is loopback. Compose's Dex profile sets `allow_http: true`.

— Cost if wrong: small.

**D13. Users whose groups map to no role (owner).** Recommended: sign-in is **refused**. No session is created; the attempt is audited `denied`, and the UI shows "Your account has no role in this walle". The proxy method keeps 8a's behavior (authenticated, then `403` everywhere), because walle cannot refuse a proxy's login.

Alternative: create the session and answer `403` everywhere, which is consistent with the proxy method but leaves sessions for people who cannot use the UI. — Owner: refuse (recommended)?

**D14. Discovery caching, key rotation and IdP outages.** Recommended:
- **Startup:** discovery runs in the background at startup and never blocks it. walle's pipelines do not depend on the IdP.
- **Before the first discovery succeeds:** `/auth/login` answers `503` ("identity provider unavailable"), and discovery retries with backoff from 1 s to 60 s. `/readyz` is not affected.
- **Refresh:** discovery and JWKS are re-fetched every `refresh_interval` (default 1 h). A failed refresh keeps the last good copy and logs a warning.
- **Key rotation:** an ID token signed with an unknown `kid`, or one that fails verification against the cached keys, triggers one immediate JWKS re-fetch (at most one per 60 s), then one retry. So a key rotation at the IdP needs no walle restart.
- **During an IdP outage:** existing sessions keep working, since they need no IdP calls.
- **Metrics:**
  - `walle.api.oidc.discovery{result}`
  - `walle.api.oidc.jwks_refresh{reason,result}`
  - `walle.api.oidc.sign_ins{result}`

— Cost if wrong: small.

**D15. Logout.** Recommended:
- `POST /auth/logout` (CSRF token required) deletes the server-side session, clears the cookie, audits `sign_out`, and answers `{ "redirect": url }`. It is a JSON answer rather than a `302` because a `fetch` cannot follow a cross-origin redirect usefully.
- **With an OIDC provider that has an `end_session_endpoint`** (Dex has one with sessions enabled, Keycloak always), `url` is the RP-initiated logout URL: `id_token_hint`, `client_id`, and `post_logout_redirect_uri` from `post_logout_redirect_url`, default `<redirect_url origin>/signed-out`. Otherwise `url` is `/signed-out`.
- **Token and `none` sessions:** `/signed-out`.
- **Proxy:** the UI links to `api.ui.proxy_logout_url` when it is set.
- **Not in 8b:** back-channel logout.

— Cost if wrong: small.

**D16. Auditing sign-ins.** Recommended: every sign-in attempt that reaches walle with a valid flow is audited in `walle.audit`. The fields:
- `action`: `sign_in` or `sign_out`
- `actor`: the username (D12) or the token id
- `actor_kind`: `oidc` or `token`
- `resource`: `global`
- `params`: `{iss, sub, groups, role}` for OIDC, `{token_id}` for tokens
- `result`:
  - `ok`
  - `denied` (no role, D13)
  - `error`: the code exchange failed, the ID token was invalid, or the IdP returned `error=` with a valid `state`

**Order:** the `started` row is written before the session is created. If that write fails, sign-in answers `503`, so no sign-in goes unaudited (8a's D12 rule).

**Not audited:** callbacks with a missing or invalid flow cookie or a `state` mismatch. Like 8a's authentication failures, they are logged, counted (`walle.api.auth.failures{method="oidc"}`) and limited by the per-peer failure limiter, so nobody can flood the audit table.

**Mutations by session users:** audited as today. `actor_kind` is `oidc` or `token`. `PrincipalKind` gains `oidc`; a token session keeps kind `token`, since it acts as that token's identity.

— Cost if wrong: small.

## UI behavior

**D17. Permissions in the UI.** Recommended: one source of truth, the Rust action table.
- **In the document:** `openapi.rs` adds `x-walle-role` (`viewer`, `operator` or `admin`) and `x-walle-data-read` (bool) to every operation, from `authz::ROUTES` and `authz::required`. The drift test covers them.
- **In the UI:** `ui/scripts/gen-permissions.mjs` turns them into `src/api/permissions.gen.ts`, and `can(me, "POST /api/v1/pipelines/{pipeline}/pause")` reads that table.
- **Hidden or disabled:**
  - Navigation entries a user cannot use are hidden: the tail without `data:read`, audit without admin.
  - Action buttons are rendered disabled, with a tooltip naming the required role, so that viewers can see that the action exists.
- **Row data:** the tail stream is never opened without `data:read`, and DLQ payload panels are not rendered. The DLQ list is still fetched, because the server already redacts `key`, `change` and `last_error` for that principal. The UI shows `error_kind` and `error_status` instead, with a "needs data:read" note.
- **YAML-managed resources:** sources and pipelines show a "managed by YAML" badge, and their configuration is read-only text.

— Cost if wrong: small.

**D18. Audit page (owner).** Recommended: **not in 8b.** The owner's page list does not have one; `GET /api/v1/audit` exists for admins, and sign-ins are queryable there. An admin-only read-only page is about half a task and can come with 8c.

— Owner: add it now?

**D19. Sub-path deployments (owner).** Recommended: **not in 8b.** The UI must be served at the root of a host (`https://walle.example.com/`), not under `https://example.com/walle/`. A sub-path needs a configured base path, injected into `index.html` at serve time, plus router and API base URLs. That is about one task.

— Owner: acceptable for now?

**D20. Data freshness.** Recommended:
- **Polling, no new SSE endpoint for status:** TanStack Query polls status every 5 s (`refetchInterval`), and stops while the tab is hidden.
- **Sparklines:** each one shows the rate history the open page has collected (up to 5 minutes). The server has no rate history, and the plan adds none.
- **Lists:** DLQ and backfill lists poll every 10 s while open.
- **Tail:** keeps the last 500 events in a ring, can be paused (events then buffer up to the ring size), and shows `lagged` and `end` events inline.

— Cost if wrong: intervals.

**D21. Accessibility and narrow screens.** Recommended:
- **Target:** WCAG 2.2 AA.
- **Primitives:** Radix for dialogs, menus, tabs, tooltips and toasts.
- **Interaction:** visible focus rings, full keyboard use, and `prefers-reduced-motion` honored.
- **Contrast:** at least 4.5:1 in both themes.
- **Narrow screens:** the layout works from 360 px wide. Below `md`, the sidebar becomes a top bar with a drawer, and tables become stacked cards.
- **Themes:** follow `prefers-color-scheme`; the user can override with a toggle (system, light or dark), stored in `localStorage`.
- **Checks:** axe runs on every page in both themes in the e2e suite.

— Cost if wrong: small.

## Build, CI and packaging

**D22. bun in the image build.** Recommended:
- **Stage:** a new `ui` stage `FROM ${WOLFI_BASE}`, which reuses the already digest-pinned `wolfi-base`. It runs `apk add --no-cache bun`, `bun install --frozen-lockfile` and `bun run build`.
- **Package:** Wolfi has `bun-1.4.5-r0`, the current bun release, found with `apk search` in the pinned base on 2026-11-29. So the official `oven/bun` image is not needed.
- **Copies:** `build` and `portable` copy `/ui/dist` in and set `WALLE_UI_REQUIRE_DIST=1`.
- **Runtime:** bun stays out of the runtime image, since only the `dist` files are embedded.

— Cost if wrong: one `FROM` line (`oven/bun` pinned by digest).

**D23. CI jobs.** Recommended:
- **Action versions:** `actions/checkout@v7`, matching `deps/actions-bump`. `oven-sh/setup-bun@v2`, the current major (v2.2.0, 2026-03-14), with `bun-version-file: ui/package.json` (its `packageManager` field). Dependabot can track both.
- **`ci.yml` gains a `ui` job** (Ubuntu, bun). It runs, in order:
  1. `bun install --frozen-lockfile`
  2. the `gen:api` drift diff
  3. `bun run lint` (`biome ci`)
  4. `bun run typecheck`
  5. `bun run test`
  6. `bun run build`, then the budget and license scripts
  7. `bun audit --audit-level=high`
  8. `cargo test -p walle-ui` with `WALLE_UI_REQUIRE_DIST=1`, so the real `dist` is embedded and served
- **`ci.yml` gains a `ui-e2e` job, marked heavier** (timeout 30 min). It builds walle with the UI, then starts a PG 17 service and Dex v2.46.1. It runs Playwright under bun in three configurations: `none`, `tokens`, and `oidc` with Dex. It uploads traces on failure.
- **When they run:** both jobs run on pull requests and on `main`.
- **Other jobs:**
  - `docker.yml` changes only because the Dockerfile does.
  - `check`, `msrv` and `integration` stay free of bun, thanks to the placeholder (D3).
  - The `ui-e2e` job also runs the OIDC Docker test.

— Cost if wrong: job tweaks.

**D24. OIDC provider for tests.** Recommended: **Dex v2.46.1** (`ghcr.io/dexidp/dex`, pinned by digest).
- **Users:** static passwords with groups (`alice` is in `walle-operators`, `bob` is in no group).
- **Settings:** `DEX_SESSIONS_ENABLED=true`, which turns on `end_session_endpoint` (RP-initiated logout), and `skipApprovalScreen: true`.
- **Size:** Dex is about 40 MB and starts in under 1 s. Keycloak is about 450 MB and needs 10–20 s of JVM start.

The Rust Docker test (`#[ignore = "needs Docker"]`) drives Dex's login form with reqwest: follow the redirects, post `login` and `password` to the form action, then call the callback. Fast `just ci` unit tests cover discovery refresh and key rotation against a wiremock "IdP", which serves discovery and a JWKS, and signs tokens with a committed test-only RSA key. — Cost if wrong: swap the image.

**D25. The `rsa` advisory (owner).** `openidconnect` 4.1 depends on `rsa` 0.9, which is affected by **RUSTSEC-2023-0071** (the Marvin timing attack on RSA *decryption and signing* with a private key). The fix, `rsa` 0.10, came out on 2026-11-08, but openidconnect has not moved to it yet.

walle uses `rsa` only to **verify** ID-token signatures with the IdP's public keys, which the attack does not affect. Recommended: add a `deny.toml` ignore with that reason, per the 2026-11-28 policy (every ignore has an id and a reason). Revisit when openidconnect releases with `rsa` 0.10.

Alternatives:
- the `openid` crate 0.25: 4.8M downloads, a smaller project, and it also depends on RSA crates.
- hand-written validation on `jsonwebtoken` 12: against the owner's maintained-library rule.

— Owner: accept the ignore?

**D26. Docs and compose.** Recommended:
- **README:**
  - a "Web UI" section: enabling it, the modes, the screenshot gallery, the CSP, root-only serving
  - an "OIDC sign-in" section: configuration, Dex, Keycloak and Entra notes, group mapping, logout, key and lifetimes
  - the known limitations
- **Compose:** the default profile already publishes 8464 on loopback, and now the UI is reachable there with the demo token sign-in. A new `oidc` profile adds Dex and a walle config with `methods: [oidc, tokens]`. `smoke.sh` checks that `/` returns `index.html` with the CSP header, that `/assets/*` is immutable, and, under `oidc`, that `/auth/login` redirects to Dex.
- **HANDOFF:** a "Web UI and OIDC (plan 8b)" section.

— Cost if wrong: docs only.

## bun and lint

**D27. bun everywhere, and what was tested.** Owner direction: bun is the package manager, the script runner and the lockfile (`bun.lock`).

**How tools run:**
- Every tool runs through `bun run <script>` or `bunx --bun <tool>`. The `--bun` flag forces the bun runtime even where a tool's shebang names `node`.
- Package scripts are written as `bun --bun x <tool>`, so they never fall through to an installed Node.

**Checked on 2026-11-29**, with bun 1.3.10 locally and the plan's package versions:

| Tool | Under the bun runtime | Evidence |
|---|---|---|
| Vite 8.4 build | works | `bun --bun run build` built a React entry (219 KB, 68 KB gzip) |
| Vitest 5.1 + Testing Library + **jsdom 31** | **fails** | forks pool: `'addEventListener' called on an object that is not a valid instance of EventTarget` |
| Vitest 5.1 + Testing Library + **happy-dom 21**, forks pool | works | 2 of 2 passed |
| Vitest `threads` pool | fails with either DOM | `this._thread.stdout.pipe` is null, so `pool: "forks"` is set explicitly |
| Playwright 1.65 test runner | works | `bunx --bun playwright test` passed a page test, with `typeof Bun === "object"` in the worker |
| `bunx --bun playwright install chromium` | failed locally | `ERR_TLS_CERT_ALTNAME_INVALID` while downloading from the CDN by IP, in bun 1.3.10's fetch. Task 15 re-checks it with bun 1.4.5 in CI; fallback: `executablePath` to a Chromium from the runner's package manager. |
| Biome 2.6 + Ultracite 8.3 | works | `bunx --bun biome lint` applied the preset (a11y, React, naming rules fired) |
| `bun audit` | works | `--audit-level=high` |

**Nothing needs Node**, so no exception is recorded.

**Compression:** bun has no `Bun.brotli*` function (its built-ins are `gzipSync`, `deflateSync` and `zstd*`). Brotli comes from bun's own native `node:zlib` (`brotliCompressSync`, quality 11), executed by bun. zstd is not used, because not every target browser decodes it.

**Versions:**
- **CI and the image:** bun 1.4.5 (Wolfi `bun-1.4.5-r0`; `setup-bun` reads `packageManager`).
- **Locally:** bun 1.3.10 is installed. It reads the same `bun.lock` format; `bun upgrade` is recommended, but Phase 2 does not change the owner's tooling.

— Cost if wrong: switch the Vitest environment back to jsdom when bun fixes the incompatibility.

**D28. Ultracite or plain Biome.** Recommended: **Ultracite 8.3.1 as a configuration preset only**, on Biome 2.6.9.

**Findings:**
- **Maintenance:** MIT, released 2026-11-19, 1.9M downloads a week, 3.4k stars, 11 open issues, repo pushed 2026-11-26.
- **Rules:**
  - About 350 Biome rules at `error`, across correctness, suspicious code, style, complexity, performance, security and the full **a11y** group (`useAltText`, `useButtonType`, `useKeyWithClickEvents`, `noSvgWithoutTitle` and others).
  - The `react` preset adds the hooks rules (`useExhaustiveDependencies`, `useHookAtTopLevel`).
  - The `vitest` preset covers tests.
  - A `playwright` preset exists for `ui/e2e`.
- **Fit:**
  - It already ignores `*.gen.*`, so the generated client and permission table are not linted.
  - It requires kebab-case file names (`useFilenamingConvention`), so the plan's UI files are kebab-case (`overview-page.tsx`).
- **Extra dependencies:**
  - The package is also a CLI, so `bun add -d ultracite` brings about 19 direct and 76 transitive dev-only packages (`zod`, `execa`, `commander`, `@clack/prompts`, …).
  - None of them ship in the bundle.
  - Its peers (`eslint`, `prettier`, `oxlint`, `stylelint`, `oxfmt`) are all optional and were not installed (checked).
- **Editor and agent config:**
  - `ultracite init` would write editor settings, agent rule files and hooks. **It is never run.**
  - The package's bundled agent skill stays inside `node_modules`.
  - `ui/biome.json` is written by hand:

    ```json
    { "extends": ["ultracite/biome/core", "ultracite/biome/react", "ultracite/biome/vitest"],
      "overrides": [{ "includes": ["e2e/**"], "extends": ["ultracite/biome/playwright"] }] }
    ```

Alternative: plain Biome `recommended`, plus a hand-kept list of a11y and React rules. It avoids the dev packages, but the rule list becomes ours to maintain. The owner leans towards Ultracite, and it fits cleanly. — Cost if wrong: replace `extends` with a rule list.

## Library record

Checked 2026-11-29. Every Rust license is on the `deny.toml` / `about.toml` allow-list, so no change is needed there. JS licenses follow D5.

| Package | Version | License | Last release | Popularity | Advisories | Use |
|---|---|---|---|---|---|---|
| openidconnect | 4.1.0 | MIT | 2026-10-31 | 19.0M dl | via `rsa` 0.9 (D25) | OIDC code + PKCE, discovery, ID token |
| oauth2 (transitive) | 5.0.0 | MIT OR Apache-2.0 | 2025-01-21 | 68.5M dl | none | `AsyncHttpClient` trait for the reqwest adapter |
| tower-sessions | 0.15.0 | MIT | 2026-02-01 | 5.1M dl | none | sessions (`private`, `axum-core`) |
| tower-sessions-sqlx-store | 0.16.0 | MIT | 2026-11-11 | 1.1M dl | none | Postgres store, sqlx ^0.9 |
| cookie (transitive, pinned ≥ 0.18.3) | 0.18.3 | MIT OR Apache-2.0 | 2026-11-23 | 300M dl | fixed RUSTSEC-2026-0594 | private cookies |
| time (transitive, via tower-sessions) | 0.3.55 | MIT OR Apache-2.0 | 2026-08-01 | 1.1B dl | none | already in the lockfile |
| rust-embed | 8.14.0 | MIT | 2026-11-11 | 72.6M dl | none | embedding `ui/dist` |
| mime_guess | 2.0.5 | MIT | 2024-06-29 | 368M dl | none | content types (rust-embed `mime-guess`) |
| react, react-dom | 19.3.1 | MIT | 2026-10-14 | — | none | UI |
| vite | 8.4.0 | MIT | 2026-11-26 | — | none | build |
| typescript | 5.9.3 | Apache-2.0 | 2025-09-30 | — | none | typecheck (D5) |
| @tanstack/react-query | 5.108.4 | MIT | 2026-11-23 | — | none | data |
| @tanstack/react-router | 1.170.46 | MIT | 2026-10-22 | 27.7M/wk | none | routing |
| tailwindcss, @tailwindcss/vite | 4.3.5 | MIT | 2026-11-06 | — | none | styles |
| radix-ui | 1.8.1 | MIT | 2026-10-12 | 26.2M/wk | none | primitives |
| openapi-typescript | 7.13.0 | MIT | 2026-02-11 | 17.4M/wk | none | client types (repo active 2026-09) |
| openapi-fetch | 0.17.0 | MIT | 2026-02-11 | 16.8M/wk | none | client runtime |
| eventsource-parser | 4.1.3 | MIT | 2026-10-25 | 117M/wk | none | SSE parsing |
| lucide-react | 1.84.0 | ISC | 2026-11-29 | 131M/wk | none | icons |
| clsx / tailwind-merge | 2.1.1 / 3.7.1 | MIT | 2024-04 / 2026-11 | — | none | classes |
| @biomejs/biome (dev) | 2.6.9 | MIT OR Apache-2.0 | 2026-11-24 | 27.5M/wk | none | lint and format |
| ultracite (dev) | 8.3.1 | MIT | 2026-11-19 | 1.9M/wk; repo active 2026-11-26 | none | Biome preset (D28) |
| bun (tool) | 1.4.5 | MIT | 2026-11-19 | — | none | package manager, script runner, test and build runtime (D27) |
| vitest (dev) | 5.1.2 | MIT | 2026-11-25 | — | none | unit tests |
| @testing-library/* (dev) | react 16.3.3, user-event 14.6.13, jest-dom 8.0.0 | MIT | 2026-08 to 11 | — | none | component tests |
| happy-dom (dev) | 21.0.4 | MIT | 2026-10-20 | 35.5M/wk | none | test DOM (jsdom fails under bun, D27) |
| @playwright/test (dev) | 1.65.1 | Apache-2.0 | 2026-11-13 | — | none | e2e |
| @axe-core/playwright (dev) | 4.14.1 | MPL-2.0 | 2026-11-24 | — | none | accessibility checks |
| Dex (test image) | v2.46.1 | Apache-2.0 | 2026-10-21 | — | — | OIDC provider in tests and compose |

Considered and not used:
- `memory-serve`: low adoption (D3).
- `axum-embed`: stale (D3).
- `axum-login`: redundant (8a D11).
- `axum-oidc`: pre-release only.
- `openid`, or `jsonwebtoken` by hand: D25.
- `axum-extra` cookies: `cookie` is already there through tower-sessions.
- ESLint, typescript-eslint and Prettier: replaced by Biome (D5).
- TypeScript 7: D5.
- `@tanstack/router-plugin`: D5.
- MSW, vitest-axe (last release 2022), jsdom (fails under the bun runtime, D27), pnpm and Node (owner: bun only).
- `class-variance-authority`, `size-limit`, chart libraries, `@microsoft/fetch-event-source` (last release 2021), and web fonts from a CDN.

Every task that adds a crate runs `just deny`. Every task that adds a JS package runs `bun run licenses:check` and `bun audit --audit-level=high`.
