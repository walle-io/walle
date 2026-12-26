---
title: Web UI
description: The embedded web console, how users sign in, sessions and cookies, and builds without it.
sidebar:
  order: 3
---

The web UI is a single-page app, embedded in the `walle` binary and served by the same listener as the
[management API](/walle/operations/api-and-tokens/) (default `127.0.0.1:8464`). It shows what the API shows and does
what the API does, with the same roles: the overview of pipelines and sources with their rates,
a pipeline page (status, pause and resume, the dead-letter queue, the live tail), backfills,
replays and schema history. Sources and pipelines are read-only ("managed by YAML"); there is no config
editing and no audit page yet. It adds no state of its own beyond sessions.

## Screenshots

|                   | Light                                                                            | Dark                                                                           |
| ----------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| Overview          | ![Overview, light](../../../assets/screenshots/overview-light.png)               | ![Overview, dark](../../../assets/screenshots/overview-dark.png)               |
| Pipeline          | ![Pipeline, light](../../../assets/screenshots/pipeline-light.png)               | ![Pipeline, dark](../../../assets/screenshots/pipeline-dark.png)               |
| Dead-letter queue | ![DLQ, light](../../../assets/screenshots/dlq-light.png)                         | ![DLQ, dark](../../../assets/screenshots/dlq-dark.png)                         |
| Backfills         | ![Backfills, light](../../../assets/screenshots/backfills-light.png)             | ![Backfills, dark](../../../assets/screenshots/backfills-dark.png)             |
| Replays           | ![Replays, light](../../../assets/screenshots/replays-light.png)                 | ![Replays, dark](../../../assets/screenshots/replays-dark.png)                 |
| A replay          | ![A replay, light](../../../assets/screenshots/replay-light.png)                 | ![A replay, dark](../../../assets/screenshots/replay-dark.png)                 |
| Schemas           | ![Schemas, light](../../../assets/screenshots/schemas-light.png)                 | ![Schemas, dark](../../../assets/screenshots/schemas-dark.png)                 |
| Live tail         | ![Tail, light](../../../assets/screenshots/tail-light.png)                       | ![Tail, dark](../../../assets/screenshots/tail-dark.png)                       |
| Sign-in           | ![Sign-in, light](../../../assets/screenshots/sign-in-light.png)                 | ![Sign-in, dark](../../../assets/screenshots/sign-in-dark.png)                 |
| Signed out        | ![Signed out, light](../../../assets/screenshots/signed-out-light.png)           | ![Signed out, dark](../../../assets/screenshots/signed-out-dark.png)           |
| Paused backlog    | ![Paused backlog, light](../../../assets/screenshots/overview-backlog-light.png) | ![Paused backlog, dark](../../../assets/screenshots/overview-backlog-dark.png) |
| Discards          | ![Discards, light](../../../assets/screenshots/pipeline-discards-light.png)      | ![Discards, dark](../../../assets/screenshots/pipeline-discards-dark.png)      |

The backfills page starts a backfill (with an optional number of parallel key ranges), expands a
backfill of several ranges to a table of their progress, and shows each source's backfill throttle
(Running, Throttled or Paused, with the signals behind it); the source's card on the overview shows
the same badge. See [Backfills](/walle/operations/backfills/).

The replays page lists every pipeline's [replays](/walle/operations/replay/), newest first, with their
progress and, for one that does not move, what it waits for; a replay's own page adds its ranges and
cursors, what it holds in the log, any undelivered changes, why it waits or failed, and what to do to
have the rest sent. A pipeline's page shows its open replays and the last three that ended, each with
its warning, such as changes that may not have arrived. **Start replay** opens a dialog that previews
first: nothing is created until you press **Start replay** there, and any change to the form takes the
preview away. The dialog, the list and a replay's page say when the pipeline's `route` decides where the
changes go instead of the target. In the question before a cancel, **Keep running** changes nothing.
Viewers do not see the start and cancel buttons.

A pipeline over a `discard: block` backlog limit shows it in its backlog panel (see
[Retention and backlog limits](/walle/concepts/retention/#what-block-stops)):

![A paused pipeline whose backlog blocks its source](../../../assets/screenshots/pipeline-blocked-light.png)

`just screenshots` regenerates every image on this page from the end-to-end stack.

On a phone (375 px) the sidebar becomes a top bar with a drawer and tables become stacked cards:

| Overview                                                                     | Pipeline                                                                     |
| ---------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| ![Overview at 375 px](../../../assets/screenshots/overview-mobile-light.png) | ![Pipeline at 375 px](../../../assets/screenshots/pipeline-mobile-light.png) |

## Enabling and modes

The UI is on whenever the API is: `api.ui.enabled` defaults to `true`. With `enabled: false`, or in
a binary built without the UI (below), every path outside `/api/v1` and `/auth` answers a plain
`404`. How a user signs in depends on `api.auth.methods`:

| Method   | What the UI does                                                                                                                                                                                    |
| -------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `none`   | No sign-in. The user is shown as "local access (no auth)": an admin with `data:read`. The loopback `Host` guard still applies.                                                                      |
| `tokens` | "Sign in with a token" (below), when `api.ui.token_sign_in` is on (default) and `api.session` exists. Without `api.session` the sign-in page says so and walle warns at start.                      |
| `proxy`  | The proxy authenticates every request, static files included; the UI just calls `/api/v1/me`. `api.ui.proxy_logout_url` (for example an oauth2-proxy `/oauth2/sign_out`) becomes the sign-out link. |
| `oidc`   | "Single sign-on" against the identity provider, see [OIDC sign-in](/walle/operations/oidc/).                                                                                                        |

Methods combine (`[oidc, tokens]` shows both on the sign-in page). What a user can do is the
[role](/walle/operations/api-and-tokens/#roles-and-dataread) its groups or token grant: buttons the user cannot use are shown
disabled with a tooltip naming the role, navigation the user cannot use is hidden, and the live
tail is never opened without `data:read`. The UI reads the required role of every operation from
`openapi.json`, so it follows the server's own table.

**Token sign-in.** `POST /auth/token {"token": "walle.<id>.<secret>"}` verifies the token like a
bearer token and starts a server-side session; the token itself is never stored in the browser.
Every request re-checks that the token id is still configured with the same hash, so removing or
rotating the token ends its sessions at once. Sign-ins and sign-outs are audited like mutations,
and failures count against the per-peer authentication-failure limit.

**Served at the root only.** The UI must live at the root of a host (`https://walle.example/`),
not under a sub-path. Assets under `/assets/` are content-hashed and cached for a year
(`immutable`); everything else, `index.html` included, is `no-cache` with an `ETag`, and a `.br`
copy is served when the browser accepts Brotli. A deep link such as `/pipelines/orders` returns
`index.html` for a browser (`Accept: text/html`); a missing `/assets/x.js` is a real `404`, never
HTML. The UI needs no authentication to be fetched (it holds no data); the data comes from the
API.

**Content Security Policy.** Every UI response carries:

```
Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:;
  font-src 'self'; connect-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'self';
  frame-ancestors 'none'
```

(one line), plus `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`,
`Cross-Origin-Opener-Policy: same-origin` and a `Permissions-Policy` that denies camera,
microphone and geolocation. There are no inline scripts or `<style>` elements and no request to
another origin, so a reverse proxy must not add one of its own CSPs that conflicts. Every
end-to-end test fails on a `securitypolicyviolation` event.

## Sessions, cookies and CSRF

Sessions exist only when the config has `api.session`; they are required by the `oidc` method and
by the UI's token sign-in. They live in the system DB (`walle.sessions`, migration `0014`) and every
API instance deletes expired rows every 10 minutes.

```yaml
api:
  session:
    key: "${WALLE_API_SESSION_KEY}" # at least 64 bytes, base64; `walle session-key` prints one
    idle_timeout: 1h # default 1h; must be above zero and not exceed max_age
    max_age: 12h # default 12h
    cookie_secure: null # default: automatic (below)
```

- **The session key.** Make one with `walle session-key` (it prints the bare key, base64 of 64
  random bytes, on stdout and a hint on stderr) and give it to walle through the environment:
  `export WALLE_API_SESSION_KEY=$(walle session-key)` with `key: "${WALLE_API_SESSION_KEY}"`. Prefer that to a literal key in the file: when a key is
  written literally, walle turns off the YAML error snippets, so that no config error can quote it.
  The key encrypts the session cookie and the sign-in flow cookie and is never logged or returned.
  **Every instance behind one URL needs the same key** (a session made by one instance is read by
  the others through the shared system DB), and **changing the key signs everyone out**. There is
  no key ring.
- **Lifetimes.** A session ends after `idle_timeout` (1 h) without a request, and `max_age` (12 h)
  after sign-in however active the user is. There are no refresh tokens: when a session ends the
  user signs in again (one click while the identity provider's own session lasts). The role and
  permissions are recomputed from the groups on every request with the current config, so a config
  change applies at once and a role is never frozen at sign-in. Each sign-in makes a new session
  id, so a session cannot be fixed.
- **Cookies.** The session cookie is `HttpOnly`, `SameSite=Strict`, `Path=/`, with no `Domain`,
  and its value is encrypted. Its name is `__Host-walle_session` when `Secure`, and
  `walle_session` when not (the `__Host-` prefix requires `Secure`). `Secure` is automatic:
  - with OIDC on, it is on unless `redirect_url` is plain `http://` on a loopback host;
  - without OIDC, it is on when `api.tls` is set or the listener is not a loopback address, and
    off for plain HTTP on loopback.

  `api.session.cookie_secure: true` or `false` overrides the rule. **The trap:** plain HTTP on a
  non-loopback address gets a `Secure` cookie that the browser then refuses to keep, so sign-in
  appears to do nothing. That setup only works behind a proxy that terminates TLS (the browser
  talks HTTPS to the proxy, so the cookie is stored); `cookie_secure: false` is for demos such as
  the compose files and nothing else. At start walle logs the cookie's name and `Secure`, and warns
  when the automatic rule gives `Secure` on a plain-HTTP, non-loopback listener, or when
  `cookie_secure: false` is set on a non-loopback listener. An OIDC `redirect_url` that is plain
  `http://` on a non-loopback host (`allow_http: true`) is refused unless `cookie_secure: false`
  is set. When a token sign-in succeeds but the browser drops the cookie, the sign-in page says
  so.

- **CSRF.** Three layers: `SameSite=Strict`, the [browser checks](/walle/operations/api-and-tokens/#browsers-cors-and-tls) (JSON
  content type and own `Origin` on every unsafe method), and a per-session token. `GET
/api/v1/me` returns `session.csrf_token`, which the UI sends as `x-walle-csrf` on every unsafe
  request; a request authenticated by a session cookie without it, or with another value, gets
  `403`. `POST /auth/logout` needs it too. Bearer tokens and proxy headers are unaffected. The
  header's value is never logged.
- **Behind a proxy**, keep the browser's `Host` (the own-origin check is a literal match, see
  [Browsers, CORS and TLS](/walle/operations/api-and-tokens/#browsers-cors-and-tls)), terminate TLS there, and forward `/`,
  `/api/` and `/auth/` to walle.

## Building and running without the UI

This matters only when you build walle from source. The `ui` cargo feature of `walle` is on by
default and embeds `ui/dist`. Contributor tooling for the UI is described in
[`CONTRIBUTING.md`](https://github.com/walle-io/walle/blob/main/CONTRIBUTING.md).

- `cargo build` works without bun: when `ui/dist` does not exist, a placeholder page ("this walle
  was built without the web UI; run `just ui`") is embedded and cargo prints a warning.
- `just ui` builds the real `ui/dist` with bun. In a debug build the files are read from disk at
  run time, so rebuilding `dist` is enough to see a change without recompiling walle.
- `WALLE_UI_REQUIRE_DIST=1` makes the build fail instead of embedding the placeholder. The
  Dockerfile and the release builds set it, so a release cannot ship the placeholder.
- `cargo build -p walle --no-default-features --features kafka` leaves out all UI code: the
  binary then answers every path outside `/api/v1` and `/auth` with a plain `404`.
- The image builds the UI in its own stage with bun (Wolfi's `bun` package, pinned to the exact
  revision, the same version as `ui/package.json`'s `packageManager`), embeds only the
  `dist` files, and contains no bun. It ships the UI's third-party licenses at
  `/usr/share/doc/walle/THIRD-PARTY-LICENSES-UI.txt`.
