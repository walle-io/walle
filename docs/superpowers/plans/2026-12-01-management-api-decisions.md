# Plan 8a decisions: open questions and recommended answers

For [plan 8a](2026-12-01-management-api.md). Each entry gives the question, the recommendation the plan implements, the alternatives, and the cost if the recommendation is wrong. Entries marked **(owner)** need an explicit answer. For the rest, "as recommended" is enough. The plan is adjusted before Phase 2 starts.

**Revision 2 (owner answers, 2026-11-29).** Approved: D9, D13 with the 2 % gate in Task 6, D16, D19 and D25.
- **D9 changed:** viewers see only an error kind and status code. The full `last_error` text needs `data:read`, since messages often hold row values.
- **D19 extended:** the cost of a long pause is surfaced in the pause response, the status and the docs. The owner expected `discard: block` to stall the reader and `old` to purge. Ruling after checking the code: the log itself has no size limit or retention, and `on_failure.limits` bounds parked entries only, which a paused worker never creates. So a pause neither stalls the reader nor grows the WAL. What a long pause really costs is unbounded log growth in the system DB, and that is what gets surfaced (plan Task 10).

## Scope

**D1. What Phase 2 covers.** Recommended: the owner-approved design as 13 tasks:
1. crate, listener and OpenAPI
2. authentication core, `none` and authorization
3. static tokens
4. trusted proxy
5. audit and rate limits
6. instance heartbeats and counters
7. status endpoints
8. DLQ
9. backfills and schemas
10. pause and resume
11. live tail
12. CORS and TLS
13. docs and final verification

Not in scope: config CRUD, plan/apply, OIDC, the UI, a remote CLI (D25), per-pipeline scoping and a policy engine. Routes and the `Authorizer` signature leave room for each of them. — Cost if wrong: one more task.

**D2. Where the code lives.** Recommended: a new crate `crates/api` (`walle-api`). It holds the HTTP layer, authentication, authorization, audit, the API's own DTOs, the OpenAPI document, and an `ops` module. The `ops` module takes the DLQ and backfill operation logic out of the binary's `dlq.rs` and `backfill.rs`: reason strings, the `exhausted: skip` warning, and backfill request validation. `walle dlq` / `walle backfill` and the API then share one implementation. The binary depends on `walle-api`, never the other way round. The API gets a redacted `Catalog` of sources and pipelines built from `describe`, plus store trait objects. The DTOs are separate from `walle-core` types, so the public contract (and the clients generated from it) does not change when an internal struct changes. `walle-core` gets no `utoipa` dependency. New store traits (`AuditStore`, `InstanceRegistry`, `ControlStore`) follow the existing pattern:
- the trait in `walle-core`
- the Postgres implementation in `walle-log-sql`
- an in-memory version and a conformance suite in `walle-testkit`

Alternative: a module inside the binary (fewer crates, but untestable without the whole binary and a larger compile unit). — Cost if wrong: a crate merge.

## Listener

**D3. Enablement and defaults.** Recommended:
- The listener is opt-in: it starts only when the config has an `api` section and the process runs the `api` role (`--roles=api`, or `all`, the default).
- `api.listen` defaults to `127.0.0.1:8464`. That is loopback, so `auth: none` works locally with no other settings. In a container you set `0.0.0.0:8464` and must configure auth.
- `api.auth.methods` defaults to `[none]`. The env var `WALLE_API_AUTH` (comma-separated, non-empty) overrides it.
- `--roles=api` alone runs only the API. It still runs the system-DB migration gate (`auto|verify`) and the instance heartbeat.
- The API's system-DB pool is its own: `system_db_pool.api`, default 4.
- `walle check` validates the `api` section, including the loopback rule.

— Cost if wrong: a default to flip.

**D4. `none` mode on loopback, and browser attacks.** Recommended:
- `none` is accepted only when `api.listen` is a loopback IP (`127.0.0.0/8`, `::1`). `0.0.0.0` and `::` are refused at config validation, so `walle check` reports it too.
- Loopback alone does not stop a web page in the operator's browser from reaching the API (CSRF to localhost, DNS rebinding). Two guards therefore apply:
  - In `none` mode, the `Host` header must be `localhost`, `127.0.0.1` or `[::1]`, with any port. This blocks DNS rebinding.
  - In every mode, unsafe methods must send `Content-Type: application/json` (this forces a CORS preflight, and CORS is off). If an `Origin` header is present, it must equal the request's own origin or an allowed CORS origin.
- The second guard also protects `proxy` mode behind a cookie-based auth proxy, and later OIDC sessions.

— Cost if wrong: a client that POSTs without a JSON content type gets `415`.

## OpenAPI

**D5. Generator, document location, drift check.** Recommended:
- **Generator:** `utoipa` 6.0.0 with `utoipa-axum` 0.3.0. Its `OpenApiRouter` + `routes!` registers each handler and its path doc together, so a route cannot exist without a doc.
  - utoipa: 68.7M downloads, 6.0.0 released 2026-09-22, repo active 2026-11-25, no RustSec advisories, MIT OR Apache-2.0, MSRV 1.88.
  - Rejected: `aide` 0.15.1 (4.3M downloads, last release 2026-04).
- **Format:** OpenAPI 3.1. Errors use RFC 9457 `application/problem+json` (`type`, `title`, `status`, `detail`, `request_id`).
- **Location:** the document is committed at the repo root as `openapi.json` and served at `GET /api/v1/openapi.json`.
- **Drift check:** the unit test `openapi_json_is_current` compares the generated JSON byte for byte, so `just ci` and CI catch drift. `WALLE_BLESS_OPENAPI=1 cargo test -p walle-api openapi` rewrites the file, and `just openapi` wraps that command.
- **No bundled Swagger UI:** `utoipa-swagger-ui` downloads the Swagger assets from the network at build time, which hurts offline and Docker builds and the supply chain. The UI in 8b can render the document.

— Cost if wrong: a viewer added later.

## Authentication

**D6. Methods and their order.** Recommended:
- `api.auth.methods` is a list, so methods can be combined, e.g. `[tokens, proxy]`. `none` must be alone.
- Each method is an `Authenticator` returning `Authenticated(Principal)`, `NotPresent` or `Rejected(reason)`, tried in list order:
  - the first `Authenticated` wins
  - any `Rejected` gives `401` (no fall-through, so a bad token is never silently retried as another identity)
  - all `NotPresent` gives `401` with `WWW-Authenticate: Bearer`
- OIDC in 8b is one more `Authenticator` (a session cookie). The chain, the principal and the authorizer stay as they are.

— Cost if wrong: small.

**D7. Static tokens: format and hashing.** Recommended:
- **Format:** `walle.<id>.<secret>`. `<id>` matches `[a-z0-9][a-z0-9-]{0,62}`. `<secret>` is 32 bytes from the OS RNG, base64url without padding. The id prefix lets walle verify against one hash instead of all of them, and lets secret scanners recognize leaked tokens.
- **Config:** each token entry is `{ id, hash, role, permissions }`. `hash` is an Argon2id PHC string, normally `${WALLE_API_TOKEN_<ID>}` through the existing env interpolation, so the config file holds no hash at all.
- **Hashing:** the `argon2` crate's defaults (m = 19 MiB, t = 2, p = 1, the OWASP baseline).
  - argon2 0.6.0: RustCrypto, released 2026-08-27, 83M downloads, no advisories.
  - Verification runs on `spawn_blocking`.
  - Verified tokens are cached for 5 minutes, at most 1,024 entries, keyed by a blake3 hash of the token (blake3 is already a dependency), so steady traffic pays the Argon2 cost once.
  - An unknown id still runs one dummy verification, so timing does not show which ids exist.
- **Command:** `walle token create --id <id>` prints the token once and its hash line.
- Alternative: since the secrets are 256-bit random, a fast keyed hash would be as safe and simpler. Argon2 was chosen because the brief asks for salted hashes from a maintained crate, and the cache removes the cost.

— Cost if wrong: swap the hash function, keeping the token format.

**D8. Trusted proxy.** Recommended:
- Identity comes from headers (`user_header`, default `x-forwarded-user`; `groups_header`, default `x-forwarded-groups`, split on `groups_separator`, default `,`).
- The headers are used only when the direct TCP peer (`ConnectInfo`, never `X-Forwarded-For`) is inside `trusted_cidrs`, parsed with `ipnet` 2.12.2 (783M downloads, released 2026-09-06). IPv4-mapped IPv6 peers (`::ffff:10.1.2.3`) are normalized before the check.
- A request from an untrusted peer that carries the user header is rejected with `401` and a warning, not ignored. This shows a misrouted deployment and stops a forged header from riding along with a valid token.
- A user whose groups map to no role is authenticated but gets `403` on every route.

— Cost if wrong: a rejected request where an ignored one was expected.

**D9. Roles and the data permission (owner).** Recommended:
- **Roles:** `viewer` < `operator` < `admin` (see the plan's action table).
- **`data:read`:** never implied by any role, admin included. It is granted explicitly per token (`permissions: [data:read]`) or per group (`group_permissions`). The reason is least privilege for row data: an admin automation token has no need to stream payloads. `none` mode grants admin and `data:read`.
- **What counts as data:** DLQ `change` payloads, group keys (keys come from primary keys, which can be emails), and the live tail.
- **`last_error` (owner):** the recommendation is to show it to viewers, because it is needed to triage and sinks seldom echo payloads. If sinks do echo row data, it moves behind `data:read` too.

— Owner: confirm `data:read` is not implied by `admin`, and where `last_error` belongs.

**D10. Authorization in one place.** Recommended:
- `trait Authorizer { fn authorize(&self, principal: &Principal, action: Action, resource: &Resource) -> Result<(), Denied>; }`. `Resource` is `Global`, `Source(id)`, `Pipeline(id)` or `Backfill(id)`. The default implementation is `RoleAuthorizer`.
- Every handler calls it once, through `ApiContext::authorize`. Per-pipeline scoping or a policy engine later is a new `Authorizer` with no handler changes.
- Coverage test: `every_route_has_an_action` walks the generated OpenAPI document and fails when a path and method has no entry in the action table. A new route without an authorization decision then cannot merge.

— Cost if wrong: small.

**D11. Crates for OIDC in 8b (chosen now, added then).** Recommended:
- **`openidconnect` 4.1.0:** released 2026-10-31, 18.9M downloads, MIT, no advisories; it implements authorization code + PKCE, discovery and ID-token validation. Its `oauth2` 5 dependency targets `reqwest` 0.12, and walle uses 0.13, so 8b writes a small async HTTP-client adapter on walle's reqwest instead of enabling the `reqwest` feature, which would add a second reqwest.
- **`tower-sessions` 0.15.0 with `tower-sessions-sqlx-store` 0.16.0:** sessions stored in the system DB; the store uses sqlx 0.9 like walle. The store's table is created by a walle migration, not by its own `migrate()`, so the downgrade guard covers it. Session cookies carry only an opaque id: `HttpOnly`, `Secure`, `SameSite=Lax`.
- **`cookie` 0.18.3 or later:** RUSTSEC-2026-0594 (private-cookie nonce reuse after `fork`, published 2026-11-23) is fixed there.
- **Not `axum-login`** (0.19.0, active): its `AuthnBackend` covers password and OAuth login flows that walle's authenticator chain already models. Adding it would mean two abstractions for one job.
- **CSRF for cookie sessions:** the D4 origin and content-type guard, plus a per-session token header in 8b.

— Cost if wrong: re-check at 8b (maintenance can change in a month).

## Audit

**D12. Audit semantics.** Recommended:
- **Two phases:** a row is inserted with `result = 'started'` before the mutation, then updated to `ok`, `error` or `denied`. If the insert fails, the mutation is refused with `503`, so no mutation is ever unaudited. A crash between the two phases leaves `started`, which is visible as unknown.
- **Denied** mutations (`403`) are audited too. Authentication failures are not: an attacker could flood the table. They are logged, counted (`walle.api.auth.failures`) and rate-limited (D21).
- **Columns:** `params` holds the request parameters with payloads removed (ids, flags, the backfill filter text).
- **Retention:** `api.audit.retention`, default 90 days. Every API instance prunes hourly (an idempotent `DELETE`).
- **Reading:** `GET /api/v1/audit` is admin-only.
- **Logs and OTEL:** each event is also a `tracing` event on target `walle::audit` (to logs, and to OTEL as a span event of the request span) and a counter `walle.api.audit{action,result}`.

— Cost if wrong: a stricter or looser rule in one function.

## Status

**D13. Instance heartbeats (new table).** Recommended: `walle.instances`, one row per running process (`id` = uuid v7 made at start).
- **Contents:** hostname, version, roles, `started_at`, `last_seen`, the readiness report, the config digest (blake3 of the redacted `describe` JSON), counter totals (D14), slot stats from its readers (D15), and the pause state each of its workers observes (D19).
- **Timing:** written every 5 s. A row is stale after 30 s, deleted on a clean stop, and deleted by any instance after 1 h stale.
- **Why:** readiness is per process, so without this table no instance can report another's readiness, and "every instance can serve the API" would only hold for local state. It also shows config drift between instances, which `GET /api/v1/instances` reports.

— Cost if wrong: one table and one task. Without it, status is per instance only.

**D14. Throughput from walle's own counters.** Recommended:
- **Source of the numbers:** `Telemetry` always builds an SDK meter provider with an internal cumulative `ManualReader`, even with no `telemetry` section (today that case is a no-op meter). `Telemetry::totals()` collects:
  - `walle.source.changes`
  - `walle.log.append.changes`
  - `walle.deliveries`
  - `walle.filtered`
  - `walle.parked`
- **Rates:** totals go into the heartbeat. The API computes per-second rates over the last 60 s from successive heartbeats, taking differences per instance (a restart is a new instance id, so counter resets need no handling) and summing them. These are the same counters Prometheus would show, so the two never disagree.
- **Cost:** with telemetry off, the hot path now aggregates into the SDK instead of a no-op meter. Task 6 measures it with `bench` and falls back if the overhead is over 2 % of throughput.
- **Fallback:** atomic totals updated next to each counter call (more call sites to change).

— Cost if wrong: the fallback.

**Measurements of the 2 % gate.** Command: `walle-bench --rows 1000000 --writers 8 --batch 1000 --partitions 16 --repeat 3`, comparing rows/s delivered. All rounds ran on the same Apple M2 Pro machine with Docker Desktop.

- **First run (Task 6, 2026-11-28).** Not on a quiet machine: the 1-minute load was 5–20. Medians over 9 runs each: 81,450 rows/s before, 92,996 after, and "after" was at least as fast as "before" in each of 3 pairs. This shows no measurable overhead; it is not evidence of a speedup.
- **Re-run (owner request, 2026-11-29): not on a quiet machine either.** The 1-minute load stayed between 7.7 and 21.8 the whole time, above the ~6 that `bench/README.md` advises. The load came from other applications and containers on the host, which were left running. The run compared base 085d382 (before Task 6) with ac3b60d, in two alternating pairs:
  - pair 1: 79,200 vs 74,368 (−6.1 %)
  - pair 2: 76,058 vs 76,851 (+1.0 %)
  - pooled medians over 6 runs each: 77,629 vs 75,610 (−2.6 %)
  - spread within each side: about ±15 % (61,297–84,386 base, 63,525–87,822 head)
- **Verdict: inconclusive.** At this noise level the gate cannot be resolved either way. The pooled difference is slightly over 2 % but well inside the spread, and the pairs disagree in sign. A confirming run needs a quiet machine (load under 6) or a dedicated CI runner. If that run shows a drop of more than 2 %, switch to the fallback above.
- **Re-run (plan 10, Task 12, 2026-11-30): inconclusive, load too high again.** The first load check (3.2) was under 6, but my own release builds pushed it to 28–32. After a short wait it fell to 4.3 and the run started, so the 5-minute quiet window the brief required was not met, but other host work brought it back up: the 1-minute load was 4.3–5.3 in only 3 of 18 runs (all base, pair 1) and 7.1–13.9 in the other 15. Other Docker containers of unrelated projects were left running. The run compared base 085d382 with 66fea36 (plan 10 head, `--retention off`, since the base has no retention), in three alternating pairs, rows/s delivered:
  - pair 1: 90,670 vs 90,602 (−0.1 %), load 4.3–5.3 base, 7.1–9.2 head
  - pair 2: 95,708 vs 89,669 (−6.3 %), load 11.6–12.6 base, 11.0–12.9 head
  - pair 3: 100,637 vs 105,083 (+4.4 %), load 11.2–13.9 base, 10.9–12.3 head
  - pooled medians over 9 runs each: 97,878 vs 90,602 (−7.4 %)
  - spread within each side: 76,157–108,711 rows/s base and 82,242–113,645 head (about ±15 %); the pairs disagree in sign
- **Verdict: inconclusive; fallback not applied.** The fallback needs every run under load 6, and 15 of 18 were above it. The pooled drop is over 2 %, but it is inside the spread, and the head also carries plan 10's other changes, so it cannot be attributed to the telemetry meter. The gate is still open: it needs a quiet machine or a dedicated CI runner. If that run shows a drop of more than 2 %, switch to the fallback above.

**D15. Lag.** Recommended:
- **Log lag** per pipeline is the sum over partitions of `end − committed`, read from the system DB in one query on request, cached for 2 s.
- **Slot lag** (WAL behind the source) is reported by the reader in its heartbeat. It is sampled by the reader whether or not telemetry is configured, through the existing read-only `slot_stats`. The API never connects to a source: an API-only instance may have no route to sources, and it keeps the source untouched.

— Cost if wrong: slot lag missing while no reader runs, which is correct anyway.

**D16. Sinks (owner).** Recommended: sinks have no id of their own in the YAML (one sink per pipeline), so a sink is a nested `sink { kind, delivery, status }` object of each pipeline, with no `/sinks` collection. Its secrets are never returned: the `describe` redaction gives kind and delivery only. A collection can come with config CRUD if sinks become shareable resources. — Owner: confirm no `/sinks` collection.

## Operations

**D17. DLQ endpoints.** Recommended: these mirror `walle dlq`.
- **Reading:** list (filter by status and partition, `limit` default 50 and max 1,000, cursor `after` = last id), get one, and tombstones.
- **Changing:** retry (`ids` or `all_dead`), skip (`ids`), discard (`ids`, `all_dead`, or `all` with `"confirm": true`).
- **Store changes:** `ParkingStore` gains `get(pipeline, id)`, and `ParkedFilter` gains `after: Option<ParkedId>`, with conformance tests.
- **Responses:** retry on a pipeline with `exhausted: skip` returns the CLI's out-of-order warning in `warnings`.

— Cost if wrong: small.

**D18. Backfills and schemas.** Recommended:
- **Backfills** mirror `walle backfill`: list (source and state filters), get, start (`{source, tables, filter?, pipelines?}`, which returns `201` with one backfill per table), and cancel. As in the CLI, these only record intent; the reader acts within its poll interval.
- **Schemas** are read-only: `GET /api/v1/sources/{source}/schemas?table=`. `walle schemas forget` stays CLI-only, since it needs walle stopped.

— Cost if wrong: small.

**D19. Pause semantics (owner).** Recommended:
- **What pauses:** pausing a pipeline stops its workers only. The reader keeps streaming into the log, so the slot keeps advancing, the source's WAL does not grow, and nothing changes in the source. The log in the system DB grows with the backlog.
- **Behavior:**
  - An in-flight batch finishes first. `exactly_once` pauses between transactions.
  - Parked redelivery pauses too.
  - The worker stays ready, since paused is healthy, and status shows it as paused.
  - Pause persists across restarts.
  - Repeating a pause or resume returns `200` and changes nothing (it is still audited).
- **Mechanism:** a row in `walle.pipeline_controls` (`pipeline`, `paused`, `reason`, `changed_by`, `changed_at`) and `NOTIFY walle_control` in the same transaction. Each process holds one `LISTEN`, re-reads all rows on every notification and on reconnect, and polls every 5 s as a fallback.
- **Status:** shows the requested state and, from the heartbeats, which instances have applied it.
- **Upgrade:** a worker older than this plan ignores pauses, so upgrade every worker before relying on pause. The README says so.
- Pause in YAML (`paused: true`) can come with config management.

— Owner: confirm the reader is not paused.

**D20. Live tail.** Recommended:
- **Route:** `GET /api/v1/pipelines/{pipeline}/tail`, Server-Sent Events. It needs viewer and `data:read`.
- **Events:**
  - It shows the changes after the pipeline's transform (table and op selection, filter, columns), in payload v1, which is what the sink receives.
  - `event: change` events carry `id: <partition>-<offset>`.
  - `event: lagged` (`{"dropped": n}`) is sent when the client falls behind.
  - A keep-alive comment goes out every 15 s.
- **Parameters:** `table`, `op` and `limit` (close after n events).
- **Cost control:** one shared hub per process reads every partition from its current end while at least one stream is open, and fans out through a bounded broadcast (1,024 events). Opening another stream adds no DB reads.
- **Limits:** `api.tail.max_streams`, default 8 (`429` beyond); `max_duration`, default 1 h.
- **Not supported:** resume (`Last-Event-ID` is ignored); changes the filter dropped are not shown (`include_filtered` can come later).

— Cost if wrong: small.

## Hardening

**D21. Rate limits.** Recommended:
- **Crate:** `governor` 0.10.4 used directly (98.7M downloads, released 2025-12-16) in a small axum middleware.
- **Limits:**
  - mutations are keyed by principal subject: 60 per minute, burst 10
  - authentication failures are keyed by peer IP: 10 per minute
  - beyond either, `429` with `Retry-After`
- **Why not `tower_governor` 0.8.0:** its last release and push were on 2025-08-14 (15 months ago, 25 open issues). Its value is the key extractor, and keying by principal needs a custom extractor anyway.
- All limits are configurable under `api.rate_limit`.

— Cost if wrong: swap in tower_governor; the limits stay the same.

**D22. CORS.** Recommended: off by default. When `api.cors.allowed_origins` is non-empty, tower-http's `CorsLayer` allows exactly those origins, with methods GET/POST and headers `authorization` and `content-type`. Credentials are not allowed. `*` is rejected at validation. — Cost if wrong: small.

**D23. In-process TLS.** Recommended: include it, as Task 12 (droppable without affecting the rest).
- Optional `api.tls: { cert_file, key_file }`, served through `axum-server` 0.9.2 with feature `tls-rustls-no-provider`, using the aws-lc-rs provider already in the tree.
- axum-server: released 2026-11-11, 48.9M downloads, MIT, no advisories.
- No hot reload: restart to rotate. A proxy stays the recommended deployment.

— Cost if wrong: drop the task.

**D24. Request handling.** Recommended:
- **Tracing and metrics:** tower-http 0.7.1 `TraceLayer`. Spans are named `HTTP {method} {route}` with HTTP semantic-convention fields, and an incoming `traceparent` is honored. Requests are counted in `http.server.request.duration{http.route, http.request.method, http.response.status_code}`.
- **Request id:** `x-request-id` (uuid v7). A client-supplied id is kept only if it is at most 64 printable ASCII characters.
- **Logging:** `Authorization`, `Cookie` and the proxy user header are marked sensitive and are never logged.
- **Limits:** request bodies are capped at 64 KiB, and non-SSE requests time out after 30 s.

— Cost if wrong: small.

## CLI

**D25. Remote CLI (owner).** Recommended: later, in a plan of its own (8c), using a Rust client generated from `openapi.json` (for example `progenitor`) once the contract has settled through 8b. Reasons:
- Building it now adds a second test surface for the same operations.
- A generated client tracks the document for free.
- `walle dlq` / `walle backfill` already work wherever the system DB is reachable.

The shared `ops` module (D2) keeps the behavior identical when it comes. Alternative: hand-write `--api-url` / `WALLE_API_TOKEN` support for `dlq` and `backfill` now (about one task). — Owner: later or now?

## Library record

Checked on crates.io and RustSec on 2026-11-28. Every license is in the `deny.toml` / `about.toml` allow-list, so no allow-list change is needed.

| Crate | Version | License | Last release | Downloads | Advisories | Use |
|---|---|---|---|---|---|---|
| utoipa | 6.0.0 | MIT OR Apache-2.0 | 2026-09-22 | 68.7M | none | OpenAPI types and derive |
| utoipa-axum | 0.3.0 | MIT OR Apache-2.0 | 2026-09-22 | 12.3M | none | router that registers docs (axum ^0.8.4) |
| argon2 | 0.6.0 | MIT OR Apache-2.0 | 2026-08-27 | 83.5M | none | token hashes |
| ipnet | 2.12.2 | MIT OR Apache-2.0 | 2026-09-06 | 783M | none | trusted CIDRs |
| governor | 0.10.4 | MIT | 2025-12-16 | 98.7M | none | rate limits |
| tower-http | 0.7.1 | MIT | 2026-08-31 | 669M | old ones only (2021, 2022) | trace, request id, CORS, limits |
| tokio-stream | 0.1.19 | MIT | 2026-07-22 | 617M | none | SSE stream adapters |
| axum-server | 0.9.2 | MIT | 2026-11-11 | 48.9M | none | optional TLS (Task 12) |
| rcgen (dev only) | 0.14.10 | MIT OR Apache-2.0 | 2026-08-28 | 162M | none | self-signed test certificates (Task 12), from the rustls organization; features `aws_lc_rs`, `pem` |
| uuid (feature `v7`) | workspace | MIT OR Apache-2.0 | — | — | none | instance and request ids |
| openidconnect (8b) | 4.1.0 | MIT | 2026-10-31 | 18.9M | none | OIDC code + PKCE |
| tower-sessions (8b) | 0.15.0 | MIT | 2026-02-01 | 5.1M | none | cookie sessions |
| tower-sessions-sqlx-store (8b) | 0.16.0 | MIT | 2026-11-11 | 1.1M | none | Postgres session store (sqlx 0.9) |
| cookie (8b, transitive) | ≥ 0.18.3 | MIT OR Apache-2.0 | 2026-11-23 | — | RUSTSEC-2026-0594 below 0.18.3 | session cookies |

Considered and not used:
- `tower_governor`: stale (D21).
- `aide`: less used than utoipa (D5).
- `utoipa-swagger-ui`: downloads at build time (D5).
- `axum-login`: redundant with walle's authenticator chain (D11).
- `axum-client-ip`: walle needs only the direct peer, which axum's `ConnectInfo` already gives.
- `sha2`: blake3 is already a dependency.
- `jsonwebtoken`: no JWTs in 8a. If 8b ever needs to validate bearer JWTs, openidconnect brings its own validation.

Every task that adds a crate runs `just deny` (`cargo deny check advisories licenses sources`) in its verification step, and fails if anything new is flagged.
