# walle Management API (8a) Implementation Plan: an operations API over YAML pipelines, with auth, audit, pause/resume and live tail

> **Revision 2 (owner approval, 2026-11-29):** D9: `data:read` is never implied by a role; DLQ group keys are row data; viewers see only an error kind and status code, and the full `last_error` text needs `data:read` (Task 8 stores the kind and status as structured columns). D16, D25 and D13 are approved, and so is the 2 % gate in Task 6. D19: pause stops workers only, and the pause response, the status and the docs show what a long pause costs (Task 10; see the ruling there: the log has no size limit, so what a long pause costs is unbounded log growth in the system DB, not reader stalls).

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Any walle instance can serve a public, authenticated `/api/v1` operations API. Through it an operator can:
- read status, lag, readiness and throughput for sources and pipelines
- operate the DLQ and backfills
- read schema history
- pause and resume pipelines
- tail changes live

Every mutation is audited in the system DB. The OpenAPI document is generated from the code and committed.

**Architecture:**
- **New crate `walle-api`** (`crates/api`): an axum router built with `utoipa-axum`, so routes and their docs are registered together. It also holds an `Authenticator` chain (`none`, `tokens`, `proxy`, with OIDC to come), one `Authorizer`, a two-phase auditor, governor rate limits, and an `ops` module. The `ops` module holds the DLQ and backfill logic, which the CLI then shares.
- **Separate listener:** the binary binds a public `api.listen` listener next to the internal admin listener and hands it a redacted `Catalog` plus store trait objects.
- **Cluster-wide state in the system DB:** three new tables:
  - `walle.audit`
  - `walle.instances`: per-process heartbeats with readiness, config digest, counter totals, slot stats and observed pause state
  - `walle.pipeline_controls`: pause state, pushed by `NOTIFY walle_control`

  That is how any instance can answer for all of them.
- **Throughput** comes from walle's own OTEL counters, read through an always-on `ManualReader`, so Prometheus is not needed.

**Tech Stack:** the existing workspace (axum 0.8, sqlx 0.9, tokio, opentelemetry 0.33, blake3). New crates (decisions D5, D7, D8, D21, D24, D23):
- `utoipa` 6.0, `utoipa-axum` 0.3
- `argon2` 0.6
- `ipnet` 2.12
- `governor` 0.10
- `tower-http` 0.7
- `tokio-stream` 0.1
- `uuid` feature `v7`
- `axum-server` 0.9, Task 12 only

**Spec:** the plan 8a brief (owner-approved design, relayed by the coordinator), refined by [2026-12-01-management-api-decisions.md](2026-12-01-management-api-decisions.md) (D1–D25). The decisions are what this plan implements; owner answers to D9, D16, D19 and D25 may change Tasks 7, 8, 10 and 11. Read with:
- `HANDOFF.md`: "Control plane", "Observability/UI", "Failure handling & delivery guarantees", "Backfills", "Packaging"
- README: "Admin listener and Prometheus", "Deployment", "Known limitations"
- `crates/bin/walle/src/{main,run,config,admin,dlq,backfill,schemas,describe,redact,sampler}.rs`
- `crates/core/src/{parking,backfill,schema,log,health}.rs`
- `crates/telemetry/src/{lib,instruments}.rs`

## Research findings

- **Admin listener:** `admin.rs` is the pattern to copy: bind eagerly with an error that names the address, then `serve(bound, state) -> Server` with `stop()`. `config.rs` rejects the key `api` today (test `api_key_is_rejected_for_now`, which is replaced). `cli::Role::Api` exists and `run::run` logs "role not implemented yet" for it.
- **DLQ CLI:** `dlq.rs::run_dlq` works over `&dyn ParkingStore` and writes text or JSON. Reasons are `skipped_by_operator` and `discarded_by_operator`. `discard --all` lists every id and then removes them. There is no single-entry get and no cursor: `ParkedFilter { status, partition, limit }`.
- **Backfill CLI:** `backfill.rs::run_backfill` works over `&dyn BackfillStore`. `start` validates the source, the `schema.table` form, and that each pipeline belongs to the source, then creates one backfill per table. Commands only record intent.
- **Schemas:** `SchemaRegistry::history(source)` returns every `TableSchema` version.
- **Redaction:** `describe::describe(&Config) -> Description` already omits sink configs and strips passwords (`redact::redact_url`). The API's `Catalog` is built from it, so no secret path is added.
- **Log reads:** `LogStore::read(partition, from, max) -> Vec<LogEntry{offset, change}>`, `end`, `wait_for` (PgLog wakes through `LISTEN walle_log`) and `committed(group, partition)`. The worker resolves schemas through `walle_worker::schemas::SchemaCache`, and payload v1 is `walle_core::payload::ChangeV1`.
- **Readiness:** `Readiness` is per process. Nothing in the system DB says which processes run or whether they are ready, hence `walle.instances` (D13).
- **Counters:** recorded today:
  - `walle.source.changes{source}`
  - `walle.log.append.changes`
  - `walle.deliveries{pipeline,sink,outcome}`
  - `walle.filtered{…,reason}`
  - `walle.parked{…,status}`

  With no `telemetry` section, `Telemetry::start(None)` hands out a no-op meter, so nothing can be read back (D14).
- **Licenses:** every new crate's license is in the `deny.toml` allow-list (decisions, "Library record").

## Global Constraints

- **Toolchain and lints:** toolchain `1.100.0`, MSRV `1.95`, edition 2024, `unsafe_code = "forbid"`. `just ci` (fmt check, `clippy --workspace --all-targets -D warnings`, tests) is green after every task. A task that adds a crate also runs `just deny`.
- **Docker tests:** Docker-backed tests are `#[ignore = "needs Docker"]` and use `walle_testkit` and `WALLE_TEST_PG` (default 17). CI runs PG 15–19.
- **Zero source footprint:** the API never connects to a source. All state is in the system DB. Slot stats come from the reader's own heartbeat.
- **Secrets are never returned or logged:** no sink config, no connection password, no token, no token hash, no `Authorization`, `Cookie` or proxy user header values in logs.
- **Read-only resources:** every source and pipeline resource carries `"managed_by": "yaml"`. Routes are nouns under `/api/v1` with stable YAML ids, so a later `PUT /api/v1/pipelines/{id}` and `/plan` fit without renames. Config CRUD is not built.
- **Every route** is authenticated, has an `Action` in the route table, and appears in `openapi.json`. Every mutating route goes through `ApiContext::mutate`, which runs authorize, then rate limit, then the audit `started` row, then the operation, then the audit result.
- **Errors** are `application/problem+json`, with statuses 400, 401, 403, 404, 409, 415, 429, 503 and 500. Bodies never contain internal error chains that could hold a URL.
- **New migrations** in `crates/log-sql/migrations`: `0010_audit.sql`, `0011_instances.sql`, `0012_parked_error_kind.sql`, `0013_pipeline_controls.sql`. They are forward-only and covered by the plan-7 downgrade guard.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Squash-merge only; the coordinator merges. No push.
- Never reference other organizations or unrelated projects in this repo.

**Action table** (D9). Roles: V = viewer, O = operator, A = admin; each role includes the ones below it. D = `data:read` is also required.

| Action | Needs | Routes |
|---|---|---|
| `ReadMeta` | V | `GET /api/v1/me`, `GET /api/v1/openapi.json` |
| `ReadStatus` | V | `GET /api/v1/instances`, `/sources`, `/sources/{source}`, `/pipelines`, `/pipelines/{pipeline}` |
| `ReadSchemas` | V | `GET /api/v1/sources/{source}/schemas` |
| `ReadDlq` | V | `GET /api/v1/pipelines/{pipeline}/dlq`, `/dlq/{id}`, `/dlq/tombstones` (`key`, `change` and full `last_error` omitted without D; `error_kind` and `error_status` always shown) |
| `ReadDlqData` | V + D | the same routes, with `key` and `change` included |
| `RetryDlq`, `SkipDlq`, `DiscardDlq` | O | `POST …/dlq/retry`, `…/dlq/skip`, `…/dlq/discard` |
| `ReadBackfills` | V | `GET /api/v1/backfills`, `/backfills/{id}` |
| `StartBackfill`, `CancelBackfill` | O | `POST /api/v1/backfills`, `POST /api/v1/backfills/{id}/cancel` |
| `PausePipeline`, `ResumePipeline` | O | `POST /api/v1/pipelines/{pipeline}/pause`, `…/resume` |
| `Tail` | V + D | `GET /api/v1/pipelines/{pipeline}/tail` (SSE) |
| `ReadAudit` | A | `GET /api/v1/audit` |

## Review Focus

1. **A browser on the operator's machine reaching a `none`-mode API** (DNS rebinding, or a cross-site form POST). A non-loopback `Host` must get `403`. A POST without `Content-Type: application/json`, or with a foreign `Origin`, must be refused before the handler runs. Tests in Task 2: `none_rejects_foreign_host` and `unsafe_method_requires_json`; `foreign_origin_is_refused`.
2. **IPv4-mapped IPv6 peers and the trusted-CIDR check.** On a dual-stack listener, a proxy at `10.1.2.3` arrives as `::ffff:10.1.2.3`. It must match `10.0.0.0/8`, and `::ffff:8.8.8.8` must not. Test in Task 4: `ipv4_mapped_peer_matches_v4_cidr`.
3. **The audit insert fails** (system DB unavailable, or the table missing after a bad deploy). The mutation must not happen: `503`, and the store is untouched. Test in Task 5: `mutation_refused_when_audit_insert_fails`.
4. **A slow SSE client while the pipeline writes thousands of changes per second.** Memory must stay bounded: the client gets an `event: lagged` with the dropped count, and other streams and the workers are unaffected. Test in Task 11: `slow_client_gets_lagged_event_bounded_memory`.
5. **A pause is issued while a worker is mid-batch, or while the control `LISTEN` connection is down.** The batch finishes and nothing is lost or duplicated. The pause takes effect within 5 s through the poll fallback even if the NOTIFY was missed, and resume delivers everything that arrived while paused. Tests in Task 10: `pause_applies_after_inflight_batch` and `missed_notify_applies_by_poll`; e2e `e2e_pause_resume_delivers_backlog_once`.

---

### Task 1: `walle-api` crate, the `api` config section and listener, problem errors, OpenAPI document

**Files:**
- Create:
  - `crates/api/Cargo.toml`
  - `crates/api/src/{lib,config,error,server,state,catalog,openapi,trace}.rs`
  - `crates/api/src/routes/{mod,meta}.rs`
  - `openapi.json` (generated)
- Modify:
  - root `Cargo.toml` (member and workspace deps: `utoipa = { version = "6.0.0", features = ["macros", "preserve_order"] }`, `utoipa-axum = "0.3.0"`, `tower-http = { version = "0.7.1", features = ["trace", "request-id", "sensitive-headers", "limit", "timeout", "cors"] }`; `uuid` adds `v7`)
  - `crates/bin/walle/src/{config,main,run,cli,describe}.rs`
  - `justfile` (`openapi` recipe)
- Test: unit tests in `config.rs`, `server.rs` and `openapi.rs`

**Interfaces:**
- Produces `walle_api::config`:
  - `ApiConfig { listen: SocketAddr (default 127.0.0.1:8464), auth: AuthConfig, cors: CorsConfig, rate_limit: RateLimitConfig, tail: TailConfig, audit: AuditConfig, tls: Option<TlsConfig> }`. Every struct has `#[serde(deny_unknown_fields)]` and defaults. Later tasks fill the sub-structs; Task 1 defines them with their defaults.
  - `AuthConfig { methods: Vec<AuthMethod> (default [None]), tokens: Vec<TokenConfig>, proxy: Option<ProxyConfig>, group_roles: BTreeMap<String, Role>, group_permissions: BTreeMap<String, Vec<Permission>> }`
  - `enum AuthMethod { None, Tokens, Proxy }` (snake_case)
  - `ApiConfig::apply_env(&mut self, get: impl Fn(&str) -> Option<String>) -> Result<(), ApiConfigError>`: reads `WALLE_API_AUTH`; an empty value is ignored.
  - `ApiConfig::validate(&self) -> Result<(), ApiConfigError>`
- Produces in the binary: `Config.api: Option<ApiConfig>`; `SystemDbPoolConfig.api: Option<u32>` (default 4).
- Produces `walle_api::error`:
  - `enum ApiError { Unauthenticated, Forbidden(String), NotFound { kind: &'static str, id: String }, BadRequest(String), Conflict(String), UnsupportedMediaType, TooManyRequests { retry_after: Duration }, Unavailable(String), Internal }`
  - `impl IntoResponse`, giving problem+json with a `request_id` member
  - `#[derive(ToSchema)] struct Problem`
- Produces `walle_api::catalog`:
  - `Catalog { sources: Vec<SourceEntry>, pipelines: Vec<PipelineEntry>, digest: String }`
  - `SourceEntry { description: SourceDescription }`
  - `PipelineEntry { description: PipelineDescription, exhausted_skip: bool, transform: Arc<walle_transform::Transform> }`
  - `SourceDescription` and `PipelineDescription` move from the binary's `describe.rs` into `walle_api::catalog` (the binary re-exports them), so the API owns the redacted shape. `digest` is the blake3 hex of the `describe` JSON.
- Produces `walle_api::server`: `bind(addr) -> Result<ApiBound, ApiServerError>` (message names the address and "api"), `serve(bound, state: ApiState) -> ApiServer { addr(), stop() }`, served with `into_make_service_with_connect_info::<SocketAddr>()`.
- Produces `walle_api::state::ApiState`: `Clone`, holding `Arc` fields. Task 1 has `catalog`, `instance: InstanceInfo { id: Uuid, version: &'static str, roles: Vec<String> }`. Later tasks add fields.
- Produces `walle_api::openapi`: `router(state) -> axum::Router` (via `OpenApiRouter::with_openapi(ApiDoc::openapi())…split_for_parts()`) and `document() -> utoipa::openapi::OpenApi`.
- Produces `walle_api::trace::layers(router) -> Router` (D24).

- [ ] **Step 1: Write the failing config tests** in `crates/api/src/config.rs`:
  - `defaults_are_loopback_none`
  - `none_on_non_loopback_is_refused` (`0.0.0.0:8464` and `[::]:8464`; the error contains `api.listen` and `loopback`)
  - `none_must_be_alone` (`[none, tokens]` → error)
  - `env_overrides_methods` (`WALLE_API_AUTH=tokens,proxy`)
  - `empty_env_is_ignored`
  - `unknown_key_is_rejected`

  In the binary's `config.rs`, replace `api_key_is_rejected_for_now` with `api_section_parses` and `api_section_absent_is_none`.
- [ ] **Step 2: Run** `cargo test -p walle-api config` and `cargo test -p walle config::tests::api`. Expected: FAIL (crate missing).
- [ ] **Step 3: Implement** the crate skeleton and `config.rs`. Call `apply_env` and `validate` from `Config::load`, so `walle check` reports violations.
- [ ] **Step 4: Write the failing server tests** in `server.rs`, using `ApiState::for_tests()` (an empty catalog, `none` auth until Task 2 replaces it):
  - `unknown_path_is_problem_404` (content type `application/problem+json`, `status: 404`)
  - `request_id_is_echoed` (a valid incoming `x-request-id` is kept; an over-long one is replaced with a uuid v7)
  - `body_over_64k_is_413`
  - `bind_busy_port_names_address`
- [ ] **Step 5: Implement** `server.rs`, `error.rs` and `trace.rs`:
  - tower-http `TraceLayer` with span name `HTTP {method} {matched path}`
  - `SetRequestIdLayer` and `PropagateRequestIdLayer`
  - `SetSensitiveRequestHeadersLayer` (`authorization`, `cookie`, the proxy user header name)
  - `RequestBodyLimitLayer(64 * 1024)`
  - `TimeoutLayer(30 s)` applied to non-SSE routes only (a route-level layer)
  - an incoming `traceparent` extracted with the global propagator onto the span (`tracing_opentelemetry::OpenTelemetrySpanExt::set_parent`)
  - histogram `http.server.request.duration` (seconds) on the process meter
- [ ] **Step 6: Write the failing OpenAPI tests** in `openapi.rs`:
  - `openapi_json_is_current`: serialize `document()` with `to_pretty_json()` plus a trailing newline and compare it with `include_str!("../../../openapi.json")`. With `WALLE_BLESS_OPENAPI=1`, write the file instead and pass.
  - `document_is_openapi_3_1_with_problem_schema`
- [ ] **Step 7: Implement** `openapi.rs` and `routes/meta.rs` with `GET /api/v1/openapi.json` (serves `document()`) and a placeholder `GET /api/v1/me`, which Task 2 completes. Add the recipe `openapi: WALLE_BLESS_OPENAPI=1 cargo test -p walle-api openapi_json_is_current`. Generate `openapi.json`.
- [ ] **Step 8: Wire the listener** in the binary:
  - `main.rs` binds the API right after the admin listener when `config.api.is_some()` and the effective roles contain `Api`. A busy port fails before anything connects.
  - It serves after `run::run` has built the stores. To allow that, `run::run` gains `api: Option<ApiBound>`, builds `ApiState` from its pools, and stops the server before returning. The admin listener stays in `main.rs`.
  - `--roles=api` alone runs `migrate::prepare`, serves, and waits for shutdown (the `run_readers || run_workers` early return now also checks `Api`).
  - Log `api listener up addr=…`.
  - Test `run_with_api_role_only_serves_me` in `run.rs` (ignored, needs Docker): start `--roles=api` against a testkit PG and `GET /api/v1/me` → 200.
- [ ] **Step 9: Run** `cargo test -p walle-api`, `just ci`, `just deny`, and `cargo test -p walle run_with_api_role_only -- --ignored`. Expected: all PASS; deny prints `advisories ok, licenses ok, sources ok`.
- [ ] **Step 10: Commit**: `feat(api): walle-api crate, api listener, problem errors and generated OpenAPI`.

### Task 2: Principal, authenticator chain, `none` mode, authorization, request guards

**Files:**
- Create: `crates/api/src/auth/{mod,none}.rs`, `crates/api/src/authz.rs`, `crates/api/src/guard.rs`, `crates/api/src/context.rs`
- Modify: `crates/api/src/{state,openapi}.rs`, `crates/api/src/routes/meta.rs`
- Test: unit tests in `authz.rs`, `guard.rs` and `auth/none.rs`; `crates/api/tests/routes_authz.rs`

**Interfaces:**
- Produces `walle_api::auth`:
  - `#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize, ToSchema)] #[serde(rename_all = "snake_case")] enum Role { Viewer, Operator, Admin }`
  - `enum Permission { #[serde(rename = "data:read")] DataRead }`
  - `#[derive(Clone, Debug, Serialize, ToSchema)] struct Principal { subject: String, kind: PrincipalKind, role: Option<Role>, permissions: BTreeSet<Permission>, groups: Vec<String> }`
  - `enum PrincipalKind { Anonymous, Token, Proxy }` (OIDC adds `Session`)
  - `enum AuthOutcome { Authenticated(Principal), NotPresent, Rejected(&'static str) }`
  - `#[async_trait] trait Authenticator: Send + Sync { fn name(&self) -> &'static str; async fn authenticate(&self, parts: &http::request::Parts, peer: SocketAddr) -> AuthOutcome; }`
  - `struct AuthChain(Vec<Arc<dyn Authenticator>>)` with `AuthChain::from_config(&AuthConfig) -> Result<AuthChain, ApiConfigError>`
  - the middleware `authenticate(State, ConnectInfo, Request, Next)`, which inserts `Principal` into request extensions. On failure it returns `401` with `WWW-Authenticate: Bearer realm="walle"`, counts `walle.api.auth.failures{method,reason}`, and logs at `warn` with the peer.
- Produces `walle_api::authz`:
  - `enum Action` (the action table)
  - `enum Resource { Global, Source(String), Pipeline(String), Backfill(String) }`
  - `struct Denied { action: Action, reason: String }`
  - `trait Authorizer: Send + Sync { fn authorize(&self, principal: &Principal, action: Action, resource: &Resource) -> Result<(), Denied>; }`
  - `struct RoleAuthorizer`
  - `fn required(action: Action) -> (Role, bool /*data_read*/)`
  - `const ROUTES: &[(&str /*method*/, &str /*openapi path*/, Action)]`
- Produces `walle_api::context::ApiContext`: an extractor holding `Principal`, peer `SocketAddr`, request id and `ApiState`. `authorize(&self, Action, Resource) -> Result<(), ApiError>`. `has(Permission) -> bool`.
- Produces `walle_api::guard::request_guard`: middleware applying D4. For unsafe methods it requires `content-type: application/json` (else `415`) and refuses an `Origin` that is neither the request's own origin nor in `cors.allowed_origins` (`403`). In `none` mode it refuses a `Host` other than `localhost`, `127.0.0.1` or `[::1]` (any port) with `403`.
- `GET /api/v1/me` → `Principal` (any authenticated principal, `ReadMeta`).

- [ ] **Step 1: Write the failing authorization unit tests** (`authz.rs`):
  - `role_matrix`: table-driven over every `Action` × {no role, viewer, operator, admin} × {with, without `data:read`}, asserting allow or deny exactly per the action table. Includes: an admin without `data:read` is denied `Tail` and `ReadDlqData`; a viewer with `data:read` is allowed `Tail`; no role is denied everything, `ReadMeta` included.
  - `denied_names_action_and_missing_grant` (the message contains `operator` or `data:read`).
- [ ] **Step 2: Run** `cargo test -p walle-api authz`. Expected: FAIL.
- [ ] **Step 3: Implement** `authz.rs` and `auth/mod.rs`. `RoleAuthorizer` ignores `resource` (it exists for later scoping; documented on the trait).
- [ ] **Step 4: Write the failing `none` and guard tests**:
  - `auth/none.rs`: `none_grants_admin_and_data_read`
  - `guard.rs` (a router with one GET and one POST echo route):
    - `none_rejects_foreign_host` (`Host: evil.example:8464` → 403; `localhost:8464`, `127.0.0.1:1`, `[::1]:8464` → 200)
    - `unsafe_method_requires_json` (POST with no content type, `text/plain`, or `application/x-www-form-urlencoded` → 415; `application/json; charset=utf-8` → passes)
    - `foreign_origin_is_refused` (`Origin: https://evil.example` → 403; the same origin as `Host` → passes)
    - `get_is_not_content_type_checked`
- [ ] **Step 5: Implement** `auth/none.rs` (subject `anonymous`, kind `Anonymous`, `Admin`, `{DataRead}`) and `guard.rs`. Layer order, outermost first: trace → request id → guard → authenticate → handlers.
- [ ] **Step 6: Write the failing route-coverage test** `crates/api/tests/routes_authz.rs`:
  - `every_route_has_an_action`: for every `(path, method)` in `document().paths`, there is exactly one `ROUTES` entry, and every `ROUTES` entry exists in the document.
  - `unauthenticated_request_is_401` (a chain with one test authenticator returning `NotPresent`, every route in `ROUTES` → 401 with `WWW-Authenticate`).

  Later tasks append their routes to `ROUTES`, and this test enforces it.
- [ ] **Step 7: Run** `cargo test -p walle-api`. Expected: PASS.
- [ ] **Step 8: Commit**: `feat(api): authenticator chain, none mode, role authorizer and request guards`.

### Task 3: Static API tokens and `walle token create`

**Files:**
- Create: `crates/api/src/auth/tokens.rs`, `crates/bin/walle/src/token.rs`
- Modify:
  - root and api `Cargo.toml` (`argon2 = { version = "0.6.0", features = ["std", "password-hash"] }`, `blake3`)
  - `crates/api/src/config.rs` (`TokenConfig`)
  - `crates/bin/walle/src/{cli,main,lib}.rs`
- Test: unit tests in `auth/tokens.rs` and `token.rs`

**Interfaces:**
- Produces `TokenConfig { id: String, hash: String /*PHC*/, role: Role, permissions: Vec<Permission> }`. Validation:
  - id matches `^[a-z0-9][a-z0-9-]{0,62}$`
  - ids are unique
  - `hash` parses as a PHC string with algorithm `argon2id`
  - `tokens` is non-empty when `methods` contains `tokens`
  - a parse failure names the token id, never the hash
- Produces `walle_api::auth::tokens`:
  - `fn generate(id: &str) -> Result<(String /*token*/, String /*PHC hash*/), TokenError>`: the token is `walle.<id>.<base64url(32 random bytes)>`; the hash uses `Argon2::default()` with a random salt
  - `struct TokenAuthenticator` implementing `Authenticator`
  - `TokenAuthenticator::new(&[TokenConfig]) -> Result<Self, ApiConfigError>`
- `walle token create --id <id> [--role viewer|operator|admin] [--data-read]`, defaults `--role viewer`. It needs no config file (it dispatches before config load, like `health --url`) and prints:
  ```
  token: walle.<id>.<secret>
  (shown once; store it in your secret manager)
  config:
    - { id: <id>, hash: "<phc>", role: <role>, permissions: [...] }
  ```

- [ ] **Step 1: Write the failing tests** (`auth/tokens.rs`, using hashes made with `generate` at low test cost via `Params::new(8, 1, 1)`):
  - `valid_token_authenticates_with_role_and_permissions`
  - `wrong_secret_is_rejected`
  - `unknown_id_is_rejected_after_a_dummy_verify` (assert through a verify counter: exactly one verification ran)
  - `malformed_bearer_is_rejected` (`Bearer abc`, `Bearer walle.x`, `Basic …`)
  - `no_authorization_header_is_not_present`
  - `cache_hits_skip_verification` (same token twice → one verification; after the TTL, a tokio test-util paused clock advanced 5 min + 1 s → two)
  - `cache_is_bounded` (1,025 distinct valid tokens → at most 1,024 entries)
  - `error_never_contains_secret_or_hash` (`Debug`/`Display` of every error and of `TokenConfig` redact `hash`)
- [ ] **Step 2: Run** `cargo test -p walle-api tokens`. Expected: FAIL.
- [ ] **Step 3: Implement** `tokens.rs`:
  - parse `Authorization: Bearer walle.<id>.<secret>` and look the id up in a `HashMap<String, TokenEntry>`
  - verify with `PasswordVerifier` on `tokio::task::spawn_blocking`
  - an unknown id verifies against a fixed dummy PHC hash and then rejects
  - the cache is a `Mutex<HashMap<[u8; 32] /*blake3(token)*/, (Principal, Instant)>>`: cleared entirely when it would exceed 1,024 entries, with a TTL of 5 min
  - principal `subject = "token:<id>"`
- [ ] **Step 4: Write the failing CLI test** `token.rs::create_prints_token_and_matching_hash`: parse the printed config line back into `TokenConfig`; `TokenAuthenticator` accepts the printed token. Also `create_rejects_bad_id`.
- [ ] **Step 5: Implement** `token.rs` and the CLI wiring.
- [ ] **Step 6: Run** `cargo test -p walle-api tokens`, `cargo test -p walle token`, `just ci`, `just deny`. Expected: PASS.
- [ ] **Step 7: Commit**: `feat(api): static bearer tokens with argon2id hashes and walle token create`.

### Task 4: Trusted auth proxy and group mapping

**Files:**
- Create: `crates/api/src/auth/proxy.rs`
- Modify: root and api `Cargo.toml` (`ipnet = { version = "2.12.2", features = ["serde"] }`), `crates/api/src/config.rs` (`ProxyConfig`)
- Test: unit tests in `auth/proxy.rs`; an integration test in `crates/api/tests/proxy.rs`

**Interfaces:**
- Produces `ProxyConfig { trusted_cidrs: Vec<IpNet> (required, non-empty), user_header: HeaderName (default x-forwarded-user), groups_header: Option<HeaderName> (default x-forwarded-groups), groups_separator: String (default ",") }`. Validation: `0.0.0.0/0` and `::/0` are refused unless `allow_any_peer: true` is also set (documented as a foot-gun).
- Produces `walle_api::auth::proxy::ProxyAuthenticator::new(&ProxyConfig, group_roles, group_permissions)`. Its role is the highest role mapped from any group, and its permissions are the union over groups. Subject `proxy:<user>`. Groups are trimmed, and empty ones dropped.
- Produces `fn normalize_peer(ip: IpAddr) -> IpAddr` (IPv4-mapped IPv6 → IPv4).

- [ ] **Step 1: Write the failing tests**:
  - `trusted_peer_with_user_is_authenticated`
  - `untrusted_peer_with_user_header_is_rejected` (the outcome is `Rejected("untrusted proxy peer")`)
  - `trusted_peer_without_user_is_not_present`
  - `groups_map_to_highest_role` (`walle-viewers,walle-admins` → admin)
  - `groups_map_permissions` (`walle-data` → `data:read`)
  - `unmapped_groups_have_no_role` (authenticated; a route then gives 403, checked in `tests/proxy.rs`)
  - `ipv4_mapped_peer_matches_v4_cidr` (`::ffff:10.1.2.3` in `10.0.0.0/8`; `::ffff:8.8.8.8` not)
  - `ipv6_cidr` (`fd00::/8`)
  - `oversized_or_non_utf8_user_header_is_rejected` (over 256 bytes, or invalid UTF-8)
  - `catch_all_cidr_needs_explicit_opt_in`
- [ ] **Step 2: Run** `cargo test -p walle-api proxy`. Expected: FAIL.
- [ ] **Step 3: Implement** `proxy.rs`.
- [ ] **Step 4: Write and run** `tests/proxy.rs::chain_tokens_then_proxy`, with `methods: [tokens, proxy]`:
  - a valid token from an untrusted peer → 200
  - a forged user header from an untrusted peer, together with a valid token → 401 (D8)
  - a trusted peer with an admin group → 200 on `/me` with `role: admin`
  - an unmapped user → 403 on `GET /api/v1/pipelines`

  Peers are simulated by inserting `ConnectInfo` in a `tower::ServiceExt::oneshot` request.
- [ ] **Step 5: Run** `just ci`, `just deny`. Expected: PASS.
- [ ] **Step 6: Commit**: `feat(api): trusted auth proxy with CIDR check and group role mapping`.

### Task 5: Audit store, two-phase auditing, mutation rate limits, `GET /api/v1/audit`

**Files:**
- Create:
  - `crates/core/src/audit.rs`
  - `crates/log-sql/migrations/0010_audit.sql`
  - `crates/log-sql/src/audit.rs`
  - `crates/testkit/src/{memory_audit,audit_conformance}.rs`
  - `crates/api/src/{audit,limit}.rs`
  - `crates/api/src/routes/audit.rs`
- Modify:
  - `crates/core/src/lib.rs`, `crates/log-sql/src/lib.rs`, `crates/testkit/src/lib.rs`
  - `crates/core/src/migrations.rs` (only if it lists walle versions)
  - `crates/api/src/{context,state,config}.rs`
  - root and api `Cargo.toml` (`governor = "0.10.4"`)
  - `crates/bin/walle/src/run.rs` (build `PgAudit`)
- Test: `crates/log-sql/tests/audit_postgres.rs` (ignored; runs the conformance suite), the testkit memory conformance, unit tests in `crates/api/src/{audit,limit}.rs`

**Interfaces:**
- Migration `0010_audit.sql`:
  ```sql
  CREATE TABLE walle.audit (
      id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      at          timestamptz NOT NULL DEFAULT now(),
      finished_at timestamptz,
      actor       text NOT NULL,
      actor_kind  text NOT NULL,
      action      text NOT NULL,
      resource    text NOT NULL,        -- e.g. "pipeline:orders", "backfill:42", "global"
      request_id  text NOT NULL,
      source_addr inet NOT NULL,
      params      jsonb NOT NULL,
      result      text NOT NULL CHECK (result IN ('started','ok','error','denied')),
      status      smallint,
      detail      text
  );
  CREATE INDEX audit_at ON walle.audit (at);
  ```
- Produces `walle_core::audit`:
  - `NewAuditEvent { actor, actor_kind, action, resource, request_id, source_addr: IpAddr, params: serde_json::Value }`
  - `AuditEvent { id: i64, at: i64 /*unix µs*/, finished_at: Option<i64>, …, result: AuditResult, status: Option<u16>, detail: Option<String> }`
  - `enum AuditResult { Started, Ok, Error, Denied }`
  - `AuditFilter { after: Option<i64>, limit: usize, actor: Option<String>, action: Option<String> }` (newest first, `after` = id upper bound, exclusive)
  - `#[async_trait] trait AuditStore: Send + Sync`:
    - `begin(&self, e: NewAuditEvent) -> Result<i64, AuditError>`
    - `finish(&self, id: i64, result: AuditResult, status: u16, detail: Option<&str>) -> Result<(), AuditError>`
    - `record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError>` (one insert with result `denied`, status 403)
    - `list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, AuditError>`
    - `prune(&self, before: i64) -> Result<u64, AuditError>`
- Produces `walle_log_sql::PgAudit::from_pool(PgPool) -> Result<PgAudit, AuditError>` and `walle_testkit::{MemoryAudit, audit_conformance::run(store)}`.
- Produces `ApiContext::mutate<T>(&self, action: Action, resource: Resource, params: serde_json::Value, op: impl Future<Output = Result<T, ApiError>>) -> Result<T, ApiError>`. The order is:
  1. authorize; on deny, `record_denied` and return 403 (if `record_denied` fails, still 403, with an error logged)
  2. rate limit (429; not audited, but logged and counted)
  3. `begin` (failure → `ApiError::Unavailable("audit log unavailable")`, and `op` is not polled)
  4. await `op`
  5. `finish(ok|error, status, detail)`; a `finish` failure is logged, and the response is unchanged

  It also emits `tracing::info!(target: "walle::audit", actor, action, resource, result, status, request_id, peer)` and the counter `walle.api.audit{action,result}`. `params` must never include payloads (enforced by the callers' DTOs).
- Produces `walle_api::limit::Limits`:
  - `mutations: governor::DefaultKeyedRateLimiter<String>` (key = principal subject; `RateLimitConfig { mutations_per_minute: 60, mutation_burst: 10, auth_failures_per_minute: 10 }`)
  - `auth_failures: DefaultKeyedRateLimiter<IpAddr>`
  - Once a peer's failures are exhausted, `authenticate` answers `429 Retry-After` without running authenticators.
- Produces an audit pruner: `walle_api::audit::spawn_pruner(store, retention, shutdown)`, hourly (first run 1 min after start); `AuditConfig { retention: Duration (default 90 d, min 1 d) }`.
- `GET /api/v1/audit?after&limit&actor&action` (`ReadAudit`; limit default 100, max 1,000).

- [ ] **Step 1: Write the conformance suite** `audit_conformance::run`:
  - `begin_then_finish_ok`
  - `finish_unknown_id_errors`
  - `record_denied_is_one_row`
  - `list_newest_first_with_cursor`
  - `list_filters_actor_and_action`
  - `prune_deletes_only_older`
  - `params_round_trip_json`
- [ ] **Step 2: Run** `cargo test -p walle-testkit audit` and `cargo test -p walle-log-sql --test audit_postgres -- --ignored`. Expected: FAIL.
- [ ] **Step 3: Implement** `MemoryAudit`, the migration and `PgAudit`. Run both suites. Expected: PASS. Run `cargo test -p walle-log-sql --test migrations -- --ignored` (the migration status test sees version 10).
- [ ] **Step 4: Write the failing `mutate` tests** (`crates/api/src/audit.rs`, with a fake op counting polls and a `MemoryAudit` wrapper that can be made to fail):
  - `ok_mutation_writes_started_then_ok`
  - `failing_op_records_error_and_status`
  - `denied_is_recorded_and_op_not_run`
  - `mutation_refused_when_audit_insert_fails` (503, op polled 0 times)
  - `finish_failure_keeps_response`
  - `audit_event_is_logged` (a `tracing` capture layer sees target `walle::audit`)
- [ ] **Step 5: Write the failing limit tests** (`limit.rs`, governor with a fake clock via `governor::clock::FakeRelativeClock`):
  - `mutation_burst_then_429_with_retry_after`
  - `limits_are_per_principal`
  - `auth_failures_per_ip_short_circuit`
- [ ] **Step 6: Implement** `audit.rs`, `limit.rs`, `routes/audit.rs` and the pruner. Register the route in `ROUTES` (Task 2). Regenerate `openapi.json`.
- [ ] **Step 7: Run** `cargo test -p walle-api`, `just ci`, `just deny`. Expected: PASS.
- [ ] **Step 8: Commit**: `feat(api): audit table with two-phase records, mutation rate limits and audit listing`.

### Task 6: Instance heartbeats and counter totals

**Files:**
- Create:
  - `crates/core/src/instances.rs`
  - `crates/log-sql/migrations/0011_instances.sql`
  - `crates/log-sql/src/instances.rs`
  - `crates/testkit/src/{memory_instances,instances_conformance}.rs`
  - `crates/telemetry/src/totals.rs`
  - `crates/bin/walle/src/heartbeat.rs`
  - `crates/api/src/routes/instances.rs`
- Modify:
  - `crates/telemetry/src/lib.rs` (always build a provider; `totals()`)
  - `crates/sources/postgres/src/source.rs` (expose the reader's latest `slot_stats` through a `SlotStatsHandle`)
  - `crates/bin/walle/src/{run,main,sampler}.rs`
- Test: `crates/telemetry/tests/totals.rs`, the instance conformance suite (memory and `crates/log-sql/tests/instances_postgres.rs`, ignored), `heartbeat.rs` unit tests, a bench run

**Interfaces:**
- Migration `0011_instances.sql`: `walle.instances (id uuid PRIMARY KEY, hostname text NOT NULL, version text NOT NULL, roles text[] NOT NULL, started_at timestamptz NOT NULL, last_seen timestamptz NOT NULL, config_digest text NOT NULL, report jsonb NOT NULL)`.
- Produces `walle_core::instances`:
  - `InstanceReport { readiness: ReadinessReport, totals: Totals, slots: Vec<SlotReport>, paused: BTreeMap<String /*pipeline*/, bool> }` (serde). `paused` is filled by Task 10; it is empty until then.
  - `SlotReport { source, slot, lag_bytes: Option<u64>, wal_status: Option<String>, active: bool }`
  - `Instance { id: Uuid, hostname, version, roles: Vec<String>, started_at: i64, last_seen: i64, config_digest: String, report: InstanceReport }`
  - `trait InstanceRegistry`:
    - `heartbeat(&self, i: &Instance) -> Result<(), InstanceError>` (upsert; `last_seen = now()` server-side)
    - `remove(&self, id: Uuid) -> Result<(), InstanceError>`
    - `list(&self) -> Result<Vec<Instance>, InstanceError>`
    - `prune(&self, stale_for: Duration) -> Result<u64, InstanceError>`
- Produces `walle_telemetry::Totals { sources: BTreeMap<String, u64> /*changes read*/, appended: u64, pipelines: BTreeMap<String, PipelineTotals> }` and `PipelineTotals { delivered: u64, failed: u64, filtered: u64, parked: u64 }`. `deliveries` outcomes map as delivered = `ok`; failed = every other outcome; check `recorder.rs` outcome names and list them in the doc comment.
- Produces `Telemetry::totals(&self) -> Totals` (reads a `ManualReader` with cumulative temporality, added to every provider). `Telemetry::start(None)` now builds a provider with only that reader.
- Produces `walle::heartbeat::spawn(registry, instance: Instance, readiness, telemetry, slots: SlotStatsHandle, interval = 5 s, shutdown) -> JoinHandle<()>`. On shutdown it calls `remove`. Every tick it also prunes instances stale for over 1 h. It runs in every long-running process, whatever its roles.
- `GET /api/v1/instances` (`ReadStatus`) → `[{ id, hostname, version, roles, started_at, last_seen, stale: bool /*last_seen older than 30 s*/, config_digest, config_matches: bool /*== this instance's digest*/, readiness }]`. Totals and slots are not part of this response; Task 7 uses them.

- [ ] **Step 1: Write the failing telemetry tests** `crates/telemetry/tests/totals.rs`:
  - `totals_without_telemetry_section`: `Telemetry::start(None)`, then record through `WorkerMetrics::new(&t.meter())` (`deliveries` with pipeline `p`, outcome ok ×3, one failure) and `SourceMetrics.changes` ×5 → `totals()` has `pipelines["p"].delivered == 3`, `failed == 1`, `sources[src] == 5`.
  - `totals_with_prometheus_match_exposition`.
- [ ] **Step 2: Run** `cargo test -p walle-telemetry --test totals`. Expected: FAIL.
- [ ] **Step 3: Implement** `totals.rs` and the provider change. Keep `/metrics` byte-identical: the existing telemetry tests must still pass.
- [ ] **Step 4: Measure overhead (D14):** run `bench` (the plan-6 throughput scenario, telemetry section absent) before and after, three runs each. Record the median rows/s in the task report. If it drops by more than 2 %, stop and report to the coordinator with the numbers (the fallback in D14 is then a revision, not a silent change).
- [ ] **Step 5: Write the instance conformance suite**:
  - `heartbeat_upserts`
  - `list_returns_report_round_trip`
  - `remove_deletes`
  - `prune_only_stale`

  Implement memory, migration and Pg. Run both suites. Expected: PASS.
- [ ] **Step 6: Write the failing `heartbeat.rs` tests** (memory registry, paused tokio clock):
  - `writes_every_interval_with_readiness`
  - `removes_on_shutdown`
  - `registry_error_is_logged_not_fatal`
  - `digest_equals_catalog_digest`

  Implement. In `run.rs`, start the reader's slot sampling (the sampler's existing `slot_stats` code moved behind `SlotStatsHandle`) whenever readers run, not only with `telemetry`.
- [ ] **Step 7: Implement** `routes/instances.rs` with `ROUTES`, and regenerate `openapi.json`. Unit test `instances_marks_stale_and_digest_mismatch`.
- [ ] **Step 8: Run** `just ci`, plus `cargo test -p walle-log-sql --test instances_postgres -- --ignored`. Expected: PASS.
- [ ] **Step 9: Commit**: `feat: instance heartbeats with readiness, config digest and counter totals`.

### Task 7: Status endpoints: sources and pipelines

**Files:**
- Create: `crates/api/src/status.rs`, `crates/api/src/routes/{sources,pipelines}.rs`, `crates/api/src/dto.rs`
- Modify: `crates/api/src/state.rs` (stores: `log: Arc<dyn LogStore>`, `parking: Arc<dyn ParkingStore>`, `instances: Arc<dyn InstanceRegistry>`)
- Test: unit tests in `status.rs`; `crates/api/tests/status.rs` (memory stores)

**Interfaces:**
- Produces `walle_api::status::StatusService`:
  - `new(log, parking, instances, catalog)`
  - `pipeline(&self, id) -> Result<PipelineStatus, ApiError>`, `pipelines()`, `source(id)`, `sources()`
  - log lag: `Σ_p end(p) − committed(group(id), p).unwrap_or(0)` over `LogStore`, cached per pipeline for 2 s
  - rates: an internal sampler task reads `instances.list()` every 5 s and keeps 13 samples per instance id. The rate is `(last − first) / Δt` over the samples in the last 60 s, summed across non-stale instances. If any instance has fewer than two samples, the rate is reported as `null`.
- DTOs (`ToSchema`):
  - `SourceStatus { id, managed_by: "yaml", publication, slot, connection /*redacted*/, initial_snapshot, readers: Vec<ComponentState>, slot: Option<SlotReport> /*freshest non-stale*/, rates: SourceRates { changes_per_sec: Option<f64> } }`
  - `PipelineStatus { id, managed_by: "yaml", source, sink: SinkView { kind, delivery }, tables, ops, filter, route, columns, on_failure, state: PipelineState, workers: Vec<ComponentState>, lag: LogLag { changes: u64, partitions: Vec<PartitionLag { partition, end, committed }> }, parked: ParkedSummary { retrying: Usage, dead: Usage }, rates: PipelineRates { delivered_per_sec, failed_per_sec, filtered_per_sec, parked_per_sec: Option<f64> }, paused: PauseView /*Task 10 fills; until then { requested: false, observed: [] }*/ }`
  - `enum PipelineState { Running, Paused, Degraded /*any worker not ready*/, Stopped /*no non-stale instance runs a worker*/ }`
  - `ComponentState { instance: Uuid, hostname, ready: bool }`
- Routes (`ReadStatus`): `GET /api/v1/sources`, `/sources/{source}`, `/pipelines`, `/pipelines/{pipeline}`. Unknown id → 404 `{kind: "pipeline", id}`.

- [ ] **Step 1: Write the failing `status.rs` tests**, with a memory log (testkit), memory parking and memory instances:
  - `lag_is_end_minus_committed_per_partition` (4 partitions; uncommitted counts from 0)
  - `lag_is_cached_for_two_seconds` (paused clock)
  - `rates_from_two_heartbeats` (totals delivered 100 → 400 over 30 s → 10.0/s)
  - `rates_sum_instances_and_survive_restart` (instance A stops being reported, new instance B starts from 0 → no negative rate)
  - `rates_null_with_one_sample`
  - `state_degraded_when_a_worker_not_ready`
  - `state_stopped_without_live_workers`
  - `stale_instances_are_ignored`
- [ ] **Step 2: Run** `cargo test -p walle-api status`. Expected: FAIL.
- [ ] **Step 3: Implement** `status.rs` and the DTOs.
- [ ] **Step 4: Write the failing route tests** `tests/status.rs`:
  - `pipelines_list_and_get`
  - `unknown_pipeline_is_404_problem`
  - `responses_never_contain_secrets`: the catalog is built from a config whose sink config holds `secret-token-123` and whose source URL holds password `pw-456`; the body of every status route contains neither string
  - `managed_by_yaml_on_every_resource`
- [ ] **Step 5: Implement** the routes and the binary wiring (build `StatusService` in `run.rs`). Regenerate `openapi.json`. Run `just ci`. Expected: PASS.
- [ ] **Step 6: Commit**: `feat(api): source and pipeline status with lag, readiness and throughput`.

### Task 8: DLQ endpoints and the shared `ops::dlq`

**Files:**
- Create: `crates/api/src/ops/{mod,dlq}.rs`, `crates/api/src/routes/dlq.rs`
- Modify:
  - `crates/core/src/parking.rs` (`get`, `ParkedFilter.after`, `ErrorInfo`), `crates/core/src/sink.rs` (`SinkError.status`), `crates/sinks/webhook/src/lib.rs`, `crates/worker/src/partition.rs` and `partition/exactly_once.rs` (fill `ErrorInfo`), `crates/log-sql/migrations/0012_parked_error_kind.sql`
  - `crates/log-sql/src/parking.rs`
  - `crates/testkit/src/{memory_parking,parking_conformance}.rs`
  - `crates/bin/walle/src/dlq.rs` (call `ops::dlq`; output unchanged)
- Test: new conformance cases; `crates/api/tests/dlq.rs`; the existing `dlq.rs` CLI tests unchanged and passing

**Interfaces:**
- Produces `ParkingStore::get(&self, pipeline: &str, id: ParkedId) -> Result<Option<Parked>, ParkError>` and `ParkedFilter { status, partition, after: Option<ParkedId> /*ids > after*/, limit }`. List order stays id ascending. Every existing `ParkedFilter` literal gains `after: None`.
- Produces `walle_api::ops::dlq`:
  - `SKIPPED_REASON`, `DISCARDED_REASON` (moved from the binary)
  - `enum Target { Ids(Vec<ParkedId>), AllDead, All }`
  - `async fn retry(store, pipeline: &PipelineInfo, target: Target /*not All*/, now) -> Result<RetryOutcome { retried: u64, warnings: Vec<String> }, OpError>`
  - `async fn skip(store, pipeline, ids, now) -> Result<u64, OpError>`
  - `async fn discard(store, pipeline, target, now) -> Result<u64, OpError>`
  - `PipelineInfo` moves here from the binary.
- Routes:
  - `GET …/dlq?status&partition&limit&after` → `{ items: [ParkedView], next_after: Option<ParkedId> }`
  - `GET …/dlq/{id}` → `ParkedView`
  - `GET …/dlq/tombstones?limit` → `[TombstoneView]`
  - `POST …/dlq/retry {ids?: [id], all_dead?: bool}` (exactly one, else 400) → `{ retried, warnings }`
  - `POST …/dlq/skip {ids}` → `{ skipped }`
  - `POST …/dlq/discard {ids?, all_dead?, all?, confirm?}` (`all` without `confirm: true` → 400 naming `confirm`) → `{ discarded }`
- **Structured error kind (revision 2, D9).** `SinkError` gains `status: Option<u16>` (the sink's protocol status, e.g. the webhook's HTTP status; `SinkError::with_status(self, u16)`), and the webhook sink sets it. Migration `0012_parked_error_kind.sql` adds `walle.parked.error_kind text` (`retryable` | `fatal` | `transform`) and `error_status smallint`. `ParkingStore::park`/`failed` carry them through a new `ErrorInfo { kind: ErrorKind, status: Option<u16> }` beside the message; the worker fills it at every call site that sets `last_error`. Rows written before the migration read as kind `unknown`. Conformance: `error_kind_and_status_round_trip`.
- `ParkedView { id, partition, offset, status, attempts, next_attempt_at, error_kind, error_status: Option<u16>, created_at, bytes, last_error: Option<String> /*full text; only with data:read*/, key: Option<String> /*hex; only with data:read*/, change: Option<serde_json::Value> /*payload v1; only with data:read*/ }`. Without `data:read`, `last_error`, `key` and `change` are absent (not null), and the response header `x-walle-redacted: last_error,key,change` is set. `TombstoneView` hides `key` the same way. Audit `params` hold ids, target and counts only.

- [ ] **Step 1: Write the failing conformance cases**: `get_returns_entry_of_pipeline_only` and `list_after_cursor`. Run memory and Pg (`cargo test -p walle-log-sql --test parking_postgres -- --ignored`). Expected: FAIL. Implement both stores. Expected: PASS.
- [ ] **Step 2: Move** the logic into `ops::dlq`. Run `cargo test -p walle dlq`. Expected: the existing CLI tests PASS unchanged.
- [ ] **Step 3: Write the failing route tests** `tests/dlq.rs`, with memory parking, memory audit and token principals for each role:
  - `viewer_lists_without_key_change_and_error_text` (sees `error_kind: retryable`, `error_status: 503`)
  - `data_read_sees_key_and_change`
  - `pagination_with_next_after`
  - `viewer_cannot_retry_403_and_denied_is_audited`
  - `operator_retry_ids_audited_ok`
  - `retry_on_exhausted_skip_returns_warning`
  - `discard_all_requires_confirm`
  - `skip_unknown_id_counts_zero`
  - `unknown_pipeline_404`
  - `audit_params_contain_no_payload` (the audit row's `params` lacks the change's column values)
- [ ] **Step 4: Implement** `routes/dlq.rs`, `ROUTES`, and regenerate `openapi.json`. Run `just ci`. Expected: PASS.
- [ ] **Step 5: Commit**: `feat(api): DLQ list, view, retry, skip and discard, shared with walle dlq`.

### Task 9: Backfill and schema endpoints, shared `ops::backfill`

**Files:**
- Create: `crates/api/src/ops/backfill.rs`, `crates/api/src/routes/{backfills,schemas}.rs`
- Modify: `crates/bin/walle/src/backfill.rs` (call `ops::backfill`), `crates/api/src/state.rs` (`backfills: Arc<dyn BackfillStore>`, `schemas: Arc<dyn SchemaRegistry>`)
- Test: `crates/api/tests/{backfills,schemas}.rs`; the existing CLI tests unchanged

**Interfaces:**
- Produces `walle_api::ops::backfill::plan_start(catalog: &Catalog, req: &StartRequest { source, tables: Vec<String>, filter: Option<String>, pipelines: Vec<String> }) -> Result<Vec<NewBackfill>, OpError>`, which carries exactly the CLI's current validation rules and messages, and `async fn start(store, Vec<NewBackfill>) -> Result<Vec<Backfill>, OpError>`.
- Routes:
  - `GET /api/v1/backfills?source&state` (repeatable `state`) → `[BackfillView]`
  - `GET /api/v1/backfills/{id}`
  - `POST /api/v1/backfills` → `201 [BackfillView]`
  - `POST /api/v1/backfills/{id}/cancel` → `BackfillView`; cancelling a terminal backfill → 409 with the store's refusal text
  - `GET /api/v1/sources/{source}/schemas?table=<ns.table>` → `[SchemaVersionView { namespace, table, version, columns: [{ name, type_name, nullable, primary_key }], registered_at }]`; match the fields to `TableSchema` and name the mapping in the DTO doc comment
- `BackfillView` mirrors `Backfill` (state, cursor omitted, rows, chunks, evicted, estimated_rows, error, timestamps RFC 3339). The `filter` text is shown to viewers (it is config-like). Audit `params` include the filter text.

- [ ] **Step 1: Move** the validation into `plan_start`. Run `cargo test -p walle backfill`. Expected: PASS unchanged.
- [ ] **Step 2: Write the failing route tests** (memory backfills from testkit, memory schemas):
  - `start_creates_one_per_table_201`
  - `start_rejects_unqualified_table_400`
  - `start_rejects_pipeline_of_other_source_400`
  - `viewer_cannot_start_403`
  - `cancel_running_ok_and_audited`
  - `cancel_completed_409`
  - `list_filters_source_and_state`
  - `schemas_history_for_table`
  - `schemas_unknown_source_404`
- [ ] **Step 3: Implement**, add to `ROUTES`, and regenerate `openapi.json`. Run `just ci`. Expected: PASS.
- [ ] **Step 4: Commit**: `feat(api): backfill list, start and cancel, and schema history`.

### Task 10: Pause and resume through `walle.pipeline_controls`

**Files:**
- Create:
  - `crates/core/src/control.rs`
  - `crates/log-sql/migrations/0013_pipeline_controls.sql`
  - `crates/log-sql/src/controls.rs`
  - `crates/testkit/src/{memory_controls,controls_conformance}.rs`
  - `crates/api/src/routes/controls.rs`
- Modify:
  - `crates/worker/src/{lib,partition.rs,partition/exactly_once.rs}` (pause gate)
  - `crates/bin/walle/src/{run,heartbeat}.rs` (watch, report observed)
  - `crates/api/src/status.rs` (`PauseView`)
- Test: the controls conformance suite (memory and `crates/log-sql/tests/controls_postgres.rs`, ignored), `crates/worker/tests/pause.rs`, `crates/api/tests/controls.rs`, e2e in `crates/bin/walle/tests/e2e.rs`

**Interfaces:**
- Migration: `walle.pipeline_controls (pipeline text PRIMARY KEY, paused boolean NOT NULL, reason text, changed_by text NOT NULL, changed_at timestamptz NOT NULL DEFAULT now())`.
- Produces `walle_core::control`:
  - `PipelineControl { pipeline, paused, reason: Option<String>, changed_by, changed_at: i64 }`
  - `trait ControlStore`:
    - `set_paused(&self, pipeline, paused, reason: Option<&str>, by: &str) -> Result<PipelineControl, ControlError>` (upsert plus `pg_notify('walle_control', pipeline)` in one transaction)
    - `get(&self, pipeline) -> Result<Option<PipelineControl>, ControlError>`
    - `all(&self) -> Result<Vec<PipelineControl>, ControlError>`
  - `struct PauseGate(tokio::sync::watch::Receiver<bool>)` with `is_paused()` and `async wait_resumed(&mut self, shutdown: &CancellationToken)`
  - `PauseGate::never()`, which is the default
- Produces `walle_log_sql::PgControls::watch(&self, pipelines: &[String], poll: Duration /*5 s*/, shutdown) -> ControlWatcher`. It holds one `PgListener` on `walle_control` and keeps a `watch::Sender<bool>` per pipeline. It re-reads `all()` on start, on every notification, on listener reconnect and every `poll`. `ControlWatcher::gate(&self, pipeline) -> PauseGate`; `observed(&self) -> BTreeMap<String, bool>` feeds `InstanceReport.paused`.
- Produces `Worker::with_pause(self, gate: PauseGate) -> Self`. A partition task checks `is_paused()` before each read, redelivery or due-parked step. When paused, it awaits `wait_resumed` (or shutdown) and holds no transaction open. An in-flight batch always completes and commits first. `exactly_once` checks only between sink transactions. While paused, readiness stays as it was.
- Routes (`PausePipeline` / `ResumePipeline`, through `mutate`): `POST /api/v1/pipelines/{pipeline}/pause {reason?: string ≤ 512}` and `…/resume {}`, both returning `PauseView { requested: bool, reason, changed_by, changed_at, observed: [{ instance, hostname, paused }] }`. `PipelineStatus.paused` and `state = Paused` (all observed paused) are filled from it.
- **What a long pause costs (revision 2, D19).** Ruling: walle never truncates the log (`walle-log-sql` has no retention or size limit), and `on_failure.limits` / `discard` apply to parked entries only. A paused worker parks nothing, so a pause neither stalls the reader nor grows the source's WAL, and nothing is purged. The cost of a long pause is unbounded log growth in the system DB, plus a backlog to drain on resume. `PauseView` therefore gains `backlog: { changes: u64 /*log lag*/, ingest_per_sec: Option<f64> /*the source's change rate*/ }` and `warnings: Vec<String>`. While paused, `warnings` always holds `"the log has no size limit: while paused it grows in the system DB by the source's change rate, and the backlog is delivered on resume"`. `PipelineStatus` shows the same `backlog` and `warnings`. Test `pause_response_reports_backlog_and_growth_warning`. The README section states it, together with the fact that `on_failure.limits` does not bound a paused pipeline.

- [ ] **Step 1: Write the controls conformance suite**: `set_and_get`, `set_is_idempotent_and_updates_changed_at`, `all_lists_every_pipeline`. Implement memory, migration and Pg. Run both. Expected: PASS.
- [ ] **Step 2: Write the failing Pg watcher tests** (`controls_postgres.rs`, ignored):
  - `notify_reaches_gate_within_one_second`
  - `missed_notify_applies_by_poll` (`UPDATE` the row directly, with no NOTIFY → applied within poll + 1 s, poll set to 500 ms)
  - `listener_reconnect_rereads` (`pg_terminate_backend` the listener's pid → a later change is still applied)
  - `paused_before_start_starts_paused`
- [ ] **Step 3: Implement** `PgControls::watch`. Run. Expected: PASS.
- [ ] **Step 4: Write the failing worker tests** `crates/worker/tests/pause.rs` (memory log, recording sink with an adjustable delay):
  - `pause_applies_after_inflight_batch` (pause while the sink is inside `deliver` → that batch commits, no new batch starts)
  - `paused_worker_delivers_nothing_and_stays_ready`
  - `resume_delivers_backlog_in_order_once`
  - `pause_holds_redelivery_of_due_parked`
  - `exactly_once_pauses_between_transactions` (memory txn sink from testkit)
  - `shutdown_while_paused_exits`
- [ ] **Step 5: Implement** the gate in `partition.rs` and `exactly_once.rs`. Run `cargo test -p walle-worker`. Expected: PASS, including every existing worker test.
- [ ] **Step 6: Wire** the binary: `run.rs` starts one `ControlWatcher` when workers run and passes `gate(pipeline)` to each worker; the heartbeat reports `observed()`. Write `crates/api/tests/controls.rs`:
  - `operator_pauses_and_resume_audited`
  - `viewer_pause_403`
  - `pause_unknown_pipeline_404`
  - `status_shows_requested_and_observed`
  - `reason_over_512_is_400`
- [ ] **Step 7: Write the e2e test** `e2e_pause_resume_delivers_backlog_once` (ignored, needs Docker): source and webhook pipeline with the API on; insert 100 rows → 100 delivered; `POST pause`; within 5 s `GET` shows `state: paused`; insert 1,000 rows → 0 delivered for 3 s while `lag.changes` reaches 1,000 and the slot keeps advancing (`slot.lag_bytes` stays under the pre-pause bound); `POST resume` → exactly 1,000 more delivered, per-key order kept, no duplicates.
- [ ] **Step 8: Run** `just ci`, `cargo test -p walle --test e2e e2e_pause -- --ignored`, and `cargo test -p walle-log-sql --test controls_postgres -- --ignored`. Expected: PASS. Regenerate `openapi.json`.
- [ ] **Step 9: Commit**: `feat: pause and resume pipelines through a system-DB control channel`.

### Task 11: Live tail over SSE

**Files:**
- Create: `crates/api/src/tail.rs`, `crates/api/src/routes/tail.rs`
- Modify:
  - root and api `Cargo.toml` (`tokio-stream = { version = "0.1.19", features = ["sync"] }`)
  - `crates/worker/src/lib.rs` (make `schemas::SchemaCache` public as `walle_worker::SchemaCache` if it is not)
  - `crates/api/src/{state,config}.rs` (`TailConfig { max_streams: 8, max_duration: 1h, buffer: 1024 }`)
- Test: unit tests in `tail.rs`; `crates/api/tests/tail.rs`; e2e `e2e_tail_streams_transformed_changes`

**Interfaces:**
- Produces `walle_api::tail::TailHub`:
  - `new(log: Arc<dyn LogStore>, schemas: Arc<SchemaCache>, buffer: usize)`
  - `subscribe(&self) -> broadcast::Receiver<Arc<LogEntry>>`. The first subscriber starts one reader task per partition, beginning at `end(p)`, using `read` + `wait_for` (timeout 1 s). The task stops 30 s after the last receiver drops.
  - `active_streams() -> usize`, with a counter `walle.api.tail.streams` (up-down)
- Produces `GET /api/v1/pipelines/{pipeline}/tail?table=<ns.table>&op=<op>&limit=<n ≤ 10000>` (`Tail`; not through `mutate`, but each stream open and close is logged at info with principal and pipeline). For each received entry it:
  1. skips other sources' changes
  2. resolves the schema
  3. runs the pipeline's `Transform` exactly as the worker does (selection, filter, columns; a dropped change is not sent)
  4. applies the `table`/`op` query filters
  5. sends `Event::default().event("change").id(format!("{p}-{offset}")).json_data(ChangeV1(&change))`

  A `broadcast` `Lagged(n)` → `event: lagged`, `data: {"dropped": n}`. Keep-alive every 15 s. The stream closes at `limit` or `max_duration` (final `event: end`). Beyond `max_streams` → 429. No 30 s request timeout on this route (Task 1's route-level timeout excludes it).

- [ ] **Step 1: Write the failing hub tests** (memory log; append from the test):
  - `tail_starts_at_end_not_beginning`
  - `two_subscribers_share_one_reader` (a read counter on a log wrapper: equal with 1 or 2 subscribers)
  - `reader_stops_after_last_unsubscribe` (paused clock, 30 s)
  - `slow_client_gets_lagged_event_bounded_memory` (buffer 16; append 10,000 entries without polling the receiver → the first recv is `Lagged(n)` with `n > 0`, and the channel never holds more than 16)
- [ ] **Step 2: Run** `cargo test -p walle-api tail`. Expected: FAIL. **Implement** `tail.rs`. Expected: PASS.
- [ ] **Step 3: Write the failing route tests** (`tests/tail.rs`, reading the SSE body with `reqwest` `bytes_stream` on a bound server):
  - `tail_requires_data_read` (viewer without it → 403; admin without it → 403)
  - `tail_applies_pipeline_filter_and_columns` (a pipeline with `filter: "row.status == 'paid'"` and a column exclusion → only paid rows, without the excluded column)
  - `tail_query_filters_table_and_op`
  - `tail_limit_closes_with_end_event`
  - `tail_max_streams_429`
  - `tail_keepalive_comment` (paused clock 15 s)
  - `tail_skips_other_sources`
- [ ] **Step 4: Implement** `routes/tail.rs`, `ROUTES`, and regenerate `openapi.json` (the SSE response documented as `text/event-stream` with the `change`, `lagged` and `end` event schemas described in the operation's description).
- [ ] **Step 5: Write the e2e test** `e2e_tail_streams_transformed_changes` (ignored): API on with a token with `data:read`; open the tail; insert 10 rows, 5 matching the filter → exactly 5 `change` events within 5 s, in commit order per key.
- [ ] **Step 6: Run** `just ci`, `just deny`, `cargo test -p walle --test e2e e2e_tail -- --ignored`. Expected: PASS.
- [ ] **Step 7: Commit**: `feat(api): live tail of a pipeline's transformed changes over SSE`.

### Task 12: CORS and optional in-process TLS

**Files:**
- Modify:
  - `crates/api/src/{config,server,guard}.rs`
  - root and api `Cargo.toml` (`axum-server = { version = "0.9.2", default-features = false, features = ["tls-rustls-no-provider"] }`)
- Test: unit tests in `server.rs`; `crates/api/tests/tls.rs`

**Interfaces:**
- Produces `CorsConfig { allowed_origins: Vec<http::HeaderValue> }` (default empty, meaning no CORS layer). Validation refuses `*` and origins with a path. When the list is non-empty: `CorsLayer` with exactly those origins, methods GET/POST, headers `authorization` and `content-type`, no credentials, max age 10 min. `guard.rs` uses the same list (Task 2).
- Produces `TlsConfig { cert_file: PathBuf, key_file: PathBuf }`. When set, `serve` uses `axum_server::from_tcp_rustls(listener, RustlsConfig::from_pem_file(..))`, installing the aws-lc-rs provider as the process default if none is installed, with the same graceful stop (`axum_server::Handle::graceful_shutdown(Some(10 s))`). A missing or invalid file fails at bind with the path in the message. The certificate is not reloaded.

- [ ] **Step 1: Write the failing tests**:
  - `cors_off_by_default` (preflight → no `access-control-allow-origin`)
  - `cors_allows_listed_origin_only`
  - `cors_star_is_refused`
  - `tls_serves_https` (a self-signed cert generated at test time with `rcgen` as a dev-dependency, so no committed cert can expire; check rcgen's maintenance and license with `just deny` and add it to the decisions record; `reqwest` with `add_root_certificate` → `GET /api/v1/me` 200)
  - `tls_bad_key_path_names_path`
- [ ] **Step 2: Run** `cargo test -p walle-api cors tls`. Expected: FAIL. **Implement.** Expected: PASS.
- [ ] **Step 3: Run** `just ci`, `just deny`, `just licenses`. Expected: PASS, with no new license.
- [ ] **Step 4: Commit**: `feat(api): opt-in CORS and in-process TLS`.

### Task 13: Docs, example, compose, HANDOFF, final verification

**Files:**
- Modify:
  - `README.md` (new "Management API" section: enabling, auth methods with `walle token create`, proxy example, roles and `data:read`, endpoints table, pause semantics and upgrade order, tail limits, audit and retention, rate limits, CORS and TLS, OpenAPI file and `just openapi`; "Known limitations": per-instance config drift, no tail resume, pause ignored by pre-8a workers)
  - `examples/walle.yaml` (commented `api` section)
  - `deploy/compose/` (walle service exposes `8464`, `api.listen: 0.0.0.0:8464` with one token from an env var; `smoke.sh` calls `GET /api/v1/pipelines` with the token)
  - `Dockerfile` (`EXPOSE 9464 8464`)
  - `HANDOFF.md` (new "Management API (plan 8a, 2026-12-01)" section: design, decisions, measured numbers, 8b notes from D11)
  - `.github/workflows/ci.yml` (nothing if `openapi_json_is_current` runs under `just test`; confirm it and say so in the task report)
- Test: the full verification below

- [ ] **Step 1: Write the docs** above. Every config key in the README exists in `ApiConfig` (checked by `readme_api_keys_exist`, a test in `crates/api/src/config.rs` that parses the README's fenced `api:` example into `ApiConfig`).
- [ ] **Step 2: Run the full verification:**
  - `just ci` (twice)
  - `cargo test --workspace -- --ignored` on `WALLE_TEST_PG=17`, `15` and `19`
  - `just deny`
  - `just licenses`
  - `just docker && just docker-smoke`
  - `just compose-smoke`
  - `just lint-actions`

  Expected: all pass. Record the counts and wall times in HANDOFF the way plan 7 did.
- [ ] **Step 3: Security self-check** (record it in the task report): grep every response DTO for fields sourced from sink config or connection strings (there must be none outside `redact_url`); `cargo test -p walle-api secrets` passes; `x-walle-redacted` is present for viewer DLQ reads.
- [ ] **Step 4: Commit**: `docs: management API (plan 8a)`.
