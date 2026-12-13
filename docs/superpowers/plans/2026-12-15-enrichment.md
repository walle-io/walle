# walle SQL Enrichment (plan 16b) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a pipeline can attach rows from a read-only SQL query to each change. walle runs one query per batch,
never caches source data, and never writes to the database.

**Architecture:**
- A new `Enricher` trait in `walle-core`: one batched lookup per enrichment per batch. It is implemented for Postgres
  in `walle-source-postgres`, with an in-memory version in `walle-testkit`.
- The transform runner is split at the point where enrichment goes (T5):
  1. selection and `filter`;
  2. then the worker runs each enrichment once for the batch's surviving changes;
  3. then the out-free route, the column rule, `drop_if`, `explode` and the `out` route.
- Results ride on the change, never stored, as `Change::enriched`. They are serialized in payload v1 as a top-level
  `enriched` object, and readable in CEL as the variable `enriched`.
- A failed query is handled through the worker's existing retryable-failure paths for each delivery guarantee.

**Tech Stack:** the existing workspace (Rust 1.100, sqlx 0.9.1 via etl's connection options, as backfill chunks
use). No new dependency.

**Spec:** [`2026-12-14-transforms-decisions.md`](2026-12-14-transforms-decisions.md): E1–E5, T4, T5 and T7, plus the
"(16b)" notes this plan adds to E2 and E3 (Task 1, Step 5). Read it first, then plan 16a's execution record in the
same file.

Code to read:
- `crates/transform/src/{lib,cel,columns}.rs`: `Runner::apply`, `Cel`, `Resolver`, the variables list,
  `route_reads_out`.
- `crates/worker/src/partition.rs`: `prepare`, `plan_retry`, `transform_one`, `slot`, `unit`.
- `crates/worker/src/partition/exactly_once.rs`: `eos_log_path`, `eos_transform_retry`.
- `crates/core/src/{change,payload,sink}.rs`.
- `crates/sources/postgres/src/backfill/chunk.rs`: `connect_source`, session settings, `quote_ident`.
- `crates/bin/walle/src/{config,run,describe,check}.rs`.
- `crates/api/src/catalog.rs`.

## Global Constraints

- **Read-only, always.**
  - Every enrichment query runs in `BEGIN READ ONLY` with `SET LOCAL statement_timeout = <timeout>`, on its own pool,
    with `application_name = 'walle_enrich'`.
  - walle never issues DDL or DML on an enrichment connection.
  - A query that tries to write fails, and fails the batch as a query error (it never commits).
- **No cache of source data (E1).** Nothing returned by a query outlives the batch it was fetched for.
- **YAML:** `pipelines[].enrich[]` with these fields:
  - `name` (required, unique in the pipeline, a CEL identifier);
  - `tables` (schema-qualified globs, required, non-empty);
  - `query` (required);
  - `key` (required: the result column that matches);
  - `join_on` (required: a CEL expression on the change as read);
  - `required` (default `false`);
  - `dsn` (optional; default the pipeline's source `connection`);
  - `timeout` (humantime, default `5s`, 1ms to 60s);
  - `max_connections` (default 4, 1 to 64).
- **The query contract:**
  - The query takes exactly one parameter, `$1`. walle binds it as `text[]` holding the batch's distinct join values in
    their canonical text (`walle_transform` `shape::canonical_text`). The user casts it, e.g. `id = ANY($1::int8[])`.
  - walle wraps the query as
    `SELECT (q.<key>)::text, to_jsonb(q) FROM (<query>) AS q`, with `<key>` quoted by `quote_ident`.
  - A row matches the changes whose join value's canonical text equals that text.
  - Join values must be Int, Text, Uuid, Decimal or Bool. Any other type fails that change with
    `stage enrich: join_on returned <type>; use int, text, uuid, decimal or bool`.
  - A null join value means no lookup and `null` in `enriched`.
- **Wire format:**
  - Payload v1 gains an `enriched` field: an object from enrichment name to the row's JSON object, or `null`. It is
    serialized immediately after `after`, and only when the change has an `enriched` map.
  - A change of a pipeline with no enrichment, or of a table no enrichment matches, has byte-identical payload v1.
  - Several rows with one key: the first in result order wins, and a WARN at most once a minute names the enrichment.
- **CEL:**
  - The variable `enriched` (a map of name to map or null) is readable in `compute`, `drop_if`, `explode`, every
    `route` expression and `out.enriched`.
  - It is a compile error in `filter` and in `join_on` ("`enriched` is not available in filter or join_on").
- **Names:**
  - stage `enrich`;
  - metrics `walle.enrich.duration` (histogram, seconds, `LATENCY_BOUNDARIES`), `walle.enrich.keys` (counter),
    `walle.enrich.rows` (counter, rows matched) and `walle.enrich.errors` (counter, label `kind` = `timeout` |
    `query` | `connect`). All with labels `pipeline` and `enrichment`.
- **Failure semantics (E5):**
  - A query error, a timeout or a connection error fails every change of the batch that needed that enrichment, as a
    **retryable delivery failure**:
    - `at_least_once`: parked `Retrying` behind its key, with `walle.retries`/`walle.parked` as for a sink failure;
      `last_error` is `enrich <name>: <message>`.
    - `exactly_once`: nothing is written or committed for the batch; it is retried after the pipeline's retry
      backoff.
    - `at_most_once`: tombstoned `transform_failed`.
  - Changes that needed no failing enrichment are delivered normally (`at_least_once` and `at_most_once`).
  - `required: true` with no matching row fails that change under `on_transform_error`, stage `enrich`, message
    `enrich <name>: no row for key <canonical text>`.
- **At start:**
  - Each enrichment is checked at load with `PREPARE`/describe of the wrapped query on its pool. A syntax error, a
    missing table or column, a `key` the result lacks, or a parameter count other than 1 fails startup and
    `walle check`, naming `pipelines[i].enrich[j]`.
  - Shown-as-written rules apply. `query`, `join_on` and `dsn` are shown with `${NAME}` intact. `dsn` is ALWAYS
    shown as `<redacted>` in describe, the catalog, errors and `Debug`, like the source `connection`.
- **Latency.** A pipeline without `enrich` gains no per-change cost and no per-batch call. A change whose table no
  enrichment matches costs no clone.
- **Housekeeping:**
  - No change to `.github/workflows/*`, `deny.toml`, `about.toml` or `.gitleaks.toml`.
  - Never weaken or delete an existing assertion.
  - New Docker tests go only in `crates/sources/postgres/tests/` (the CI `crates` group), never in the `walle`
    crate.
  - Test data must not look like secrets (no high-entropy literals).
  - Build with `-p`. Run `just ci` once per task. Keep `target/` under ~12 GB. Remove the containers you start.
  - Conventional commits ending in `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.
  - Docs make no performance claims; they say enrichment adds one query round trip per batch.

## Review Focus

1. **A query that attempts a write.** Examples are a CTE with `DELETE`, a function that inserts, or `SELECT nextval(...)`.
   It must fail with Postgres' read-only error and leave the database unchanged. Pinned in Task 2 by asserting row
   counts and the sequence value afterwards.
2. **The source going away mid-run** (connection reset, or a timeout from `pg_sleep`).
   - `at_least_once`: only the changes that needed the enrichment are parked retrying, other keys flow, and
     redelivery succeeds once the database is back.
   - `exactly_once`: no commit happens, and K does not move.
   - Pinned in Tasks 3 and 4.
3. **Join values that look alike but aren't.**
   - `1` vs `1.0` vs `"1"`; uuid case; a Decimal with a different scale.
   - Pin the canonical-text rule, so matching is exact text equality and never "fuzzy".
   - A null join value gets no lookup.
   - A delete reads `before` (T7); a key-only `before` still joins on a key column.
   - Pinned in Tasks 2 and 3.
4. **Duplicate keys in the result, and an empty result.**
   - Duplicates: the first row wins and a WARN is logged.
   - Empty: all `null`, or `required` failures.
   - Pinned in Task 2.
5. **The DSN of an enrichment, including a replica DSN with a password, must never be printed.** Pinned in Task 5.

---

### Task 1: The `Enricher` contract, config, and `enriched` on the wire

**Files:**
- Create: `crates/core/src/enrich.rs`: the trait and types. Re-export them from `lib.rs`.
- Modify: `crates/core/src/change.rs`: `pub enriched: Option<Arc<Enriched>>`, `#[serde(skip)]`, default `None`.
- Modify: `crates/core/src/payload.rs`: serialize `enriched`.
- Modify: `crates/transform/src/config.rs`: `EnrichConfig` (the YAML fields above, with `///` docs) and
  `TransformConfig.enrich: Vec<EnrichConfig>`.
- Modify: every `Change { .. }` literal the compiler flags, adding `enriched: None`.
- Modify: `docs/superpowers/plans/2026-12-14-transforms-decisions.md`: the (16b) notes (Step 5).

**Interfaces:**
- Produces:
  - `pub type Enriched = BTreeMap<String, Option<serde_json::Value>>`: name to row object or null.
  - `#[async_trait] pub trait Enricher: Send + Sync { async fn lookup(&self, name: &str, keys: &[String]) -> Result<HashMap<String, serde_json::Value>, EnrichError>; }`.
    It returns the matched rows keyed by the key column's text, first row per key.
  - `pub struct EnrichError { pub kind: EnrichErrorKind, pub message: String }`, with
    `EnrichErrorKind::{Timeout, Query, Connect}` and `as_str` = `timeout` | `query` | `connect`.

- [ ] **Step 1: Write the failing tests.**
  - `payload.rs` `payload_v1_enriched_only_when_present`:
    - `enriched: None` gives the exact existing golden bytes.
    - `Some({"customer": Some({"name":"Acme"}), "plan": None})` adds `"enriched":{"customer":{"name":"Acme"},"plan":null}` immediately after `after`.
  - `change.rs` `enriched_is_not_serialized`: a serde round trip drops it.
  - `config.rs` `enrich_config_defaults_and_limits`:
    - Defaults: `timeout` 5s, `max_connections` 4, `required` false.
    - `timeout: 0s` or `61s` gives a compile error naming `enrich[0].timeout`.
    - `max_connections: 0` is an error.
    - An empty `tables` is an error.
    - Two enrichments with one `name` give "duplicate enrichment name".
    - A `name` that isn't a CEL identifier is an error.
- [ ] **Step 2: Run** `cargo test -p walle-core -p walle-transform` and expect FAIL.
- [ ] **Step 3: Implement** the types, the field, the payload serialization and the config with its validation (in
  `Transform::compile`, as `CompileError`s with `enrich[i].<field>` paths).
- [ ] **Step 4: Run** `just ci` and expect PASS, with no existing golden changed.
- [ ] **Step 5: Add the (16b) notes to the decisions file.** Under E2: the `$1::<type>[]` text-array contract, the
  `to_jsonb` wrapping, exact canonical-text matching, the allowed join types, and first-row-wins. Under E3: one pool
  per distinct DSN per process, sized by the largest `max_connections`, and `application_name` `walle_enrich`. Add a
  new E6: the CEL variable `enriched`, and the payload field.
- [ ] **Step 6: Commit** `feat(core): enricher contract, enrich config and the enriched payload field (plan 16b)`.

### Task 2: The Postgres enricher

**Files:**
- Create: `crates/sources/postgres/src/enrich.rs`: `PgEnricher`.
- Modify: `crates/sources/postgres/src/lib.rs`: export it.
- Test: `crates/sources/postgres/tests/enrich.rs` (Docker, `#[ignore]` like its siblings, on `walle-testkit`'s
  Postgres).

**Interfaces:**
- Produces:
  - `PgEnricher::connect(specs: Vec<EnrichSpec>) -> Result<PgEnricher, EnrichStartError>`.
    `EnrichSpec { name, query, key, dsn: String, timeout: Duration, max_connections: u32 }`. It builds one pool per
    distinct DSN, using etl's connection options as `connect_source` does, with `application_name` `walle_enrich`
    and the same session settings. It then prepares every wrapped query.
  - `impl Enricher for PgEnricher`.
- Each lookup: acquire, `BEGIN READ ONLY`, `SET LOCAL statement_timeout`, execute the prepared wrapped query with
  `$1 = keys` as `text[]`, `COMMIT`. Map errors to `EnrichErrorKind`: `57014` (query_canceled) is `Timeout`; a pool
  or IO error is `Connect`; anything else is `Query`.

- [ ] **Step 1: Write the failing tests** (Docker). The fixture table is `customers(id int8 primary key, name text,
  plan text)` with rows 1, 2, 3.
  - `lookup_returns_rows_by_key_text`: keys `["1","3","9"]` give 2 entries, `"1"` and `"3"`, each the row's
    `to_jsonb` object.
  - `start_fails_on_bad_query`:
    - A missing column gives `EnrichStartError` naming the enrichment and Postgres' message.
    - A `key` the result lacks gives "result has no column <key>".
    - A query with `$2` gives "takes exactly one parameter, $1".
  - `writes_are_refused` (Review Focus 1). Each query fails with `Query` kind and a message containing "read-only":
    - `WITH d AS (DELETE FROM customers RETURNING id) SELECT * FROM customers WHERE id::text = ANY($1)`;
    - a SQL function that inserts;
    - `SELECT nextval('s') AS id, ... WHERE ... ANY($1)`.
    Afterwards the row count is unchanged and `currval`/`last_value` is unchanged.
  - `timeout_maps_to_timeout`: a query with `pg_sleep(1)` and `timeout: 50ms` gives `Timeout`, and the next lookup
    on the pool works.
  - `duplicate_keys_first_wins_and_warns`: a query returning two rows for key 1 gives the first row, and one WARN is
    captured.
  - `canonical_text_matching` (Review Focus 3). A uuid key table queried with an uppercase-free canonical uuid
    matches. Int `1` keyed `"1"` matches; `"1.0"` does not.
  - `connect_failure_is_connect`: an unreachable DSN gives `EnrichStartError` at start. A pool whose database is
    stopped after start gives `Connect` on lookup, and a later lookup recovers once it is back. Restart the
    container, or `pg_terminate_backend` the walle_enrich backends.
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres --test enrich -- --ignored` and expect FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the same command and expect PASS, then run `just ci`. Record the test time in the report.
- [ ] **Step 5: Commit** `feat(postgres): read-only batched enricher (plan 16b)`.

### Task 3: The runner split and the worker's enrichment step (at-least-once and at-most-once)

**Files:**
- Modify: `crates/transform/src/lib.rs`, `cel.rs`:
  - `Runner::select_and_filter(&mut self, change: &Change) -> Option<Verdict>`: `Some` means filtered or failed;
    `None` means continue.
  - `Runner::finish(&mut self, change: Change) -> Verdict`: the out-free route, the column rule, `drop_if`,
    `explode` and the `out` route.
  - `Runner::apply` stays: `select_and_filter`, then `finish`.
  - `Transform::enrichments()` returns the compiled list: name, table globs, and the `join_on` program.
  - `Runner::join_value(&self, i: usize, change: &Change) -> Result<Option<String>, TransformError>`.
  - The CEL variable `enriched` follows the CEL constraint.
- Modify: `crates/worker/src/partition.rs`:
  - `WorkerConfig` gains `enricher: Option<Arc<dyn Enricher>>`.
  - `prepare` and `plan_retry` run `select_and_filter` for every wanted change.
  - Then, per enrichment, the batch's distinct join values of the changes it matches are passed to one `lookup`, and
    each change's `enriched` is set.
  - Then `finish`.
  - A lookup error turns every change that needed it into a retryable failure (Global Constraints, E5) without a
    sink call.
- Modify: `crates/worker/src/recorder.rs`: the `walle.enrich.*` metrics, and `STAGES` gains `Enrich`.
- Modify: `crates/telemetry/src/instruments.rs`: the instruments.
- Modify: `crates/testkit/src/`: `MemoryEnricher` (a scripted map plus injectable errors, and a call log).
- Test: `crates/worker/tests/enrich.rs` (in-memory, no Docker).

- [ ] **Step 1: Write the failing tests** (in-memory log, sink and enricher):
  - `enriches_once_per_batch`: 5 orders with customer_ids 1, 1, 2, null and 9. The enricher is called once with
    `["1","2","9"]`, in first-seen order. The payloads carry `enriched.customer`: Acme, Acme, Beta, null, null.
  - `filter_runs_before_enrich`: changes that `filter` drops are not looked up.
  - `required_missing_fails_change`: with `required: true`, key 9 is dead-parked (`at_least_once`, `on_transform_error:
    dead`), with stage `enrich` and the exact message. The other changes are delivered.
  - `lookup_error_parks_only_needing_changes` (Review Focus 2, `at_least_once`):
    - The enricher errors once on a batch that holds orders (which need it) and users (which don't).
    - Orders are parked `Retrying` with `last_error` `enrich customer: ...`; users are delivered.
    - On redelivery the enricher works and the orders deliver.
    - `walle.enrich.errors{kind}` is 1.
  - `lookup_error_at_most_once_tombstones`: orders are tombstoned `transform_failed`.
  - `delete_joins_on_before`: a delete's `join_on: "after.customer_id"` gives no value, so null. A `join_on` of
    `has(after.customer_id) ? after.customer_id : before.customer_id` under a full replica identity joins.
  - `enriched_in_cel`:
    - `compute: {tier: "enriched.customer.plan"}` and a route `out.enriched.customer.name` work.
    - `filter: "enriched.customer != null"` gives the compile error from the constraints.
  - `no_enrich_no_cost`: a pipeline without `enrich` never calls the enricher, and the payload bytes equal plan 16a's.
  - `retry_path_re_enriches`: a parked change is looked up again at redelivery (E5: fresh data).
- [ ] **Step 2: Run** `cargo test -p walle-worker --test enrich` and expect FAIL.
- [ ] **Step 3: Implement.**
  - The failure path reuses the existing `Attempt::Failed(SinkError::retryable(..))` handling, so parking, retry
    counts and backoff are exactly a sink failure's.
  - An enrichment that matches no change in the batch makes no call.
- [ ] **Step 4: Run** `cargo test -p walle-worker` and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(worker): enrich each batch with one query per enrichment (plan 16b)`.

### Task 4: Enrichment under exactly-once

**Files:**
- Modify: `crates/worker/src/partition/exactly_once.rs` and `partition.rs`.
  - Under `exactly_once` a lookup error makes the whole write `Retry`: nothing is written or committed, K stays, and
    the batch is retried after the retry backoff.
  - Enrichment runs once per write, before the 16a lazy transform. Lookups for changes past the R10 cut are allowed,
    and they are re-done at the next write.
- Test: `crates/worker/tests/exactly_once.rs`.

- [ ] **Step 1: Write the failing tests:**
  - `eos_enrich_error_retries_without_commit` (Review Focus 2): the first lookup fails and the second works. No
    transaction is written for the failed attempt, and the committed `SinkCommit.next` is past the batch only after
    the success. The delivered payloads carry `enriched`.
  - `eos_retry_path_enriches`: a parked entry redelivered on the retry path is enriched.
  - `eos_required_missing_dead_parks`: a missing required row parks the input dead once, and the rest commit.
- [ ] **Step 2: Run** `cargo test -p walle-worker exactly_once` and expect FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p walle-worker` and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(worker): enrichment under exactly-once (plan 16b)`.

### Task 5: Wiring, check, describe, catalog, docs

**Files:**
- Modify: `crates/bin/walle/src/config.rs`.
  - `PipelineConfig.enrich: Vec<EnrichConfig>`.
  - Validation: `dsn` must be a `postgres://` or `postgresql://` URL.
  - `Written`/`shown_message` cover `enrich[i].query`, `join_on` and `dsn`.
  - `Debug` redacts `dsn`.
- Modify: `crates/bin/walle/src/run.rs`. For every worker of a pipeline with `enrich`, build one shared `PgEnricher`
  per process, with specs whose `dsn` defaults to the source's `connection`, and pass it in `WorkerConfig`. A start
  failure stops startup with the enrichment's path.
- Modify: `crates/bin/walle/src/check.rs`. `walle check` prepares each enrichment when the database is reachable,
  and reports an Error finding on failure (or a Warn finding "cannot reach the enrichment database" when it is
  unreachable).
- Modify: `crates/bin/walle/src/describe.rs`, `crates/api/src/catalog.rs`. Show enrichments as written, with `dsn`
  as `<redacted>`.
- Modify: docs.
  - In `site/src/content/docs/concepts/routing.md`, an "Enrichment" section after "Transforms":
    - an example;
    - the query contract (`$1::<type>[]`, the `key`, the `to_jsonb` shape);
    - the allowed join types, null handling and deletes;
    - `required`;
    - the failure behaviour per guarantee;
    - read-only enforcement, and that each batch adds one query round trip;
    - `dsn` for replicas;
    - redelivery fetching fresh data (T4's exception);
    - no cache (E1).
  - In the monitoring page: the `walle.enrich.*` metrics.
  - In the Kafka/NATS/webhook pages: one line for the `enriched` payload field.
  - In `README.md`: extend the 16a sentence with enrichment.
  - Regenerate the reference with `just docs-ref`.
- Modify: `docs/superpowers/plans/2026-12-14-transforms-decisions.md`: the status line and a "Plan 16b execution
  record" stub.
- Tests:
  - `config.rs` `parses_enrich`: every field, with `${DB_PASS}` in the `dsn`.
  - `describe.rs` and `catalog.rs` `enrich_dsn_redacted` (Review Focus 5): no part of the password or host is shown,
    and `<redacted>` appears.
  - `config.rs` `enrich_errors_shown_as_written`: an interpolated value in `query` never appears in a compile or start
    error.
  - `run.rs` `enricher_shared_per_process`: two pipelines on one source share one pool (this can be a unit test on the
    spec grouping function).
- [ ] **Step 1: Write the failing tests.**
- [ ] **Step 2: Run** `cargo test -p walle -p walle-api` (unit tests) and expect FAIL.
- [ ] **Step 3: Implement, then write the docs.**
- [ ] **Step 4: Run** `just ci` and `just docs-check` and expect PASS.
- [ ] **Step 5: Commit** `feat: wire SQL enrichment into walle.yaml, check, describe and docs (plan 16b)`.
