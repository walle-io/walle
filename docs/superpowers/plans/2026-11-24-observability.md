# walle Observability (3b) Implementation Plan — OTEL metrics + traces, payload v1, schema history

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** walle exports OpenTelemetry metrics and sampled traces (OTLP, plus an optional Prometheus scrape endpoint), every change carries a real per-table `schema_version` whose column names reach the sink (webhook rows become objects keyed by column name), and `DROP`/`RENAME COLUMN` no longer break a restart while pre-DDL changes are unacknowledged — all without writing anything to the source DB. The plan ends with a measured per-stage latency baseline that drives the follow-up latency plan (3c).

**Architecture:**
- **Schema registry.** A new `SchemaRegistry` trait in `walle-core` (Postgres impl in `walle-log-sql`, in-memory impl + conformance suite in `walle-testkit`) stores immutable, numbered table schemas (`version` 1, 2, … per source+namespace+table) in walle's system DB. The reader registers the schema of every change from etl's `ReplicatedTableSchema` — which etl builds from pgoutput `RELATION` messages masked against the stored schema — *before* emitting, so a durable change always has a resolvable version. The log keeps only `schema_version`; workers resolve it (cached, versions never change) and hand sinks changes with their schema attached.
- **Schema history without the source DB.** etl rejects a `RELATION` naming a column its stored schema lacks, but accepts one naming a *subset* (that is how column lists work). So on every start the reader seeds etl with a **union schema** per table: the current catalog columns plus every column of the registered versions that the stream may still replay (from the version in effect at the slot's `confirmed_flush_lsn` onward). Pre-DDL `RELATION`s then mask to the old column set, post-DDL ones to the new set, and each change decodes — and is registered — with the columns it was written under. Live DDL that adds or renames a column still fails the etl pipeline (`CorruptedTableSchema`); the reader now re-seeds and restarts the pipeline *in-process* instead of exiting.
- **Telemetry.** A new `walle-telemetry` crate owns the config, the providers (OTLP gRPC/HTTP exporters, Prometheus exporter served over HTTP), the instrument definitions (one struct per component, built from an injected `Meter`, so tests capture metrics without globals), a `MeteredLog` decorator for append/commit latency, and test helpers. A sampler task in the binary records gauges that need queries (slot lag, log lag, parked depth). Traces use `tracing` + `tracing-opentelemetry`: a sampled reader batch span, `log.append` child spans, and a worker deliver span parented/linked through a W3C `traceparent` carried on sampled changes; the webhook forwards it as a header.

**Tech Stack:** existing workspace; `opentelemetry` / `opentelemetry_sdk` / `opentelemetry-otlp` / `opentelemetry-prometheus` 0.33.1, `tracing-opentelemetry` 0.34.0 (depends on opentelemetry ^0.33), `prometheus` 0.14.0, `axum` 0.8.9 (already in the lock via etl). No new infra; telemetry is off unless configured.

**Spec:** the 3b task brief from the coordinating session (scope items 1–3; item 4 = baseline measurement here, optimisation in plan 3c) and `HANDOFF.md` — "Observability/UI", "Canonical envelope", "Decisions round 3 (schema tracking: derive from RELATION messages)", "Bench v0", "Spike known limitations". Prior records: `docs/superpowers/plans/2026-11-22-spike-decisions.md` (C1 residual: DROP/RENAME vs. restart), `docs/superpowers/plans/2026-11-23-reliability-decisions.md`.

## Global Constraints

- **Zero source-DB footprint:** walle never creates tables, triggers, schemas, functions or event triggers in the source DB; etl source migrations stay disabled. All schema history lives in the system DB. Source queries are read-only (`pg_catalog`, `pg_replication_slots`, `pg_stat_replication`, `pg_current_wal_lsn()`).
- **Ack only after durable append**, now also: a change's schema version is committed in the system DB **before** the emit that carries it (worker resolution can never miss for a durable change written by this version of walle).
- **Per-key order** and **no silent loss** (delivered, parked, or tombstoned) are unchanged; telemetry must never block, slow or fail the data path: exporter errors are logged (rate-limited), never propagated.
- **Telemetry off by default:** no `telemetry:` section → no exporter, no listener, no-op meter and tracer. Trace sampling default ratio `0.0`.
- Metric names, units and attributes are exactly those in Task 6's table (they are a public contract, documented in the README). Durations are seconds (`s`, f64), sizes bytes (`By`). Latency histogram boundaries (s): `[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.5, 0.75, 1, 2.5, 5, 10, 30]`.
- Attribute cardinality: `partition` appears **only** on `walle.log.lag`; `table` only on `walle.schema.registrations`.
- `schema_version` numbering: per `(source_id, namespace, table)`, starting at 1, assigned on first sight of a distinct column set; `0` means "unknown" (changes written before this plan).
- Webhook/stdout payload v1 (breaking, pre-1.0, no compat flag): rows are JSON objects keyed by column name in column order, values keep the tagged `{"t","v"}` form.
- Repo conventions unchanged: `just ci` (fmt --check, clippy `-D warnings` on all targets, `cargo test --workspace`), toolchain 1.100.0, MSRV 1.95, edition 2024, `unsafe_code` forbidden, Docker tests `#[ignore]` + `WALLE_TEST_PG` (default 17; ignored suites once on 15 and 19), conventional commits with the implementer's own `Co-Authored-By` trailer, squash-merge only. Branch: this worktree's branch.

## Review Focus

1. **Upgrade with a non-empty log/parked store:** changes written before this plan have `schema_version: 0` and no registry entry; they must still be delivered (positional fallback names `"1"`, `"2"`, …, WARN once per table) — never stall a partition or be dropped. (Task 5: `unknown_version_uses_positional_names`)
2. **Exporter down:** an OTLP endpoint that refuses connections must not delay delivery or startup; walle runs and delivers normally. (Task 10: `e2e_telemetry_endpoint_down_does_not_affect_delivery`)
3. **Prometheus listen address in use** → startup error naming the address, no panic. (Task 6: `prometheus_port_in_use_is_a_startup_error`)
4. **Slot or walsender row absent** (first start, reader reconnecting, slot dropped): slot gauges are skipped for that tick, the sampler keeps running, at most one WARN per minute. (Task 8: `slot_stats_absent_slot_is_none`)
5. **A dropped-and-re-added column with the same name** (new `attnum`) while pre-DDL changes are unacked cannot be represented in one union schema: the reader must refuse with an error naming table and column — never decode positions into the wrong names. (Task 4: `union_rejects_reused_name_with_new_attnum`)

---

### Task 1: `SchemaRegistry` trait, in-memory impl, conformance suite; `Change.schema` / `Change.trace`

**Files:** Create `crates/core/src/schema.rs`, `crates/testkit/src/memory_schemas.rs`, `crates/testkit/src/schema_conformance.rs`, `crates/testkit/tests/memory_schemas.rs`. Modify `crates/core/src/lib.rs`, `crates/core/src/change.rs`, `crates/testkit/src/lib.rs`, every `Change { .. }` literal in the workspace (add the two fields).

**Interfaces — Produces (in `walle-core::schema`):**
```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    /// Source type name, e.g. "int4", "text", "timestamptz", "_int4".
    pub type_name: String,
    pub nullable: bool,
    /// Member of the change's `key` (in key order: `key_ordinal` 1, 2, …).
    pub key_ordinal: Option<u16>,
    /// Reader-specific facts the reader needs back (PG: {"attnum","type_oid","typmod"}).
    pub source: serde_json::Value,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSchema { pub source_id: SourceId, pub namespace: String, pub table: String,
                       pub columns: Vec<Column>, /** first change seen with it */ pub first_position: Position }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema { pub source_id: SourceId, pub namespace: String, pub table: String,
                         pub version: u32, pub columns: Vec<Column>, pub first_position: Position }
#[derive(Debug, thiserror::Error)]
pub enum SchemaError { #[error(transparent)] Backend(Box<dyn std::error::Error + Send + Sync>) }

#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    /// Idempotent on (source, namespace, table, columns): the same column list returns the same
    /// version (first_position of the first registration is kept). A new list gets max+1.
    async fn register(&self, schema: NewSchema) -> Result<u32, SchemaError>;
    async fn get(&self, source: &SourceId, namespace: &str, table: &str, version: u32)
        -> Result<Option<Arc<TableSchema>>, SchemaError>;
    /// Every version of every table of `source`, ordered by (namespace, table, version).
    async fn history(&self, source: &SourceId) -> Result<Vec<TableSchema>, SchemaError>;
}
```
- `Change` gains `#[serde(skip)] pub schema: Option<Arc<TableSchema>>` (resolved by the worker, never stored in the log or parked rows) and `#[serde(default, skip_serializing_if = "Option::is_none")] pub trace: Option<String>` (W3C `traceparent`, only on sampled changes). Neither field enters `idempotency_key` or `group_key`; existing golden tests must pass unchanged.
- Fingerprint for idempotency = blake3 of the JSON encoding of `columns` (stable field order).
- `walle_testkit::MemorySchemaRegistry::new()`; `walle_testkit::schema_conformance::{each check as pub fn, run_all}` taking `make: impl AsyncFn() -> R`.

- [ ] **Step 1: failing conformance checks:** `first_registration_is_version_1`; `same_columns_same_version` (re-register → 1, `first_position` unchanged); `new_columns_next_version` (2, then 3); `versions_are_per_table` (two tables both get 1); `versions_are_per_source`; `get_returns_registered` (+ `None` for unknown version and for version 0); `history_orders_by_table_then_version`; `column_order_matters` (same columns reordered → new version). Plus core unit tests: `change_json_omits_schema_and_absent_trace`, `trace_roundtrips_when_set`, `idempotency_key_ignores_trace`.
- [ ] **Step 2:** `cargo test -p walle-core -p walle-testkit` → FAIL.
- [ ] **Step 3:** Implement trait, fields, `MemorySchemaRegistry`.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(core): SchemaRegistry trait with in-memory impl and conformance suite`.

### Task 2: `PgSchemaRegistry` in `walle-log-sql`

**Files:** Create `crates/log-sql/src/schemas.rs`, `crates/log-sql/migrations/0005_schemas.sql`, `crates/log-sql/tests/schemas_postgres.rs`. Modify `crates/log-sql/src/lib.rs`.

**Interfaces:**
- Consumes: Task 1 trait and conformance suite.
- Produces: `PgSchemaRegistry::connect(url) -> Result<Self, SchemaError>` and `PgSchemaRegistry::from_pool(pool: PgPool) -> Self` (same `walle` schema and migrator as PgLog).
- Schema: `walle.schemas(source_id text, namespace text, table_name text, version int not null check (version >= 1), fingerprint bytea not null, columns jsonb not null, first_position bytea not null, created_at bigint not null, primary key (source_id, namespace, table_name, version), unique (source_id, namespace, table_name, fingerprint))`.
- `register` in one statement/transaction: insert with `version = coalesce(max(version), 0) + 1` for that table, `ON CONFLICT (source_id, namespace, table_name, fingerprint) DO NOTHING`, then select the version by fingerprint. Concurrent registration of two different column lists for one table must not fail with a PK violation: serialise per table with `pg_advisory_xact_lock(hashtext('walle.schemas:' || source_id || '.' || namespace || '.' || table_name))`.

- [ ] **Step 1:** `schemas_postgres.rs` runs every schema conformance check (`#[ignore]`, fresh DB each) plus `concurrent_registrations_get_distinct_versions` (8 tasks register 8 distinct lists for one table → versions are exactly 1..=8) → FAIL.
- [ ] **Step 2:** Implement → PASS on PG 17.
- [ ] **Step 3:** `just ci` PASS.
- [ ] **Step 4:** Commit `feat(log-sql): Postgres SchemaRegistry`.

### Task 3: Reader registers schemas; real `schema_version` on every change

**Files:** Modify `crates/sources/postgres/src/destination.rs`, `crates/sources/postgres/src/convert.rs`, `crates/sources/postgres/src/source.rs`, `crates/sources/postgres/src/lib.rs`, `crates/sources/postgres/tests/stream.rs`, `crates/bin/walle/src/run.rs` (construction only).

**Interfaces:**
- Consumes: `SchemaRegistry`, `NewSchema`, `Column` (Task 1); `PgSchemaRegistry` (Task 2) in tests and run.
- Produces:
  - `PostgresSource::new(config: PostgresSourceConfig, schemas: Arc<dyn SchemaRegistry>) -> Self`.
  - `convert::schema_columns(schema: &ReplicatedTableSchema) -> Vec<Column>`: the replicated columns (`column_schemas()`, i.e. masked by the `RELATION`), in order; `type_name` = etl `Type::name()`; `key_ordinal` = position within the canonical key (`KeyPlan`, same rule as `change.key`); `source` = `{"attnum": ordinal_position, "type_oid": typ.oid(), "typmod": modifier}`.
  - `WalleDestination` keeps a cache `HashMap<SchemaCacheKey, u32>` where `SchemaCacheKey = (TableId, SnapshotId, replication mask bytes, identity mask bytes)`; per batch it collects cache misses, registers each (first_position = the first change's position using it), fills `schema_version` on every change (truncate changes included), then emits. A registry error fails `write_events` like an emit backend error (etl retries; nothing acked).
- Per-event cost on a cache hit: one hash lookup; registration only on a miss.

- [ ] **Step 1: failing tests:** unit `schema_columns_follow_relation_mask` (masked schema → only replicated columns, in order, key ordinals per key plan); unit `destination_registers_once_per_schema` (two batches of the same table → one `register`, both batches carry version 1; uses `MemorySchemaRegistry` and a capturing `Emitter`); unit `registry_failure_fails_the_write_without_emitting`; ignored `stream.rs::changes_carry_registered_schema_version` (insert into two tables → each change's `schema_version` resolves via `PgSchemaRegistry::get` to the table's column names).
- [ ] **Step 2:** `cargo test -p walle-source-postgres` (and `-- --ignored` for stream) → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(source-postgres): register table schemas and stamp schema_version`.

### Task 4: Union-schema seeding and in-process restart on schema change

**Files:** Create `crates/sources/postgres/src/union.rs`. Modify `crates/sources/postgres/src/seed.rs` (module docs rewritten: the "one schema per table" paragraph becomes the union rule), `crates/sources/postgres/src/source.rs`, `crates/sources/postgres/src/lib.rs`, `crates/bin/walle/tests/e2e.rs`, `README.md` (Known limitations: replace the DDL bullet), `HANDOFF.md` ("Spike known limitations": update the DDL line).

**Interfaces:**
- Consumes: `SchemaRegistry::history` (Task 1), registered `Column.source` facts (Task 3), seed's `CatalogTable`.
- Produces:
  - `union::union_schema(catalog: &CatalogTable, replayable: &[&walle_core::schema::TableSchema]) -> Result<etl::schema::TableSchema, UnionError>` — pure. Rules: columns keyed by name; a name present with one `attnum` everywhere → one column; with **different `attnum`s** → `UnionError::NameReused { table, column }`; differing `type_oid`s for one name → the column becomes `text` (typmod -1), so replayed values decode as their text form; `nullable` = nullable anywhere; primary-key ordinals from the catalog; columns sorted by (`attnum`, first appearance), so a renamed column's old and new names both sit at its `attnum`. Snapshot id stays `SnapshotId::initial()`.
  - `union::replayable<'a>(versions_of_one_table: &'a [walle_core::schema::TableSchema], resume: Option<&Position>) -> Vec<&'a walle_core::schema::TableSchema>`: the newest version with `first_position <= resume` plus every later version; `resume == None` (no slot yet) → none.
  - `seed_store` takes the registry and the source id; reads the apply slot's `confirmed_flush_lsn` (`pg_replication_slots`, slot name from etl's `EtlReplicationSlot` for the apply worker) as `resume` (`Position::postgres(lsn, 0)`), and stores `union_schema(...)` instead of `table_schema(...)` for every published table.
  - `PostgresSource::run`: when the pipeline fails with etl `ErrorKind::CorruptedTableSchema`, log WARN (`schema changed on a published table; re-seeding`), re-seed and start a new pipeline in the same `run` call; if the previous such restart was less than 60 s ago, return the error instead (process exits, supervisor restarts). Any other error returns as before.
- Residuals to document (README Known limitations): adding a column or renaming one restarts the reader in-process (a few seconds of added latency, no loss); a type change decodes replayed pre-DDL values as `text` until they are acknowledged; a column dropped and re-added under the same name while older changes are unacknowledged stops the reader with an error naming the column (operator: wait for nothing to be pending before such DDL, or drain).

- [ ] **Step 1: failing unit tests (`union.rs`):** `union_of_catalog_only_equals_table_schema`; `dropped_column_is_kept_while_replayable`; `renamed_column_keeps_both_names_at_its_attnum`; `added_column_included`; `type_change_falls_back_to_text`; `union_rejects_reused_name_with_new_attnum`; `replayable_starts_at_version_in_effect`; `no_resume_means_catalog_only`.
- [ ] **Step 2: failing e2e tests** (`e2e.rs`, `#[ignore]`, PG container + wiremock receiver):
  - `e2e_drop_column_with_unacked_changes_survives_restart`: receiver down (500) → insert 50 rows with `(id, a, b)` → stop walle → `ALTER TABLE … DROP COLUMN b` → insert 50 more → receiver up, start walle → all 100 delivered in order; first 50 have `b` in `after`, last 50 don't; their `schema_version`s differ.
  - `e2e_rename_column_with_unacked_changes_survives_restart`: same with `RENAME COLUMN b TO c`; old rows name `b`, new rows `c`.
  - `e2e_live_add_column_restarts_reader_in_process`: walle running → `ADD COLUMN c` → insert → delivered with `c`, and the walle process did not exit (the run future is still pending).
- [ ] **Step 3:** run both → FAIL.
- [ ] **Step 4:** Implement; e2e PASS on PG 17.
- [ ] **Step 5:** `just ci` PASS.
- [ ] **Step 6:** Commit `feat(source-postgres): schema history via union seeding and in-process restart on DDL`.

### Task 5: Worker resolves schemas; payload v1 in webhook and stdout

**Files:** Create `crates/core/src/payload.rs`, `crates/worker/src/schemas.rs`. Modify `crates/core/src/lib.rs`, `crates/worker/src/lib.rs`, `crates/worker/src/partition.rs`, `crates/worker/tests/worker.rs`, `crates/worker/tests/parking.rs`, `crates/sinks/webhook/src/lib.rs`, `crates/sinks/webhook/tests/webhook.rs`, `crates/sinks/stdout/src/lib.rs`, `crates/sinks/stdout/tests/conformance.rs`, `crates/testkit/src/sink_conformance.rs`, `crates/bin/walle/src/run.rs`, `crates/bin/walle/tests/e2e.rs` (assertions on the new body), `bench/src/main.rs` (decode the new body), `README.md` ("Webhook sink" section rewritten; remove the "positional rows" limitation).

**Interfaces:**
- Consumes: `SchemaRegistry` (Task 1), `Change.schema` (Task 1).
- Produces:
  - `Worker::new(log, parking, schemas: Arc<dyn SchemaRegistry>, sink, config)`.
  - `worker::schemas::SchemaCache` (per worker, shared by its partition tasks): `async fn resolve(&self, changes: &mut [Change]) -> Result<(), SchemaError>` sets `change.schema` for each change; versions are cached forever; registry `Backend` errors retry with `INFRA_RETRY` like log errors. Unknown version (incl. 0) → a synthesized schema with columns `"1"`, `"2"`, … (`type_name: "unknown"`), WARN once per (source, namespace, table, version). Both the log path and the retry path resolve before `deliver`.
  - `walle_core::payload::ChangeV1<'a>(pub &'a Change)` implementing `Serialize` as:
    ```json
    {"idempotency_key": "<32 hex>", "source_id": "main", "namespace": "public", "table": "users",
     "op": "update", "schema_version": 2,
     "key": {"id": {"t": "int", "v": 1}},
     "before": null, "after": {"id": {"t": "int", "v": 1}, "name": {"t": "text", "v": "new"}},
     "changed": ["name"], "position": "...", "txn": {...}, "origin": {...}, "message": null}
    ```
    `key` names come from columns with `key_ordinal` (in key order); `changed` replaces `changed_cols` (names, `null` when unknown); `trace` and `schema` are not emitted; a change with `schema: None` uses positional names (same fallback). `position`/`txn`/`origin`/`message` keep their current encodings.
  - Webhook body: `{"version": 1, "changes": [ChangeV1, …]}`; stdout prints one `ChangeV1` JSON object per line.

- [ ] **Step 1: failing tests:** core `payload_v1_golden` (exact JSON string for an update with a 2-column schema, key `id`); `payload_v1_positional_fallback`; worker `delivers_changes_with_resolved_schema` (sink observes `schema.version`); `unknown_version_uses_positional_names` (change with version 0 in the log is delivered, not parked); `retry_path_resolves_schema` (parked change redelivered with schema set); webhook `body_is_payload_v1` (wiremock asserts `version == 1` and object rows); stdout conformance updated.
- [ ] **Step 2:** `cargo test -p walle-core -p walle-worker -p walle-sink-webhook -p walle-sink-stdout` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS; e2e suite on PG 17 PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat: payload v1 with column names resolved from the schema registry`.

### Task 6: `walle-telemetry` crate — config, providers, instruments, test capture

**Files:** Create `crates/telemetry/{Cargo.toml, src/lib.rs, src/config.rs, src/instruments.rs, src/prometheus.rs, src/testing.rs}`, `crates/telemetry/tests/telemetry.rs`. Modify root `Cargo.toml` (member + workspace deps listed in Tech Stack).

**Interfaces — Produces:**
- Config (deserialised by the binary's config, `deny_unknown_fields`, durations via `humantime`):
  ```yaml
  telemetry:                          # omitted → everything off
    service_name: walle               # default "walle"
    otlp:                             # omitted → no OTLP export
      endpoint: http://localhost:4317
      protocol: grpc                  # grpc (default) | http   (http = http/protobuf)
      export_interval: 10s            # metrics push interval, default 10s
    traces: { sample_ratio: 0.01 }    # default 0.0; >0 requires otlp; must be within [0, 1]
    prometheus: { listen: 0.0.0.0:9464 }   # omitted → no endpoint; serves GET /metrics
    sample_interval: 5s               # gauge sampler period, default 5s
  ```
  `pub struct TelemetryConfig { service_name, otlp: Option<OtlpConfig>, traces: TraceConfig, prometheus: Option<PrometheusConfig>, sample_interval: Duration }` + `validate()`.
- `pub struct Telemetry` with `pub async fn start(config: Option<&TelemetryConfig>) -> Result<Telemetry, TelemetryError>` (binds the Prometheus listener, builds `SdkMeterProvider` with a periodic OTLP reader and/or the Prometheus reader; tracer provider with `ParentBased(TraceIdRatioBased(ratio))` when ratio > 0), `pub fn meter(&self) -> opentelemetry::metrics::Meter`, `pub fn tracing_layer<S>(&self) -> Option<impl tracing_subscriber::Layer<S>>`, `pub fn prometheus_addr(&self) -> Option<SocketAddr>` (the bound address; `listen` with port 0 binds an ephemeral port), `pub async fn shutdown(self)` (flush with a 5 s cap). `None` config → no-op meter.
- Instrument structs, each `fn new(meter: &Meter) -> Self` and cheap `Clone`:

| struct | instrument | kind / unit | attributes |
|---|---|---|---|
| `SourceMetrics` | `walle.source.changes` | counter | source |
| | `walle.source.batch.events` | histogram (events per etl batch; boundaries 1,10,100,1k,10k,100k) | source |
| | `walle.source.batch.duration` | histogram s (convert + register + emit) | source |
| | `walle.source.receive.latency` | histogram s (commit_ts → write_events) | source |
| | `walle.source.slot.lag` | gauge By | source |
| | `walle.source.slot.lag.time` | gauge s (`pg_stat_replication.flush_lag`) | source |
| | `walle.source.slot.safe_wal_size` | gauge By | source |
| | `walle.source.slot.wal_status` | gauge (1 for the current status) | source, status |
| | `walle.source.restarts` | counter | source, reason (`schema_change`) |
| | `walle.schema.registrations` | counter | source, table |
| `LogMetrics` | `walle.log.append.duration` | histogram s | outcome (`ok`/`error`) |
| | `walle.log.append.changes` | counter | — |
| | `walle.log.commit.duration` | histogram s | outcome |
| | `walle.log.lag` | gauge (changes: end − committed) | group, partition |
| `WorkerMetrics` | `walle.worker.read.latency` | histogram s (commit_ts → read from log) | pipeline |
| | `walle.delivery.latency` | histogram s (commit_ts → sink ack) | pipeline, sink |
| | `walle.delivery.duration` | histogram s (one `deliver` call) | pipeline, sink |
| | `walle.deliveries` | counter (changes) | pipeline, sink, outcome (`ok`/`retryable`/`fatal`) |
| | `walle.retries` | counter (retry-path attempts) | pipeline, outcome |
| | `walle.parked` | counter (changes parked) | pipeline, status |
| | `walle.parked.messages` | gauge | pipeline, status |
| | `walle.parked.bytes` | gauge By | pipeline, status |
| | `walle.tombstones` | counter | pipeline, reason |
| | `walle.discard.block.stalls` | counter (stall episodes) | pipeline |
| | `walle.partitions.stalled` | up-down counter | pipeline |

- `walle_telemetry::testing::MetricsCapture` (feature `testing`): `new() -> Self`, `meter() -> Meter`, `async fn collect(&self) -> Snapshot`; `Snapshot::{counter(name, &[(&str, &str)]) -> Option<f64>, gauge(..) -> Option<f64>, histogram_count(..) -> Option<u64>, histogram_sum(..) -> Option<f64>, histogram_quantile(name, attrs, q: f64) -> Option<f64>}` (attribute match = the listed pairs are a subset; quantile interpolated within buckets); `MetricsCapture::telemetry(&self) -> Telemetry` (a `Telemetry` whose meter records into this capture, no exporters — used by e2e tests and the bench).

- [ ] **Step 1: failing tests:** `config_defaults_are_off`; `config_full_block_parses`; `sample_ratio_out_of_range_rejected`; `traces_without_otlp_rejected`; `unknown_protocol_rejected`; `none_config_gives_noop_meter` (recording does not panic, nothing listens); `prometheus_serves_recorded_metrics` (start with `listen: 127.0.0.1:0`-equivalent ephemeral port exposed via `Telemetry::prometheus_addr()`, record a counter, GET `/metrics` contains `walle_deliveries_total`); `prometheus_port_in_use_is_a_startup_error` (error text contains the address); `capture_reads_counter_gauge_histogram`; `histogram_uses_latency_boundaries` (bucket bounds equal the Global Constraints list).
- [ ] **Step 2:** `cargo test -p walle-telemetry --features testing` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(telemetry): OTLP and Prometheus providers with walle instrument set`.

### Task 7: Instrument the worker and the log; parked stats

**Files:** Modify `crates/core/src/parking.rs` (new method), `crates/testkit/src/memory_parking.rs`, `crates/testkit/src/parking_conformance.rs`, `crates/log-sql/src/parking.rs`, `crates/log-sql/tests/parking_postgres.rs`, `crates/worker/{Cargo.toml, src/lib.rs, src/partition.rs}`, `crates/worker/tests/parking.rs`; create `crates/telemetry/src/metered_log.rs`, `crates/worker/tests/metrics.rs`.

**Interfaces:**
- Consumes: `WorkerMetrics`, `LogMetrics`, `MetricsCapture` (Task 6).
- Produces:
  - `ParkingStore::stats(&self, pipeline: &str) -> Result<ParkedStats, ParkError>` with `pub struct ParkedStats { pub retrying: ParkedUsage, pub dead: ParkedUsage }`; conformance check `stats_split_by_status`.
  - `walle_telemetry::MeteredLog::new(inner: Arc<dyn LogStore>, metrics: LogMetrics) -> Self` implementing `LogStore` (times `append` and `commit`, counts appended changes = returned range length; other methods delegate untouched; `append` runs inside a `tracing` span `log.append` with fields partition, changes).
  - `WorkerConfig` gains `pub sink_kind: String` (attribute value); `Worker::with_metrics(self, metrics: WorkerMetrics) -> Self` (default: no-op meter).
  - Recording points: read latency per change after resolve (needs `txn.commit_ts`; changes without txn are not recorded); delivery latency per `Ok` change at ack time; `deliveries` per outcome entry; `delivery.duration` per sink call (including the single-key split calls); `retries` per retry-path entry by outcome; `parked` per parked entry by status; `tombstones` per reason (`discarded_old` and `expired` add the purge/expire counts; `at_most_once_failed` per tombstone); a `discard: block` stall increments `discard.block.stalls` once per episode and `partitions.stalled` +1/−1 on enter/leave.

- [ ] **Step 1: failing tests** (`tests/metrics.rs`, MemoryLog + MemoryParking + MemorySchemaRegistry + scripted sinks + `MetricsCapture`): `delivered_changes_are_counted_and_timed` (10 ok → `walle.deliveries{outcome=ok}` 10, `walle.delivery.latency` count 10, `walle.worker.read.latency` count 10); `failures_count_by_outcome_and_park` (retryable key → `deliveries{outcome=retryable}`, `parked{status=retrying}`); `retries_counted` (fail twice then ok → `retries{outcome=retryable}` 1 … `{outcome=ok}` 1, matching the actual attempts); `discard_old_counts_tombstones_by_reason`; `discard_block_stall_counted_once_per_episode` (gauge back to 0 after room frees); `at_most_once_failure_tombstone_counted`; telemetry `metered_log_times_append_and_commit` (counts 1 each, `append.changes` = appended, skipped replays not counted).
- [ ] **Step 2:** `cargo test -p walle-worker -p walle-telemetry -p walle-testkit` → FAIL; PG parking suite (`-- --ignored`) → FAIL on `stats_split_by_status`.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat: worker and log metrics, parked stats by status`.

### Task 8: Instrument the reader; slot statistics

**Files:** Create `crates/sources/postgres/src/slot_stats.rs`. Modify `crates/sources/postgres/{Cargo.toml, src/destination.rs, src/source.rs, src/lib.rs}`, `crates/sources/postgres/tests/stream.rs`.

**Interfaces:**
- Consumes: `SourceMetrics` (Task 6).
- Produces:
  - `PostgresSource::with_metrics(self, metrics: SourceMetrics) -> Self`; `PostgresSource::slot_name(&self) -> String` (etl's apply-worker slot name for `pipeline_id`).
  - `pub async fn slot_stats(conn: &mut PgConnection, slot: &str) -> Result<Option<SlotStats>, sqlx::Error>` — one read-only query over `pg_replication_slots` (filtered by slot name **and** `database = current_database()`), `pg_current_wal_lsn()`, and `pg_stat_replication` joined on `active_pid`: `pub struct SlotStats { pub lag_bytes: u64, pub lag_time: Option<Duration>, pub wal_status: Option<String>, pub safe_wal_size: Option<i64> }`. `None` when the slot does not exist; `lag_time` `None` when no walsender row (reader not connected).
  - Destination records per batch: `batch.events`, `batch.duration`, `changes`, `receive.latency` per change (now − `commit_ts`), `schema.registrations` per new version; `run` records `restarts{reason=schema_change}` (Task 4 path).

- [ ] **Step 1: failing tests:** unit `destination_records_batch_metrics` (capturing emitter + `MetricsCapture`); ignored `slot_stats_reports_lag_and_status` (stream running, pause emits via a blocking emitter, insert rows → `lag_bytes > 0`, `wal_status == Some("reserved")`); ignored `slot_stats_absent_slot_is_none`.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS (ignored on PG 17); `just ci` PASS.
- [ ] **Step 5:** Commit `feat(source-postgres): reader metrics and slot statistics`.

### Task 9: Traces across hops

**Files:** Modify `crates/telemetry/src/lib.rs` (+ `src/trace.rs`), `crates/sources/postgres/src/destination.rs`, `crates/worker/src/partition.rs`, `crates/sinks/webhook/src/lib.rs`, `crates/sinks/webhook/tests/webhook.rs`; create `crates/telemetry/tests/trace.rs`.

**Interfaces:**
- Consumes: `Telemetry::tracing_layer` (Task 6), `MeteredLog` span (Task 7), `Change.trace` (Task 1).
- Produces (in `walle_telemetry::trace`):
  - `pub fn current_traceparent() -> Option<String>` — W3C `traceparent` of the current `tracing` span when its OTEL context is sampled, else `None`.
  - `pub fn context_from_traceparent(s: &str) -> Option<opentelemetry::Context>`.
  - `pub fn deliver_span(traces: &[&str]) -> tracing::Span` — `None`-cost (`Span::none()`) when `traces` is empty; otherwise span `walle.deliver` whose parent is the first context and which links the other distinct contexts.
- Reader: `write_events` runs in span `walle.source.batch` (fields source, events); when sampled, every change of the batch gets `trace = current_traceparent()`. Worker: wraps each `deliver` call in `deliver_span` over the batch's traces (fields pipeline, changes). Webhook: sends header `traceparent` = `current_traceparent()` when `Some`.
- Unsampled path: no allocation per change (a single `Option` check per batch).

- [ ] **Step 1: failing tests** (in-memory span exporter from `opentelemetry_sdk` testing feature): `sampled_batch_stamps_traceparent_on_changes`; `unsampled_batch_leaves_trace_none` (ratio 0); `deliver_span_parents_first_and_links_rest` (3 changes, 2 distinct traces → parent = trace A, 1 link to B; exported span trace id = A); `deliver_span_none_without_traces`; webhook `forwards_traceparent_header` (wiremock header matcher).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(telemetry): sampled traces from reader batch to sink delivery`.

### Task 10: Wiring — config, sampler task, main, e2e, docs

**Files:** Create `crates/bin/walle/src/sampler.rs`. Modify `crates/bin/walle/{Cargo.toml, src/config.rs, src/run.rs, src/main.rs, src/lib.rs, tests/e2e.rs}`, `examples/walle.yaml` (commented `telemetry:` block), `README.md` (new "Observability" section: config, the full metric table, trace spans, Prometheus example; known-limitation note that latency metrics use the source's commit clock, so clock skew between source DB and walle host shifts them).

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `Config.telemetry: Option<TelemetryConfig>`; validated with the rest of the config.
  - `run::run(config, roles, shutdown, telemetry: &Telemetry)`; main starts `Telemetry` before anything else, installs `tracing_subscriber` = fmt layer + `telemetry.tracing_layer()`, and calls `telemetry.shutdown()` after `run` returns (both on success and error).
  - PgLog wrapped in `MeteredLog`; one `PgSchemaRegistry` sharing the PgLog pool; sources/workers get their metrics structs.
  - `sampler::run(ctx: SamplerContext, interval: Duration, shutdown: CancellationToken)`: each tick records `walle.log.lag` (per pipeline group × partition: `end − committed`, committed missing → `end`), `walle.parked.{messages,bytes}` per pipeline and status (`ParkingStore::stats`), and slot stats per source (own read-only `PgConnection` per source, reconnect on error, WARN at most once per minute per source). Runs only when telemetry is configured; never fails `run` (errors are logged).

- [ ] **Step 1: failing tests:** config `telemetry_section_parses`, `telemetry_omitted_is_none`; sampler unit `sampler_records_log_lag_and_parked` (MemoryLog + MemoryParking + `MetricsCapture`, no sources); e2e (`#[ignore]`): `e2e_prometheus_exposes_pipeline_metrics` (run with `prometheus` on an ephemeral port, deliver 100 changes → scrape shows `walle_deliveries_total{...outcome="ok"...} 100`, a `walle_delivery_latency_seconds_bucket`, `walle_source_slot_lag_bytes`, `walle_log_lag`), `e2e_telemetry_endpoint_down_does_not_affect_delivery` (otlp endpoint `http://127.0.0.1:<closed port>`, ratio 1.0 → all changes delivered within the usual e2e timeout).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** full ignored suite PASS on PG 17; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(bin): telemetry config, gauge sampler and observability docs`.

### Task 11: Per-stage latency baseline (measurement only)

**Files:** Modify `bench/src/main.rs`, `bench/Cargo.toml`, `bench/README.md`, `HANDOFF.md` (new section "Bench v1 — stage breakdown (2026-11-24)").

**Interfaces:**
- Consumes: `MetricsCapture::telemetry()` and `Snapshot::histogram_quantile` (Task 6, `testing` feature), passed to the in-process `run`.
- Produces: `--stages` flag: after the run, prints p50/p95/p99 (bucket-interpolated) for `walle.source.receive.latency`, `walle.source.batch.duration`, `walle.log.append.duration`, `walle.worker.read.latency`, `walle.delivery.duration`, `walle.delivery.latency`, next to the receiver-side commit→deliver histogram it already reports.

- [ ] **Step 1:** `bench_smoke` (existing) extended with `--stages` → asserts every stage line is printed with a non-zero count → FAIL.
- [ ] **Step 2:** Implement → PASS.
- [ ] **Step 3:** Run the Bench v0 command paced at 50k rows/s (`--rows 1000000 --writers 8 --batch 1000 --partitions 16 --rate 50000 --stages`) and once with `--batch 100`; record the tables in HANDOFF with machine details, and rank the HANDOFF "Bench v0" suspects by measured stage share (no optimisation in this plan).
- [ ] **Step 4:** `just ci` PASS.
- [ ] **Step 5:** Commit `bench: per-stage latency breakdown and baseline`.

---

## Out of scope (plan 3c and later)

- **Latency pass (plan 3c):** optimise toward p99 commit→deliver ≤ 150 ms at 50k changes/s per source using Task 11's stage breakdown. Candidates, to be ranked by the measurements: etl `batch_max_fill_ms` (50 ms) and making it configurable; the worker's notify/poll hop; `pg_notify` DB-wide commit lock; cross-partition `writer_epochs` lock; one sqlx pool of 10 shared by log, parking and schemas (configurable pool size, separate pools); pipelined emit vs. inline `write_events`; binary/compressed log payload instead of JSON; per-key `due` probes. Results go into HANDOFF.
- Bridging etl's internal `metrics`-crate counters (e.g. relation schema mismatches) into OTEL; OTLP logs; health/readiness endpoint; per-partition histograms.
- Schema history for tables added to the publication while running (still needs a restart), PK-changing updates' old key, initial snapshot — unchanged known limitations.
- An exact, LSN-placed schema history (would need etl to expose `RELATION` bodies or DDL messages without source objects — upstream etl PR).
