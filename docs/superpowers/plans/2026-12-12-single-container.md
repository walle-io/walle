# walle Single-Container Mode (plan 14) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `walle run` with `system_db: sqlite:///var/lib/walle/walle.db` runs every role in one process with no Postgres of its own: log, offsets, parking/DLQ, schema history, backfills, audit, instances, controls, sessions and etl's state live in one local SQLite file, while the source stays the user's Postgres and walle still writes nothing to it.

**Architecture:**
- A new crate `walle-log-sqlite` (`crates/log-sqlite`) implements the existing `walle_core` store traits over SQLite (WAL, `synchronous = FULL`, one writer connection, a reader pool), ported store by store from `walle-log-sql` and proved by the same `walle-testkit` conformance suites. `walle-log-sql` does not change.
- `walle-source-postgres` gains an etl state store over SQLite; the binary gains one composition module (`system.rs`) that builds every store for the configured backend, so `run.rs`, the API and the CLI see only `Arc<dyn …>`.
- Single mode on SQLite refuses distributed mode and `walle cluster`, and a data-file lock keeps one `walle run` per database file.

**Tech Stack:** the existing workspace (Rust 1.100, MSRV 1.95, tokio, sqlx 0.9.1). New: sqlx feature `sqlite-bundled` (pulls `sqlx-sqlite` 0.9.1 and `libsqlite3-sys` 0.40.0 bundling SQLite 3.54.1; probe passed `cargo deny check`). `tempfile` (already in `Cargo.lock`) as a dev-dependency. `std::fs::File::try_lock` (stable since 1.89) for the data-file lock.

**Spec:** the plan-14 brief from the coordinating session, and the rulings in [`2026-12-12-single-container-decisions.md`](2026-12-12-single-container-decisions.md) (S1–S13), which this plan follows. Background: `HANDOFF.md` lines 36–83 and "Decisions round 3"; code: `crates/core/src/{log,retention,parking,schema,backfill,audit,instances,control,migrations}.rs`, `crates/log-sql/src/*` (the reference implementation of every store), `crates/log-sql/migrations/*`, `crates/testkit/src/*_conformance.rs`, `crates/sources/postgres/src/{source,store,etl_store}.rs`, `crates/bin/walle/src/{run,config,migrate,check,describe,log_cmd,dlq,backfill,schemas,cluster_cmd,heartbeat}.rs`, `crates/bin/walle/tests/{e2e.rs,common/mod.rs}`.

## Global Constraints

- MSRV 1.95: `cargo +1.95 check -p walle-log-sqlite -p walle` must pass. Toolchain 1.100.
- No change to `.github/workflows/*`, `deny.toml`, `about.toml`. `cargo deny check advisories licenses sources` passes.
- No new dependency beyond sqlx's `sqlite-bundled` feature and the dev-dependency `tempfile`. Never enable sqlx's `sqlite` (full) feature.
- `walle-log-sql` and the Postgres behaviour do not change; every existing test keeps its name and assertions.
- Fixed SQLite settings (S1, S13): `journal_mode = WAL`, `synchronous = FULL`, `fullfsync = ON`, `checkpoint_fullfsync = ON`, `foreign_keys = ON`, `busy_timeout = 5000` ms, `auto_vacuum = INCREMENTAL` (set before the first table is created). Not configurable.
- Writes go through the single writer connection, each in `BEGIN IMMEDIATE` (sqlx: `pool.begin_with("BEGIN IMMEDIATE")`). Reads use the reader pool.
- Error messages name the fix. Exact strings: `cluster.mode: distributed needs a postgres:// system_db (single-container mode stores the system DB in SQLite)`; `another walle process is running on {db} (lock {db}.lock)`; `walle cluster needs a Postgres system DB; this one is SQLite ({db})`; `system_db: sqlite::memory: is not durable; give a file path`; `system_db: sqlite URLs take no query parameters`.
- Conventional commits ending in `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.
- Docs: no performance claims; reference pages are generated from code (`walle docs` / `docs_reference.rs`); releases stay `0.1.0-alpha.N`, no version bump.
- Disk is tight: build with `-p`, run `just ci` once per task, remove containers you start.

## Dialect translation rules (apply in every store task)

| Postgres (`log-sql`) | SQLite (`log-sqlite`) |
|---|---|
| schema `walle.` prefix | none (one file per system DB) |
| `bigint`, `int` | `INTEGER` (store `u64` offsets/epochs as `i64`; values never exceed `i64::MAX`) |
| `bytea` | `BLOB` |
| `jsonb` / `json` | `TEXT` holding JSON (`serde_json`), compared in Rust, never with SQLite JSON functions in hot paths |
| `timestamptz DEFAULT now()` | `INTEGER` unix **microseconds**, written from Rust (`chrono::Utc::now()`), never `CURRENT_TIMESTAMP` |
| `uuid` | `TEXT` (hyphenated) |
| `text[]` | `TEXT` JSON array |
| `SELECT … FOR UPDATE`, row locks | nothing: the single writer and `BEGIN IMMEDIATE` serialize |
| `pg_try_advisory_xact_lock` / `pg_advisory_lock` | always acquired inside one process; document the try-lock returns `Some` |
| `LISTEN/NOTIFY` / `pg_notify` | the in-process `Notifier` (Task 1), signalled **after** commit, plus the existing poll fallback |
| `INSERT … ON CONFLICT … DO UPDATE … RETURNING` | same syntax (SQLite 3.35+) |
| natively partitioned tables, `DROP PARTITION` | one plain table; retention = `DELETE` by key range, then `PRAGMA incremental_vacuum` in `vacuum()` |
| server clock (`now()`, `clock_timestamp()`) | the process clock |
| `pg_total_relation_size` | `page_count * page_size` (`physical_bytes`), payload byte sums (`usage`) |
| `SERIAL` / `GENERATED … AS IDENTITY` | `INTEGER PRIMARY KEY AUTOINCREMENT` (sequence numbers must never be reused: discards, audit, backfill ids) |

## File Structure

```
crates/log-sqlite/
  Cargo.toml
  migrations/0001_meta.sql            Task 1: nothing but the db's identity row
  migrations/0002_log.sql             Task 2
  migrations/0003_stores.sql          Task 3: audit, instances, controls, schemas
  migrations/0004_retention.sql       Task 4
  migrations/0005_parking_backfills.sql Task 5
  migrations/0006_sessions_etl.sql    Task 6
  src/lib.rs                          re-exports
  src/url.rs                          SqliteUrl: parse/validate `sqlite:` URLs (Task 1)
  src/db.rs                           SqliteDb: open, pragmas, pools, Notifier (Task 1)
  src/lock.rs                         DataFileLock (Task 1)
  src/migrations.rs                   status/apply with walle_core::migrations (Task 1)
  src/log.rs, src/namespace.rs        SqliteLog (Task 2)
  src/audit.rs, instances.rs, controls.rs, schemas.rs   (Task 3)
  src/retention.rs                    (Task 4)
  src/parking.rs, src/backfills.rs    (Task 5)
  src/sessions.rs                     (Task 6)
  tests/conformance.rs                every conformance suite against SQLite (Tasks 2–5)
  tests/sessions.rs                   (Task 6)
crates/sources/postgres/src/sqlite_store.rs   SqliteStateStore (Task 6)
crates/sources/postgres/src/state_store.rs    StateStoreConfig + WalleStore enum (Task 6)
crates/bin/walle/src/system.rs        SystemDb: backend selection and store construction (Task 7)
crates/bin/walle/tests/single_container.rs  (Task 9)
deploy/compose/docker-compose.sqlite.yml    (Task 10)
deploy/helm/walle/templates/pvc-sqlite.yaml (Task 10)
deploy/helm/walle/tests/sqlite_test.yaml    (Task 10)
deploy/helm/e2e/sqlite-values.yaml          (Task 10)
site/src/content/docs/…/single-container.md(x) (Task 11; follow the site's existing layout)
```

## Review Focus

1. **Crash between commit and wakeup / mid-batch `kill -9`.** A change acked to Postgres must be in the SQLite file; after restart nothing acked is lost, nothing is appended twice (dedupe), and per-key order holds. Pinned by Task 9's `kill_9_mid_batch_loses_nothing_and_keeps_order` and Task 2's `append_survives_reopen`.
2. **Two processes on one file.** A second `walle run` (any roles), a `walle migrate`, or a container restarted before the old one died must be refused, never interleave. Pinned by Task 1's lock tests and Task 9's `second_run_on_the_same_file_is_refused`.
3. **Operator CLI beside the running process.** `walle dlq retry`, `walle backfill start`, `walle log forget` write while `run` holds the writer: they must wait (busy timeout) and succeed, and the running process must see the change (poll fallback). Pinned by Task 9's `cli_writes_beside_a_running_process`.
4. **Path edge cases in `system_db`.** Relative paths, a missing parent directory, `~`, spaces, an unwritable directory, `sqlite::memory:`, query parameters. Pinned by Task 1's `SqliteUrl` tests and `open_creates_missing_parent_directory`, `open_reports_unwritable_directory`.
5. **Downgrade / foreign file.** An older binary on a newer SQLite file, or a `system_db` pointing at a file that is not a walle database (another app's SQLite file, an empty file). Must refuse with the migration guard, never write. Pinned by Task 1's `newer_database_blocks_start` and `foreign_sqlite_file_is_refused`.

---

### Task 1: `walle-log-sqlite` foundation: URL, database handle, lock, migrations

**Files:**
- Create: `crates/log-sqlite/{Cargo.toml,src/lib.rs,src/url.rs,src/db.rs,src/lock.rs,src/migrations.rs,migrations/0001_meta.sql}`
- Modify: root `Cargo.toml` (member and `walle-log-sqlite = { path = "crates/log-sqlite" }` in `[workspace.dependencies]`, `tempfile` in `[workspace.dependencies]` at the version in `Cargo.lock`), `licenses/C-LIBRARIES.md` (SQLite 3.54.1, public domain, `libsqlite3-sys` 0.40.0, with the public-domain notice)
- Test: unit tests in each module

**Interfaces:**
- Produces:
  - `pub struct SqliteUrl { pub path: PathBuf }`; `impl SqliteUrl { pub fn parse(url: &str) -> Result<SqliteUrl, SqliteUrlError>; pub fn is_sqlite(url: &str) -> bool; pub fn lock_path(&self) -> PathBuf /* <path>.lock */ }`. `sqlite:///abs` → `/abs`; `sqlite://rel` and `sqlite:rel` → `rel` (relative to cwd, not canonicalized); `~` is not expanded (refused: "write an absolute path"); `sqlite::memory:` and any `?…` refused with the Global Constraints strings.
  - `#[derive(Clone)] pub struct SqliteDb` with `pub async fn open(url: &SqliteUrl, opts: OpenOptions) -> Result<SqliteDb, SqliteError>`, `pub fn writer(&self) -> &SqlitePool` (max 1 connection), `pub fn reader(&self) -> &SqlitePool`, `pub fn notifier(&self) -> &Notifier`, `pub fn path(&self) -> &Path`.
  - `pub struct OpenOptions { pub create: bool, pub readers: u32 }` (`create: false` → a missing file is `SqliteError::Missing(path)`; `readers` default `min(partitions + 4, 32)` is computed by callers).
  - `#[derive(Clone, Default)] pub struct Notifier` with `pub fn subscribe(&self, key: u32) -> watch::Receiver<u64>` and `pub fn notify(&self, key: u32)` (bumps a counter; keys are physical partitions; `u32::MAX` is reserved for controls).
  - `pub struct DataFileLock` with `pub fn acquire(url: &SqliteUrl) -> Result<DataFileLock, SqliteError>` (creates the parent dir and lock file; `File::try_lock`; `SqliteError::Locked { db, lock }` displays exactly `another walle process is running on {db} (lock {db}.lock)`); the lock is released on drop.
  - `pub mod migrations { pub async fn status(db: &SqliteDb) -> Result<MigrationStatus, MigrationError>; pub async fn status_at(url: &SqliteUrl) -> Result<MigrationStatus, MigrationError> /* read-only: missing file → every migration pending, nothing created */; pub async fn apply(db: &SqliteDb) -> Result<MigrationStatus, MigrationError>; }` with set name `"walle"`, using `sqlx::migrate!("./migrations")` and `walle_core::migrations::compare` exactly as `walle_log_sql::migrations` does.
  - `0001_meta.sql`: `CREATE TABLE walle_meta (id INTEGER PRIMARY KEY CHECK (id = 1), kind TEXT NOT NULL CHECK (kind = 'walle-system-db'), created_at INTEGER NOT NULL)` and its single row.

- [ ] **Step 1: Write failing tests** in the modules:
  - `url.rs`: `parses_absolute_relative_and_bare_forms` (`sqlite:///var/lib/walle/walle.db` → `/var/lib/walle/walle.db`; `sqlite://data/walle.db` and `sqlite:data/walle.db` → `data/walle.db`; `sqlite:///tmp/a b/w.db` keeps the space), `refuses_memory_and_query` (exact strings), `refuses_tilde`, `is_sqlite_only_for_sqlite_scheme` (`postgres://x` false, `SQLITE:///x` true: scheme case-insensitive).
  - `db.rs` (tempdir): `pragmas_are_set` (query `PRAGMA journal_mode` = `wal`, `synchronous` = `2`, `foreign_keys` = `1`, `auto_vacuum` = `2`, `busy_timeout` = `5000` on both pools), `writer_pool_has_one_connection`, `open_creates_missing_parent_directory`, `open_reports_unwritable_directory` (chmod 0500 parent; error mentions the path; skip when running as root), `missing_file_without_create_is_an_error`, `notifier_wakes_subscribers_of_its_key_only`.
  - `lock.rs`: `second_acquire_is_refused_with_the_message`, `lock_is_released_on_drop`, `lock_is_released_when_the_process_dies` (spawn `std::process::Command` of the current test binary with an env var that makes it acquire and `sleep`; kill it with `kill()`; acquire succeeds).
  - `migrations.rs`: `fresh_status_is_all_pending_and_creates_nothing` (file does not exist afterwards), `apply_then_status_is_current`, `apply_is_idempotent`, `newer_database_blocks_start` (insert a `_sqlx_migrations` row with version 9999 → `status.blocks_start()`, `apply` errors and writes nothing), `foreign_sqlite_file_is_refused` (a SQLite file with an unrelated table and no `_sqlx_migrations` → `apply` refuses with a message containing "not a walle system DB"; an *empty* file or a fresh path is fine).
- [ ] **Step 2:** `cargo test -p walle-log-sqlite` → fails to compile / fails.
- [ ] **Step 3: Implement.** `SqliteConnectOptions` with `.journal_mode(Wal).synchronous(Full).foreign_keys(true).busy_timeout(5s).create_if_missing(opts.create).pragma("fullfsync","ON").pragma("checkpoint_fullfsync","ON").auto_vacuum(Incremental)`; create the parent directory before connecting when `create`. Foreign-file check: before applying, if `sqlite_master` has any table and no `_sqlx_migrations`, refuse.
- [ ] **Step 4:** `cargo test -p walle-log-sqlite` passes; `cargo +1.95 check -p walle-log-sqlite`; `cargo deny check advisories licenses sources`.
- [ ] **Step 5:** `just ci`, then commit `feat(log-sqlite): SQLite system DB foundation (URL, handle, lock, migrations)`.

### Task 2: `SqliteLog`: namespaces and the log store

**Files:**
- Create: `crates/log-sqlite/src/{log.rs,namespace.rs}`, `crates/log-sqlite/migrations/0002_log.sql`, `crates/log-sqlite/tests/conformance.rs`
- Reference: `crates/log-sql/src/{postgres.rs,namespace.rs}`, `crates/log-sql/migrations/{0001,0002,0015,0017}*.sql`, `crates/log-sql/tests/conformance_postgres.rs`

**Interfaces:**
- Consumes: `SqliteDb`, `Notifier`, `migrations::apply` (Task 1).
- Produces: `#[derive(Clone)] pub struct SqliteLog` with `pub async fn open(db: SqliteDb, partitions: u32) -> Result<SqliteLog, LogError>` (never migrates: callers run `migrations::apply` first; it reads `log_meta`, inserting it on first open, and refuses a mismatched partition count exactly as `PgLog` does), `pub fn with_observer(self, Arc<dyn AppendObserver>) -> Self`, `pub fn db(&self) -> &SqliteDb`; `impl LogNamespaces for SqliteLog`; the view type implements `LogStore`. Also `pub async fn max_recorded_epoch(db: &SqliteDb) -> Result<u64, LogError>` (the max over `writer_epochs`, consumer epochs and every other epoch table the Postgres `max_recorded_epoch` reads that exists by now; Task 3 extends it if it adds epoch tables).

- [ ] **Step 1: Write the conformance tests** in `tests/conformance.rs`: a helper `async fn fresh(partitions: u32) -> (tempfile::TempDir, SqliteLog)` (open + `migrations::apply` + `SqliteLog::open`; the `TempDir` lives as long as the store — keep it in a wrapper struct that implements the traits by delegation, or leak it with `TempDir::keep` into the OS temp dir and remove it in a `Drop` guard). Then the same `conformance!` macro shape as `conformance_postgres.rs`, without `#[ignore]`, over **every** check of `walle_testkit::log_conformance` that `conformance_postgres.rs` runs, and `namespace_conformance::run_all`'s checks individually. Plus SQLite-only tests: `append_survives_reopen` (append, drop every handle, reopen the file: `end` and `read` unchanged), `wakeup_follows_commit` (a `wait_for` started before an append returns `true` within 100 ms of the append), `wakeup_falls_back_to_polling` (append through a *second* `SqliteDb` on the same file: the first handle's `wait_for` returns `true` within the poll interval).
- [ ] **Step 2:** `cargo test -p walle-log-sqlite --test conformance` fails.
- [ ] **Step 3: Implement** by porting `postgres.rs`/`namespace.rs` with the translation rules. One append = one `BEGIN IMMEDIATE` transaction: fence (`writer_epochs` upsert-if-not-lower), head read, dedupe filter against `writer_positions`, payload encode (the same encoding `PgLog` writes, so `walle log` output is identical), batch insert, head update, positions upsert, commit, then `notifier.notify(physical)`. The observer receives the same `AppendPhase`s (`Acquire` = acquiring the writer connection). `wait_for`: subscribe, re-check `end`, then `select!` on the watch receiver, a poll tick (the Postgres log's poll interval constant) and the timeout. Namespaces: the shared range is base 0 with `partitions` partitions and is never appended to; `shared_end` is `0` for every partition of a SQLite log.
- [ ] **Step 4:** the conformance tests pass; `cargo test -p walle-log-sqlite`.
- [ ] **Step 5:** `just ci`, commit `feat(log-sqlite): log and namespaces on SQLite`.

### Task 3: audit, instances, controls and schemas

**Files:**
- Create: `crates/log-sqlite/src/{audit.rs,instances.rs,controls.rs,schemas.rs}`, `crates/log-sqlite/migrations/0003_stores.sql`
- Modify: `crates/log-sqlite/tests/conformance.rs`
- Reference: the same-named files in `crates/log-sql/src`, migrations 0005–0007, 0010–0011, 0013, and `crates/log-sql/tests/{audit,instances,controls,schemas}_postgres.rs`

**Interfaces:**
- Produces: `SqliteAudit::new(db: SqliteDb) -> Self` (`AuditStore`); `SqliteInstances::new(db) -> Self` (`InstanceRegistry`) with `pub async fn register_exclusive<C>(&self, instance: &Instance, conflict: C) -> Result<Option<B>, InstanceError>` of the same signature as `PgInstances::register_exclusive` (one `BEGIN IMMEDIATE` transaction reading the listing and inserting); `SqliteControls::new(db) -> Self` (`ControlStore`) whose `set` calls `notifier.notify(u32::MAX)` after commit, and `pub async fn watch(&self, pipelines: &[String], poll: Duration, shutdown: CancellationToken) -> Result<SqliteControlWatcher, ControlError>`; `SqliteControlWatcher` with exactly `ControlWatcher`'s public methods (`gate`, `observed`, `subscribe`), woken by the notifier or `poll`; `SqliteSchemaRegistry::new(db) -> Self` (`SchemaRegistry`). `max_recorded_epoch` (Task 2) now also covers any epoch column these tables add.

- [ ] **Step 1:** add to `tests/conformance.rs` every check of `audit_conformance`, `instances_conformance`, `controls_conformance` and `schema_conformance` that the Postgres tests run (individual `#[tokio::test]`s via the macro), plus `register_exclusive_refuses_a_conflict_and_inserts_nothing`, `control_watcher_sees_a_set_within_100ms` (in-process notify) and `control_watcher_sees_another_handles_set_by_polling`.
- [ ] **Step 2:** run, see failures.
- [ ] **Step 3:** implement by porting; `list_reports_registry_clock` uses the process clock.
- [ ] **Step 4:** tests pass.
- [ ] **Step 5:** `just ci`, commit `feat(log-sqlite): audit, instances, controls and schema registry`.

### Task 4: retention on SQLite

**Files:**
- Create: `crates/log-sqlite/src/retention.rs`, `crates/log-sqlite/migrations/0004_retention.sql`
- Modify: `crates/log-sqlite/tests/conformance.rs`
- Reference: `crates/log-sql/src/retention.rs`, migration 0015, `crates/log-sql/tests/retention_postgres.rs`, `crates/testkit/src/retention_conformance.rs`

**Interfaces:**
- Consumes: `SqliteLog` (Task 2), `SqliteAudit`'s table (Task 3, for `forget_group`'s audit record in the same transaction).
- Produces: `impl LogRetention for SqliteLog` (every method). `trim` deletes whole batches by `(partition, start_offset)` range and moves the log start in the same transaction; `vacuum` runs `PRAGMA incremental_vacuum` then `PRAGMA wal_checkpoint(TRUNCATE)` on the writer and returns `Ok(true)`; `physical_bytes` = `page_count * page_size` plus the `-wal` file's size; the try-locks always acquire (S5).

- [ ] **Step 1:** add every `retention_conformance` check the Postgres suite runs; the four `log_conformance` checks `conformance_postgres.rs` runs through its `rooted` helper (`join_fresh_group_starts_at_log_start`, `claim_fresh_group_starts_at_log_start`, `read_below_start_is_truncated`, `read_of_fully_trimmed_partition_is_truncated`) and `run_trimmed`, deferred from Task 2 because they need `trim` (Task 2 already created `log_starts`, `log_floors` and `log_legacy` in `0002_log.sql`; reuse them); plus `trim_shrinks_the_file_after_vacuum` (append ~5 MB, consume, trim everything, `vacuum`, `physical_bytes` drops by at least half), `steady_retention_keeps_the_file_bounded` (20 cycles of append ~1 MB / commit / trim / `vacuum`: the database file plus `-wal` after cycle 20 is no more than 1.5× its size after cycle 5 — freed pages are reused or returned, never accumulated) and `forget_group_writes_its_audit_record_atomically`.
- [ ] **Step 2:** run, see failures.
- [ ] **Step 3:** implement by porting.
- [ ] **Step 4:** tests pass.
- [ ] **Step 5:** `just ci`, commit `feat(log-sqlite): log retention on SQLite`.

### Task 5: parking (DLQ) and backfills

**Files:**
- Create: `crates/log-sqlite/src/{parking.rs,backfills.rs}`, `crates/log-sqlite/migrations/0005_parking_backfills.sql`
- Modify: `crates/log-sqlite/tests/conformance.rs`
- Reference: `crates/log-sql/src/{parking.rs,backfills.rs}`, migrations 0003–0004, 0008–0009, 0012, 0018–0019, `crates/log-sql/tests/{parking,backfills}_postgres.rs`

**Interfaces:**
- Produces: `SqliteParking::new(db: SqliteDb) -> Self` (`ParkingStore`, owner fencing against the consumer-offset epochs of Task 2's tables, in the same transaction) and `SqliteBackfills::new(db) -> Self` (`BackfillStore`).

- [ ] **Step 1:** add every `parking_conformance` and `backfill_conformance` check the Postgres suites run.
- [ ] **Step 2:** run, see failures.
- [ ] **Step 3:** implement by porting.
- [ ] **Step 4:** tests pass.
- [ ] **Step 5:** `just ci`, commit `feat(log-sqlite): parking and backfills on SQLite`.

### Task 6: sessions and etl's state store on SQLite

**Files:**
- Create: `crates/log-sqlite/src/sessions.rs`, `crates/log-sqlite/migrations/0006_sessions_etl.sql` (the `sessions` table and the three etl tables of S8), `crates/log-sqlite/tests/sessions.rs`, `crates/sources/postgres/src/{sqlite_store.rs,state_store.rs}`
- Modify: `crates/sources/postgres/src/{lib.rs,source.rs,store.rs,seed.rs (only where it names PostgresStore for the pipeline)}`, `crates/sources/postgres/Cargo.toml` (dep `walle-log-sqlite`), every caller of `PostgresSourceConfig { system_db_url, … }` (the binary and tests: mechanical)
- Reference: `crates/log-sql/src/sessions.rs`, `crates/api/tests/sessions.rs`, etl's `PostgresStore` at the pinned rev (`crates/etl/src/store/both/postgres.rs`, `crates/etl-postgres/src/store/{table_state,checkpoint,destination_table_metadata}.rs` in the cargo git checkout)

**Interfaces:**
- Produces:
  - `SqliteSessions::new(db: SqliteDb) -> Self`: `SessionStore + ExpiredDeletion + Clone`, MessagePack records, `save` updates an existing row only (same doc and semantics as `PgSessions`).
  - `pub enum StateStoreConfig { Postgres(String /* url */), Sqlite(walle_log_sqlite::SqliteDb) }` in `walle_source_postgres` (re-exported); `PostgresSourceConfig.state_store: StateStoreConfig` replaces `system_db_url`.
  - `pub(crate) struct SqliteStateStore { db: SqliteDb, pipeline: String }` implementing etl `CachedStore`, `StateStore`, `TableStateLifecycleStore` with `PostgresStore`'s semantics (`rollback_table_state` restores the previous state; `ResetForResync` resets every table to `Init` and deletes checkpoints; `Delete` removes the table's state, checkpoint and metadata; `PrepareForCopy` as etl). States and metadata stored as JSON of etl's own serde types.
  - `pub(crate) enum WalleStore { Postgres(PostgresStore), Sqlite(SqliteStateStore) }` delegating every etl trait method, so `SeededStore<WalleStore>` replaces `SeededStore<PostgresStore>`.
- [ ] **Step 1: Write failing tests.** `tests/sessions.rs`: `create_load_round_trip`, `save_does_not_resurrect_a_deleted_session`, `delete_expired_removes_only_expired`. `sqlite_store.rs` unit tests (tempdir db): `table_states_round_trip_and_survive_reopen`, `rollback_restores_previous_state`, `checkpoint_upsert_get_delete_per_worker_type`, `reset_for_resync_resets_all_and_drops_checkpoints`, `delete_table_state_removes_everything_for_the_table`, `pipelines_are_isolated`, and `matches_memory_store_on_a_scripted_sequence` (the same sequence of calls on etl's `MemoryStore` and on `SqliteStateStore` gives equal `get_table_states` and checkpoints after every step).
- [ ] **Step 2:** run (`cargo test -p walle-log-sqlite --test sessions`, `cargo test -p walle-source-postgres sqlite_store`) → failures.
- [ ] **Step 3:** implement. `source.rs`'s store construction matches on `StateStoreConfig`. The Postgres arm is byte-for-byte today's code path.
- [ ] **Step 4:** tests pass; `cargo test -p walle-source-postgres` (non-ignored) still passes.
- [ ] **Step 5:** `just ci`, commit `feat(source-postgres): etl state store and sessions on SQLite`.

### Task 7: backend selection: config, `SystemDb`, migrations and the operator CLI

**Files:**
- Create: `crates/bin/walle/src/system.rs`
- Modify: `crates/bin/walle/src/{config.rs,migrate.rs,check.rs,describe.rs,log_cmd.rs,dlq.rs,backfill.rs,schemas.rs,cluster_cmd.rs,main.rs}`, `crates/bin/walle/Cargo.toml`
- Test: unit tests in those modules; `crates/bin/walle/tests/{check.rs,describe.rs,log_cmd.rs}` gain SQLite cases where they test a CLI end to end without a source

**Interfaces:**
- Consumes: every store of Tasks 1–6; `SqliteUrl`, `DataFileLock`, `migrations`.
- Produces:
  - `config.rs`: `pub enum SystemBackend { Postgres, Sqlite(SqliteUrl) }`; `impl Config { pub fn system_backend(&self) -> SystemBackend }`. Validation errors: SQLite + `cluster.mode: distributed` (exact string in Global Constraints); unparsable `sqlite:` URL (the `SqliteUrlError` text). `system_db_pool` set with SQLite → one `tracing::warn!` at startup, no error. The `system_db` doc comment (it feeds the generated config reference) documents both schemes.
  - `system.rs`: `pub enum SystemDb { Postgres { url: String, … }, Sqlite { db: SqliteDb, log: SqliteLog } }` with `pub async fn connect(config: &Config, purpose: Purpose) -> Result<SystemDb, RunError>` (`Purpose::{Run, Cli}`: `Run` sizes the SQLite reader pool from `log.partitions`; neither takes the lock — the caller does) and accessors returning trait objects: `log_namespaces() -> Arc<dyn LogNamespaces>`, `retention() -> Arc<dyn LogRetention>`, `parking()`, `schemas()`, `backfills()`, `audit()`, `instances()`, `controls_store() -> Arc<dyn ControlStore>`, `sessions() -> Option<Arc<dyn SessionStore>>`, `state_store() -> StateStoreConfig`, `max_recorded_epoch() -> u64`, and `watch_controls(pipelines, poll, stop) -> ControlsHandle` where `pub enum ControlsHandle { Pg(ControlWatcher), Sqlite(SqliteControlWatcher) }` exposes `gate`, `observed`, `subscribe`. The Postgres arm wraps exactly today's constructors (with today's pool split; keep `lazy_pool` and pool sizing in this module).
  - `migrate.rs`: `status_all`, `prepare`, `require_current`, `run_migrate` dispatch on `SystemBackend`; for SQLite there is one set (`walle`), `run_migrate` takes the `DataFileLock` (S6) and `--require-stopped` is satisfied by the lock.
  - `cluster_cmd.rs`: refuses SQLite with the exact Global Constraints string, exit code as for other config errors.
  - `log_cmd`, `dlq`, `backfill`, `schemas`, `describe`, `check --connect`: obtain their stores from `SystemDb::connect(config, Purpose::Cli)` instead of `Pg*::connect`.
- [ ] **Step 1: Write failing tests:** `config.rs`: `sqlite_system_db_selects_sqlite_backend`, `distributed_with_sqlite_is_refused` (exact string), `sqlite_memory_is_refused`, `system_db_pool_with_sqlite_is_accepted`. `migrate.rs`: `sqlite_migrate_applies_and_reports_current` (tempdir), `sqlite_migrate_refuses_while_locked`. `cluster_cmd.rs`: `cluster_refuses_sqlite`. CLI integration (`tests/log_cmd.rs` or a new section): `log_status_on_sqlite` (migrate a tempdir db, run `walle log status` via the binary, exit 0, output lists the partitions).
- [ ] **Step 2:** run (`cargo test -p walle --bins` and the named integration tests) → failures.
- [ ] **Step 3:** implement.
- [ ] **Step 4:** tests pass; every existing unit test still passes.
- [ ] **Step 5:** `just ci`, commit `feat(walle): select the system DB backend from system_db; CLI on SQLite`.

### Task 8: `walle run` on SQLite

**Files:**
- Modify: `crates/bin/walle/src/{run.rs,heartbeat.rs (if it names Pg types)}`, `crates/bin/walle/src/system.rs`
- Test: `run.rs` unit tests; `crates/bin/walle/tests/single_container.rs` (created here with its first test; Task 9 adds the rest)

**Interfaces:**
- Consumes: `SystemDb` (Task 7).
- Produces: `run` builds every store through `SystemDb`; with SQLite it acquires `DataFileLock` before `migrate::prepare` and holds it for the life of `run` (the guard lives in `run`'s frame, dropped last). `api_state` takes `&SystemDb`. `single_epoch` reads `SystemDb::max_recorded_epoch`. The cluster-mode guard (`register_exclusive`) runs on both backends. With SQLite the log's `PgLogPools`-style split does not exist: readers and workers share the `SqliteLog`.
- [ ] **Step 1: Write the failing e2e test** `single_container.rs::sqlite_run_delivers_insert_update_delete_in_order` (`#[ignore = "needs Docker"]`): a `PgContainer` source only (no system database created in it), `system_db: sqlite:///<tempdir>/walle.db`, a webhook receiver (reuse `tests/common` helpers); insert/update/delete one row; the receiver gets three changes in order; the SQLite file exists; the source DB has no schema or table walle created (compare `pg_namespace`/`pg_class` before and after, as `e2e_source_db_untouched_by_backfill` does).
- [ ] **Step 2:** run `cargo test -p walle --test single_container -- --ignored` → fails.
- [ ] **Step 3:** implement; keep every Postgres code path identical in behaviour (same pools, same purposes, same order of startup steps).
- [ ] **Step 4:** the test passes; `cargo test -p walle --test e2e -- --ignored e2e_insert_update_delete_in_order e2e_auto_migrates_on_start e2e_hard_kill_restart_loses_nothing_and_keeps_order` still pass on Postgres.
- [ ] **Step 5:** `just ci`, commit `feat(walle): run every role on a SQLite system DB`.

### Task 9: tests on both backends, and crash tests

**Files:**
- Modify: `crates/bin/walle/tests/e2e.rs` (the `Harness`/`Setup` and the chosen tests), `crates/bin/walle/tests/common/mod.rs` (a backend-neutral log reader: `read_log_entries` and `read_log` gain `SystemBackend`-aware variants reading through `SqliteLog`/`PgLog` trait objects rather than raw SQL where a parametrized test needs them)
- Modify: `crates/bin/walle/tests/single_container.rs`

**Interfaces:**
- Produces: `enum TestSystem { Postgres, Sqlite }` in the e2e harness; `Setup { system: TestSystem, .. }` (default `Postgres`); `Harness::sys_url()` returns the system DB URL for either; for SQLite the `TempDir` lives in the `Harness`.
- [ ] **Step 1: Parametrize** (body → `async fn name(system: TestSystem)`; the existing `#[tokio::test]` keeps its name and calls it with `Postgres`; a new `name_sqlite` calls it with `Sqlite`), at least: `e2e_insert_update_delete_in_order`, `e2e_hard_kill_restart_loses_nothing_and_keeps_order`, `e2e_webhook_outage_recovers`, `e2e_failing_key_does_not_block_others`, `e2e_fatal_goes_to_dlq_and_operator_retry_delivers`, `e2e_reader_replay_does_not_duplicate_log`, `e2e_at_most_once_never_redelivers`, `e2e_pause_resume_delivers_backlog_once`, `e2e_discard_old_records_and_delivers_the_rest`, `e2e_tail_streams_transformed_changes`, `e2e_admin_endpoints`, `e2e_backfill_under_concurrent_writes_keeps_per_key_order`, `e2e_reader_crash_mid_backfill_resumes_in_order`, `e2e_initial_snapshot_per_pipeline`, `e2e_live_add_column_restarts_reader_in_process`, `e2e_sigterm_exits_cleanly`. A test whose body reads the system DB with raw Postgres SQL switches to the backend-neutral helper; if one cannot be expressed through the traits, leave it Postgres-only and list it in the decisions file's execution record.
- [ ] **Step 2: Add to `single_container.rs`** (each `#[ignore = "needs Docker"]`, spawning the real binary through `Proc` from `tests/common`):
  - `kill_9_mid_batch_loses_nothing_and_keeps_order`: 4 writers × 500 keys, 10 rounds; `SIGKILL` walle three times at random points while writes continue (as `e2e_hard_kill_restart_loses_nothing_and_keeps_order` does); after the writers stop and the backlog drains: every `(key, version)` written arrived (`check_at_least_once_order`), per-key order holds, and the SQLite log holds each source position at most once (read through `SqliteLog`: no two entries with the same `idempotency_key`).
  - `kill_9_with_exactly_once_kafka_delivers_each_change_once` (Kafka testcontainer via `walle_testkit::kafka`): same kill loop, `delivery: exactly_once`; `check_exactly_once_order`.
  - `second_run_on_the_same_file_is_refused`: start one, start a second with `--roles=worker`: it exits non-zero within 10 s with the exact lock message; the first keeps delivering.
  - `migrate_refuses_while_running`: `walle migrate` against the running file fails with the lock message.
  - `cli_writes_beside_a_running_process`: a change goes to the DLQ (fatal verdict), `walle dlq retry` from the CLI while `run` holds the file succeeds (exit 0, no `SQLITE_BUSY`/"database is locked" in its output, while the running process is under write load from concurrent source writes) and the change is delivered **within a bounded time**: at most the poll interval the running process uses for the parking store plus 5 s. Likewise `walle backfill start` from the CLI: the running reader picks the backfill up within its backfill poll interval plus 5 s (assert the backfill leaves `pending`). The bounds come from the code's constants, not new magic numbers.
  - `distributed_with_sqlite_refuses_to_start`: exit non-zero with the exact string.
  - `api_ui_and_oidc_sessions_on_sqlite`: `api` with token auth and sessions (Dex via `walle_testkit::dex` as `crates/api/tests/oidc_fake_idp.rs` uses it, or the token sign-in if Dex is not usable in this harness): `/api/v1/status` answers, the UI index is served, a session survives a walle restart and a logged-out session's cookie is refused.
  - `backfill_on_sqlite_completes_in_order`: `walle backfill start` (CLI, beside the process) on a 20k-row table under concurrent updates; per-key order and completeness as `e2e_backfill_under_concurrent_writes_keeps_per_key_order` checks.
  - These crash tests spawn the real binary natively, so CI's existing `--ignored` job runs them on Linux (`synchronous = FULL` with real `fsync`; `fullfsync` is a no-op there); locally they run on macOS. Task 10's compose smoke adds a `docker kill -s KILL` pass inside the Linux container.
- [ ] **Step 3:** run `cargo test -p walle --test single_container -- --ignored` and the `_sqlite` twins in `e2e` (`cargo test -p walle --test e2e -- --ignored _sqlite`) → all pass; the Postgres originals still pass (run the parametrized ones on PG 17).
- [ ] **Step 4:** remove containers; `just ci`; commit `test(walle): e2e on both system DB backends; kill -9 crash tests on SQLite`.

### Task 10: packaging: image, compose, Helm

**Files:**
- Modify: `Dockerfile` (create `/var/lib/walle` owned by the runtime user, the same uid the image already runs as), `deploy/compose/smoke.sh` (a SQLite pass after the existing one), `deploy/compose/docker-compose.yml` (header comment line naming the override), `deploy/helm/walle/{values.yaml,values.schema.json,templates/deployment-single.yaml,templates/_pod.tpl,templates/_helpers.tpl,README.md (regenerated with the chart's doc tool as check.sh does),site.md.gotmpl}`, `deploy/helm/e2e/e2e.sh` (install `sqlite-values.yaml` as a third pass)
- Create: `deploy/compose/docker-compose.sqlite.yml`, `deploy/helm/walle/templates/pvc-sqlite.yaml`, `deploy/helm/walle/tests/sqlite_test.yaml`, `deploy/helm/e2e/sqlite-values.yaml`

**Interfaces:** values per decisions S11: `sqlite.enabled` (false), `sqlite.persistence.size` (`1Gi`), `sqlite.persistence.storageClass` (""), `sqlite.persistence.existingClaim` (""). Failure messages: `sqlite.enabled needs mode: single` and `sqlite.enabled needs migrations.strategy auto (walle run migrates the SQLite file under its lock)`.
- [ ] **Step 1:** helm-unittest `sqlite_test.yaml`: renders the PVC with `ReadWriteOnce` and size; the single Deployment has `replicas: 1` and `strategy.type: Recreate` with `sqlite.enabled` (asserted explicitly, also when `rollingUpdate` values are set: a rolling update would start a second pod on the same volume and crashloop on the lock); `suspend: true` still renders `replicas: 0`; mounts it at `/var/lib/walle`; sets `WALLE_SYSTEM_DB=sqlite:///var/lib/walle/walle.db`; no PVC with `existingClaim` (the claim name is mounted); fails with `mode: distributed`; fails with `migrations.strategy: hook`; renders no migration hook Job.
- [ ] **Step 2:** `deploy/helm/check.sh` fails on the new tests.
- [ ] **Step 3:** implement templates, values, schema; compose override (named volume `walle-data` at `/var/lib/walle`, `WALLE_SYSTEM_DB: sqlite:///var/lib/walle/walle.db`; the `postgres` service stays as the source); smoke pass: bring the stack up with the override, insert a row, the receiver gets it, `docker compose exec walle walle log status` works, `docker compose restart walle` and a second insert arrives, then `docker compose kill -s KILL walle` while a burst of inserts runs, `docker compose up -d --wait walle`, and every inserted id arrives at the receiver (Linux container, real `fsync`). The `sqlite.persistence` values' comments say SQLite WAL needs local or block storage and is not safe on network filesystems (NFS, SMB, some CSI drivers).
- [ ] **Step 4:** `deploy/helm/check.sh` passes; build the image locally (`docker build -t walle:plan14 .`), check its size is under 120 MB (`docker image inspect walle:plan14 --format '{{.Size}}'`, record it in the execution record), run `WALLE_IMAGE=walle:plan14 deploy/compose/smoke.sh`; run `WALLE_IMAGE=walle:plan14 deploy/helm/e2e/e2e.sh` only if kind is installed (otherwise note it for CI). Remove the image and containers afterwards.
- [ ] **Step 5:** `just ci`; commit `feat(deploy): single-container mode in the image, compose and Helm`.

### Task 11: docs and the design record

**Files:**
- Create: a site page for single-container mode in `site/` (place it where deployment pages live; follow the site's frontmatter and sidebar conventions)
- Modify: the generated config reference (regenerate with the repo's generator, never hand-edit), `README.md` (quick start mentions the SQLite path), `HANDOFF.md` (a "Single-container mode (plan 14)" section: rulings summary, file layout, feature matrix, what was measured locally if anything, open items), `docs/superpowers/plans/2026-12-12-single-container-decisions.md` (execution record)
- [ ] **Step 1:** the page covers: when to use it (one process, one source or a few, minimal infrastructure), `system_db: sqlite:///…`, the feature matrix and refusals (S4), storage (local disk or block storage only: SQLite's WAL is not safe on network filesystems such as NFS, SMB or some CSI volumes), disk behaviour (retention deletes free pages that the janitor returns with incremental vacuum and a WAL checkpoint, so the file tracks the retained backlog rather than growing without bound; the `-wal` file grows between checkpoints), the volume and backups (stop walle or use `sqlite3 .backup` / `VACUUM INTO` on a copy; never copy the file of a running process without its `-wal`), the lock, moving to Postgres later (S10), compose and Helm snippets. No performance claims.
- [ ] **Step 2:** `cargo test -p walle --test docs_reference` (reference generation check) and the site build (`bun run build` in `site/`, Bun only) pass.
- [ ] **Step 3:** `just ci`; commit `docs: single-container mode`.

---

## Final verification (after the whole-branch review and its fix wave)

- `just ci`; `cargo +1.95 check --workspace --all-targets`; `cargo deny check advisories licenses sources`.
- `cargo test -p walle-log-sqlite` (all conformance on SQLite).
- `cargo test -p walle-log-sql -- --ignored` on PG 17 (Postgres backend unchanged), and `WALLE_TEST_PG=15` / `19` for the parametrized e2e set.
- `cargo test -p walle --test single_container -- --ignored`; `cargo test -p walle --test e2e -- --ignored` (full, PG 17).
- Image size under 120 MB; compose smoke; `deploy/helm/check.sh`.
- `git status` clean; no stray containers (`docker ps -a`).
