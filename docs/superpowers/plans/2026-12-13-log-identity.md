# walle Log Identity in Exactly-Once Commits (plan 15) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** an `exactly_once` sink's committed position names the walle log it belongs to. The worker refuses to resume at a position from another log, even when the current log has already grown past it. Positions written before this change are handled by the rule in L3.

**Architecture:**
- Each system DB gets a UUID log identity, created by a migration on both backends, plus a table of the consumer groups that existed when the identity was created.
- `LogStore::identity(group)` exposes both. `SinkCommit` carries `log: Option<LogId>`.
- Kafka puts the identity in the offset-commit metadata (`walle:3:…`) and NATS in the offset marker (v2).
- The worker's `reconcile` compares identities at start, in the order of L6.

**Tech Stack:** the existing workspace (Rust 1.100, MSRV 1.95, sqlx 0.9.1, rdkafka, async-nats). No new dependency or feature: UUIDs are generated in SQL and parsed with `uuid`'s default `std` parser, which `walle-core` already depends on.

**Spec:** [`2026-12-13-log-identity-decisions.md`](2026-12-13-log-identity-decisions.md) (L1–L10). Read it first. Background: E8 in `2026-12-12-single-container-decisions.md`. Code: `crates/worker/src/partition/exactly_once.rs` (`reconcile`), `crates/worker/src/lib.rs` (`WorkerError`), `crates/core/src/{sink,log}.rs`, `crates/sinks/kafka/src/txn.rs` (`parse_committed`, `METADATA_PREFIX*`), `crates/sinks/nats/src/txn.rs` (`MarkerJson`, `OffsetMarker`), `crates/log-sql/src/{postgres,namespace,testing}.rs`, `crates/log-sqlite/src/{migrations,namespace}.rs`, `crates/testkit/src/{memory_log,memory_txn_sink,txn_sink_conformance}.rs`, `crates/bin/walle/tests/single_container.rs:1141-1350` (plan 14's guard tests and helpers).

## Global Constraints

- MSRV 1.95: `cargo +1.95 check --workspace --locked` passes at the end.
- No change to `.github/workflows/*`, `deny.toml` or `about.toml`, and no new dependency or crate feature. Ask the coordinator first if a task seems to need one.
- Never weaken or delete an existing assertion. Plan 14's `SinkAheadOfLog` tests keep their names and assertions (L6 keeps them valid).
- An existing test may change only where its expected `SinkCommit` gains the `log` field the worker now writes.
- Exact formats:
  - Kafka writes `walle:3:<seq>:<epoch>:<log_id>` and reads `walle:3`, `walle:2` and `walle:1`.
  - NATS writes marker `{"v":2,…,"log":"<log_id>"}` and reads v1 and v2.
  - `<log_id>` is a hyphenated, lowercase UUID.
- Exact error messages: L7, verbatim.
- New migrations: Postgres `crates/log-sql/migrations/0020_log_identity.sql`, SQLite `crates/log-sqlite/migrations/0008_log_identity.sql`.
- Build with `-p`. Run `just ci` once per task. Keep `target/` under ~15 GB (`cargo clean -p …` or a full clean). Remove containers you start.
- Conventional commits ending in `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.

## Review Focus

1. **A Kafka `walle:3` value with a malformed or truncated UUID** must be the existing fatal error ("holds offsets walle did not write"). It must never read as "no identity", which the legacy rule could then accept. Pinned in Task 4.
2. **A NATS fence marker written by `open`** must copy the last commit's identity. Otherwise a restart right after an open reads "no identity" and refuses (or accepts) wrongly. Pinned in Task 5.
3. **A reopen mid-run (`resolve_unknown`) after an `Unknown` write** must not compare identities and must keep working. Pinned in Task 6.
4. **The empty skip transaction (`discard: old`) and the start's offset-only paths** must carry the identity like every other commit. Pinned in Task 6: every `SinkCommit` the worker writes has `log == Some(id)`.
5. **Two Postgres instances connecting to one fresh DB at once** (distributed mode) must see the same identity. Pinned in Task 2.

---

### Task 1: Core types, the trait method, and the in-memory implementations

**Files:**
- Modify: `crates/core/src/log.rs` (add `LogId`, `LogIdentity`, `LogStore::identity`), `crates/core/src/sink.rs` (`SinkCommit.log`)
- Modify: every `impl LogStore for` (list: `rg -n "impl LogStore for" crates`). Wrappers delegate. Test-only stubs that never reach a worker may return a fixed identity.
- Modify: every `SinkCommit {` literal (`rg -n "SinkCommit \{" crates`). Use `log: None` where the code does not know a log. The worker's own commits are Task 6.
- Modify: `crates/testkit/src/memory_log.rs`, `crates/testkit/src/memory_txn_sink.rs`
- Test: unit tests in `crates/core/src/log.rs`, and `crates/testkit/src/memory_log.rs` tests

**Interfaces:**
- Produces:
  - `pub struct LogId(pub uuid::Uuid)`: `Copy, Clone, Debug, PartialEq, Eq, Hash`. `Display` is hyphenated lowercase. `FromStr<Err = String>` accepts only the hyphenated form (36 chars).
  - `pub struct LogIdentity { pub id: LogId, pub accepts_legacy: bool }`: `Copy, Clone, Debug, PartialEq, Eq`.
  - `async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError>` on `LogStore`, with no default. Its doc comment states L1 and L3.
  - `SinkCommit { next, seq, epoch, log: Option<LogId> }`. Document that `same_position` ignores `log`.
  - `MemoryLog`: `MemoryLog::new` keeps its signature, takes a random id (`LogId(Uuid::from_u128(rand))`, or a counter, whichever the crate already uses for randomness) and has `accepts_legacy = true` for every group, so existing worker tests that seed unstamped positions keep passing. `MemoryLog::with_identity(self, id: LogId, legacy_groups: Option<BTreeSet<String>>) -> Self` sets them; `None` means every group is legacy, `Some(set)` only those. Views (`MemoryView`) report their log's identity.

- [ ] **Step 1: Write the failing tests**
  - `log_id_round_trips`: `"0193c1a2-7b4e-4c1d-9f00-1234567890ab".parse::<LogId>()` succeeds, and `to_string()` returns it unchanged. Uppercase input parses and displays lowercase.
  - `log_id_rejects_non_hyphenated`: the simple form (32 hex digits), `""` and `"not-a-uuid"` are errors.
  - `memory_log_identity_defaults_to_legacy` and `memory_log_with_identity_limits_legacy_groups`: a view opened from the log returns the same `id`. `accepts_legacy` is true only for groups in the set.
- [ ] **Step 2: Run** `cargo test -p walle-core log_id && cargo test -p walle-testkit memory_log_identity`. Expected: compile failure, then FAIL.
- [ ] **Step 3: Implement** the types, the trait method, the field, and the updates to every implementation and literal.
- [ ] **Step 4: Run** `just ci`. Expected: pass. Every existing test is unchanged, apart from the added `log: None`.
- [ ] **Step 5: Commit** `feat(core): log identity type and SinkCommit.log`.

### Task 2: Postgres identity

**Files:**
- Create: `crates/log-sql/migrations/0020_log_identity.sql`
- Modify: `crates/log-sql/src/postgres.rs` (read and cache the id after `init_meta`; legacy lookup), `crates/log-sql/src/namespace.rs` (`PgNamespace::identity` delegates), `crates/log-sql/src/testing.rs` (`migrate_up_to`)
- Test: `crates/log-sql/tests/log_identity.rs` (Docker, `#[ignore = "needs Docker"]`)

**Interfaces:**
- Consumes: `LogId`, `LogIdentity`, `LogStore::identity` (Task 1).
- Produces:
  - The migration, as in L2: `ALTER TABLE walle.log_meta ADD COLUMN log_id uuid NOT NULL DEFAULT gen_random_uuid();`, `CREATE TABLE walle.log_identity_legacy (grp text PRIMARY KEY);` and `INSERT INTO walle.log_identity_legacy SELECT DISTINCT grp FROM walle.consumer_offsets;`, with comments that cite L2 and L3.
  - `identity(group)` returns the cached id. `accepts_legacy` is `EXISTS (SELECT 1 FROM walle.log_identity_legacy WHERE grp = $1)`.
  - `pub async fn migrate_up_to(pool: &PgPool, version: i64) -> Result<(), sqlx::migrate::MigrateError>` in `walle_log_sql::testing` (test helper): applies `walle`'s migrations with version ≤ `version`, with the same `search_path` as `PgLog::connect`.

- [ ] **Step 1: Write the failing tests**
  - `fresh_log_has_an_identity_and_no_legacy_groups`: connect, then `identity(&group("p"))` returns a parseable id and `accepts_legacy == false`.
  - `identity_is_stable_across_reconnects`: two sequential `connect`s on one DB return equal ids.
  - `concurrent_connects_agree_on_the_identity`: two `connect`s spawned at once on a fresh DB return equal ids.
  - `namespace_views_share_the_log_identity`: views for two sources return the log's id.
  - `upgrade_records_existing_groups_as_legacy`: `migrate_up_to(19)`, insert `log_meta` and `consumer_offsets` rows for group `old` (as `seed_shared_range` does), then `connect`. `old` has `accepts_legacy == true`, `new` has `false`, and the id parses.
  - `two_databases_have_different_identities`.
- [ ] **Step 2: Run** `cargo test -p walle-log-sql --test log_identity -- --ignored`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the test file, the `walle-log-sql` `--ignored` suite on PG 17, and `just ci`. Expected: pass. `shared_log_upgrade` still passes.
- [ ] **Step 5: Commit** `feat(log-sql): durable log identity (migration 0020)`.

### Task 3: SQLite identity

**Files:**
- Create: `crates/log-sqlite/migrations/0008_log_identity.sql`
- Modify: the SQLite log and `crates/log-sqlite/src/namespace.rs` (read and cache the id; legacy lookup; `SqliteNamespace::identity` delegates)
- Test: `crates/log-sqlite/tests/log_identity.rs` (no Docker), or a test module beside the log, as the crate does

**Interfaces:**
- Consumes: Task 1.
- Produces:
  - The migration: `ALTER TABLE walle_meta ADD COLUMN log_id TEXT;` and an `UPDATE` that sets a v4 UUID from `randomblob(16)`, formatted as `8-4-4-4-12` lowercase hex, version nibble `4`, variant `8|9|a|b`. Then `CREATE TABLE log_identity_legacy (grp TEXT PRIMARY KEY);` and `INSERT INTO log_identity_legacy SELECT DISTINCT grp FROM consumer_offsets;`.
  - A NULL or unparsable `log_id` is `LogError::Backend("system DB {path}: walle_meta.log_id is missing or not a UUID; the file is damaged")`.
  - Reads go through the reader pool. Opening an existing file still writes nothing (`opening_an_existing_file_writes_nothing` stays green).

- [ ] **Step 1: Write the failing tests**
  - `fresh_file_has_an_identity_and_no_legacy_groups`: version nibble `4`, and `accepts_legacy == false`.
  - `identity_is_stable_across_reopens`.
  - `namespace_views_share_the_log_identity`.
  - `upgrade_records_existing_groups_as_legacy`: `apply_up_to(&db, 7)`, insert a `consumer_offsets` row for `old`, then open normally (migrates 0008). `old` is legacy, `new` is not.
  - `two_files_have_different_identities`.
  - `damaged_identity_is_reported`: set `log_id = NULL`, reopen, and `identity` errors with the message above.
- [ ] **Step 2: Run** `cargo test -p walle-log-sqlite log_identity`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p walle-log-sqlite` and `just ci`. Expected: pass.
- [ ] **Step 5: Commit** `feat(log-sqlite): durable log identity (migration 0008)`.

### Task 4: Kafka commit format `walle:3`

**Files:**
- Modify: `crates/sinks/kafka/src/txn.rs` (constants, writing the metadata, `parse_committed`, module doc)
- Modify: `crates/testkit/src/txn_sink_conformance.rs` (new case, added to `run_all`)
- Test: unit tests in `txn.rs`. The conformance case runs in `crates/sinks/kafka/tests/exactly_once.rs` (Docker).

**Interfaces:**
- Consumes: `SinkCommit.log`, `LogId` (Task 1).
- Produces:
  - `METADATA_PREFIX_V3 = "walle:3:"`. `parse_committed` maps `walle:3:<seq>:<epoch>:<id>` to `log: Some(id)`, and `walle:2`/`walle:1` to `log: None`.
  - Writing: `commit.log` `Some` gives `walle:3`; `None` gives `walle:2:<seq>:<epoch>` (L4).
  - Conformance: `pub async fn log_identity_round_trips<S: TransactionalSink>(make: &impl AsyncFn() -> S)`.

- [ ] **Step 1: Write the failing tests**
  - `parses_v3_with_identity`, `parses_v2_and_v1_without_identity`.
  - `v3_with_bad_identity_is_fatal`: covers `walle:3:1:2:`, `walle:3:1:2:xyz`, a 35-character id and a 32-digit simple-form id. Each gives a `Fatal` error that contains "holds offsets walle did not write".
  - `v3_with_extra_field_is_fatal`: `walle:3:1:2:<id>:x`.
  - `metadata_for_commit_writes_v3_or_v2`: the format function's output, both ways.
  - Conformance `log_identity_round_trips`: write `SinkCommit { log: Some(a), .. }` and reopen; the commit is equal, `log` included. Then write with `log: None` and reopen: `log == None`.
- [ ] **Step 2: Run** `cargo test -p walle-sink-kafka --lib`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p walle-sink-kafka --lib`, `cargo test -p walle-sink-kafka --test exactly_once -- --ignored` and `just ci`. Expected: pass.
- [ ] **Step 5: Commit** `feat(kafka): record the log identity in the offset-commit metadata`.

### Task 5: NATS marker v2

**Files:**
- Modify: `crates/sinks/nats/src/txn.rs` (`MarkerJson`, `OffsetMarker`, fence copying, module doc)
- Test: unit tests in `txn.rs`. The conformance case from Task 4 runs in `crates/sinks/nats/tests/exactly_once.rs` (Docker).

**Interfaces:**
- Consumes: Task 1, and the conformance case from Task 4.
- Produces:
  - `MarkerJson` gains `#[serde(default, skip_serializing_if = "Option::is_none")] log: Option<String>`. Writing: `v: 2` with `log` when the commit has one; otherwise `v: 1` without it.
  - Reading: v1 must have no `log` (an error otherwise). v2 must have a parseable `log` (an error otherwise). Any other `v` is the existing "unknown marker version" error.
  - A fence marker copies `log` from the commit it copies.

- [ ] **Step 1: Write the failing tests**
  - `marker_v2_round_trips_identity`, `marker_v1_reads_without_identity`, `marker_v2_without_log_is_rejected`, `marker_v2_with_bad_log_is_rejected`, `marker_v1_with_log_is_rejected`.
  - `fence_copies_identity`: a fence built from a commit with `log: Some(a)` serializes `"log":"<a>"` and parses back to `Some(a)`.
  - Conformance: the Docker suite also runs `log_identity_round_trips`.
- [ ] **Step 2: Run** `cargo test -p walle-sink-nats --lib`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p walle-sink-nats --lib`, `cargo test -p walle-sink-nats --test exactly_once -- --ignored` and `just ci`. Expected: pass.
- [ ] **Step 5: Commit** `feat(nats): record the log identity in the offset marker (v2)`.

### Task 6: The worker's identity check

**Files:**
- Modify: `crates/worker/src/partition/exactly_once.rs`:
  - read `self.log.identity(&group)` in `eos_start`, with the same retry and backoff as `read_end`, before `reconcile`;
  - pass it to `reconcile` and keep its `id` on `Eos`;
  - stamp `log: Some(id)` on every `SinkCommit` the worker builds;
  - update the module doc and `reconcile`'s doc to L6.
- Modify: `crates/worker/src/lib.rs` (two variants, messages verbatim from L7; drop the residual-risk sentence from `SinkAheadOfLog`'s doc), `crates/worker/src/assignment.rs` (list both variants under Halted)
- Test: `crates/worker/tests/exactly_once.rs`

**Interfaces:**
- Consumes: `LogStore::identity`, `LogIdentity`, `SinkCommit.log`, and `MemoryLog::with_identity` (Task 1).
- Produces:
  - `WorkerError::SinkLogMismatch { pipeline: String, partition: u32, sink: u64, sink_log: LogId, walle_log: LogId }`
  - `WorkerError::SinkPositionUnidentified { pipeline: String, partition: u32, sink: u64, walle_log: LogId }`

- [ ] **Step 1: Write the failing tests.** Use the existing `Probe` sink and `MemoryLog`. "Nothing delivered" means the probe recorded no write. "Nothing committed" means walle's committed offset is unchanged.
  - `eos_sink_from_another_log_refuses_even_inside_the_log`: the log has 10 entries and its id is `A`; the sink has `K = 5` with `log: Some(B)`. The worker stops with `SinkLogMismatch { sink: 5, sink_log: B, walle_log: A, .. }`, and nothing is delivered or committed. The message contains every L7 part.
  - `eos_identity_mismatch_is_reported_before_divergence`: `K < W`, `log: Some(B)`, and the error is `SinkLogMismatch`.
  - `eos_unidentified_position_on_a_legacy_group_resumes_and_stamps`: `with_identity(A, Some({group}))`, `K = 5` with `log: None`, and 10 entries. Entries `5..10` are delivered once, and the first transaction's commit has `log: Some(A)`.
  - `eos_unidentified_position_on_a_new_group_refuses`: `with_identity(A, Some({}))`, `K = 5` with `log: None`. The error is `SinkPositionUnidentified { sink: 5, walle_log: A, .. }`, and nothing is delivered or committed.
  - `eos_unidentified_position_past_the_end_still_reports_sink_ahead`: `with_identity(A, Some({}))`, `K = 100` with `log: None`, 10 entries. The error is `SinkAheadOfLog` (L6, step 3).
  - `eos_restart_with_the_same_identity_resumes`: run, stop, add entries, run again. Every entry is delivered once.
  - `eos_every_commit_carries_the_log_identity` (Review Focus 4): one run covers a normal batch, a park and a redelivery, a `discard: old` skip, and the start with no sink commit. Every `SinkCommit` the probe received has `log == Some(A)`.
  - `eos_unknown_outcome_reopen_keeps_running` (Review Focus 3): the probe's write returns `Unknown` once, and its reopen reports the committed commit (stamped `A`). The run continues, with no error and no duplicate.
  - Existing tests: only expected `SinkCommit` values change, gaining `log: Some(<the log's id>)`.
- [ ] **Step 2: Run** `cargo test -p walle-worker --test exactly_once`. Expected: FAIL.
- [ ] **Step 3: Implement** as in L6.
- [ ] **Step 4: Run** `cargo test -p walle-worker` and `just ci`. Expected: pass.
- [ ] **Step 5: Commit** `feat(worker): refuse an exactly_once resume at another log's position`.

### Task 7: End-to-end, both backends, both sinks

**Files:**
- Create: `crates/bin/walle/tests/log_identity.rs` (Docker, `#[ignore = "needs Docker"]`, `#[cfg(feature = "kafka")]`/`"nats"` per test)
- Modify, only to share them: the helpers in `crates/bin/walle/tests/single_container.rs` that this file needs (`seed_sink_offset`, `run_until_it_stops`, `hook_committed`, `one_partition`), moved into `crates/bin/walle/tests/common/` unchanged in behaviour. `seed_sink_offset` gains a `log: Option<LogId>` parameter; plan 14's callers pass `None`.

**Interfaces:**
- Consumes: everything above.
- Produces: one scenario function per case, parameterised by `Backend::{Postgres, Sqlite}` and `SinkKind::{Kafka, Nats}`, and one `#[tokio::test]` per combination:
  - `moved_system_db_with_a_longer_log_refuses_{kafka,nats}_{pg,sqlite}`:
    - Run the full pipeline on DB 1 until 5 changes are delivered, then stop.
    - Create DB 2 and run the **reader role only** until DB 2's log end exceeds the sink's *K*. Assert this.
    - Run all roles. The result is `SinkLogMismatch` on partition 0, naming DB 1's and DB 2's ids (read through `identity`) and the L7 remedy.
    - No new data reached the sink, and DB 2's committed offset for `hook` is unset or 0.
  - `upgrade_keeps_an_unidentified_position_of_an_existing_group_{kafka,nats}_{pg,sqlite}`:
    - Migrate DB to the previous version (`migrate_up_to(19)` / `apply_up_to(7)`). For Postgres, also insert the `log_meta` row as `seed_shared_range` does.
    - Insert `consumer_offsets` for `hook`, partition 0, offset 0.
    - Seed the sink at `K = 0` with `log: None`.
    - Run all roles and insert 5 rows. All 5 are delivered once, in order.
    - Reopen the sink: partition 0's commit has `log == Some(<DB's id>)`.
  - `unidentified_position_on_a_new_log_refuses_{kafka,nats}_{pg,sqlite}`:
    - Fresh DB; seed the sink at `K = 3` with `log: None`.
    - Run the reader only until the log end is ≥ 5, then run all roles.
    - The result is `SinkPositionUnidentified`, and nothing is delivered.
  - `restart_keeps_working_and_stamps_{kafka,nats}_{pg,sqlite}`:
    - Run, deliver 5, stop. Insert 5 more, run again, and stop once 10 are delivered.
    - Each change is delivered once, and the sink's commit has the DB's id.

- [ ] **Step 1: Write the tests.** With Tasks 1–6 in, they should pass on the first run. Prove each refusal test can fail: comment out the worker check locally, see it FAIL, restore the check, and say so in the commit message. Never commit the commented-out code.
- [ ] **Step 2: Run** `cargo test -p walle --features kafka,nats --test log_identity -- --ignored` on PG 15, 17 and 19 (`WALLE_TEST_PG_VERSION` or the variable the suite uses). Also run `--test single_container -- --ignored`. Expected: pass, with plan 14's guard tests unchanged.
- [ ] **Step 3: Run** `just ci`. Expected: pass.
- [ ] **Step 4: Commit** `test(e2e): log identity across moves, upgrades and restarts`.

### Task 8: Docs and the decisions record

**Files:**
- Modify: `site/src/content/docs/deployment/single-container.md` (the backend-move section and the residual-risk paragraph, per L9), `site/src/content/docs/concepts/exactly-once.md`, `site/src/content/docs/operations/upgrades.md`, `HANDOFF.md` (one line under open follow-ups: L8's restore fingerprint)
- Modify: `docs/superpowers/plans/2026-12-12-single-container-decisions.md` (the E8 "Deferred minors" entry: "closed by plan 15, see `2026-12-13-log-identity-decisions.md`")
- Modify: `docs/superpowers/plans/2026-12-13-log-identity-decisions.md` (status → execution record; rulings and deferred minors)

- [ ] **Step 1:** Write the changes. Quote the L7 messages exactly. Make no performance claims.
- [ ] **Step 2: Run** `just docs-check` and `cargo test -p walle --test docs_reference`. Expected: pass.
- [ ] **Step 3: Commit** `docs: log identity in exactly_once commits (plan 15)`.
