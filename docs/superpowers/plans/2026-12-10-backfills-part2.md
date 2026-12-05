# walle Backfills part 2 (4b and 4c) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Backfills become complete, cover more tables, and gain throughput without adding load the source cannot take. Part A (4b) closes the TOAST gap of evicted keys, unsticks idle sources, accepts tables without a primary key that have a usable unique key, and sizes chunks by bytes. Part B (4c) reads one table as parallel key ranges, adapts its pace to the source and to walle's own log, and copies `REPLICA IDENTITY FULL` tables that have no unique key at all.

**Architecture:** Every new mechanism keeps the plan 4a unit of correctness: one chunk, one snapshot, one window, the insertion rule. A follow-up chunk is an ordinary chunk whose `WHERE` names keys instead of a keyset range. A key range is an ordinary keyset scan with two extra bounds. Parallel ranges are ordinary chunks that happen to be open at once. The reconciler is unchanged apart from reporting which evicted keys need re-reading. Durable state moves from one cursor per backfill to one row per range in a new `walle.backfill_ranges` table. With a single range, 4a's behaviour is unchanged. Throttling is a controller in the backfill manager. It reads one read-only query per interval on the manager's existing auxiliary connection and limits how many chunk reads may run.

**Tech Stack:** Rust 1.100.0 (MSRV 1.95, edition 2024), tokio, sqlx Postgres, supabase/etl at bb1eec6 (unchanged; no upstream change is required, see A1), OpenTelemetry 0.33. No new crate dependencies.

**Spec:** the plan-4b brief from the coordinating session (items 1 to 7, owner priorities). HANDOFF.md "Backfills (plan 4a)" and its 4b list, "Distributed mode (plan 12a)" and "Log namespaces (plan 12c)". Plan 4a's "The ordering argument" (`2026-11-26-backfills.md`) is the base spec; this plan only adds cases to it. Companion: `2026-12-10-backfills-part2-decisions.md` (D1 to D17). Entries marked **owner** need an answer before Phase 2.

## Scope: two merges

The brief is too large for one reviewable branch, so it is split into two plans that land one after the other. Each part ends at a merge point with its own verification, and Part B starts only after Part A is squash-merged.

| Part | Items | Why this order |
|---|---|---|
| **A (4b)**: completeness | 5 (evicted-key follow-ups), 6 (idle frontier), 3 (no PK, with a unique key), 4 (byte sizing), the range-shaped store, surface and docs for these | Reliability first. The TOAST gap is missing data at the sink. A stuck chunk on an idle source is a liveness bug (see A1). Both change correctness-relevant code, which is easiest to review without concurrency on top. |
| **B (4c)**: throughput and load | 1 (parallel key ranges), 2 (adaptive throttling), 3b (`REPLICA IDENTITY FULL` without a unique key, via `ctid` ranges), the chaos test, the local measurement | Parallelism multiplies source load, so it ships together with the controller that bounds it. `ctid` scans have their own correctness argument and the largest risk, so they come last and can be dropped without touching the rest (D14). |

Item 7 (API, UI, CLI, metrics, docs, tests) is folded into the task that owns each feature, as repo convention requires.

## Design: verified facts

Verified against `main` at e14d869 and etl at bb1eec6:

- **Windows are per chunk and per table, and several can be open on one table.** 4a already pipelines `max_pending_chunks` chunks of a table, each with its own window (`reconcile.rs`, `Reconciler::open(namespace, table)`). Nothing in the reconciler orders chunks of one table against each other. Positions are assigned under the lock at dispatch (`try_insert`), so any number of concurrent chunks gets increasing positions in dispatch order. The 4a case "two chunks covering one key" already proves that overlapping chunks never regress a key.
- **Eviction is decided in `try_insert`** from `Window.touched: HashMap<Bytes /*group key*/, Vec<u64 /*xid*/>>`, and `Insert::Dispatched` reports only counts. The rows handed in carry `keys_text` (the keyset columns' output text) in the manager (`ChunkRead.keys_text`).
- **Unchanged TOAST is visible in the change.** etl gives `UpdatedTableRow::Partial`, and `convert.rs` turns it into `Op::Update` with `changed_cols: Some(..)` and NULL in the missing columns (`partial_update_fills_missing_columns_with_null`). So the reconciler can tell a partial image from a full one without a schema lookup.
- **The keyset key is the primary key today.** `chunk.rs::key_columns` reads `primary_key_attnums`, and `probe` refuses a table without `indisprimary`. The group key (eviction, partitioning) comes from the replica identity (`identity_names`: `d` → PK, `f` → all columns, `i` → the identity index, `n` → none). The keyset key and the group key are already independent.
- **Idle frontier.** etl confirms a keepalive's `wal_end` only when quiescent. Postgres sends an idle keepalive every `wal_sender_timeout / 2` (30 s by default), and etl's own fallback status update (`feedback.rs`, `KEEP_ALIVE_DEADLINE_FRACTION` 0.6, with reply requested) comes after 36 s. The manager polls `confirmed_flush_lsn` every 250 ms. So on a cluster with no WAL traffic, a chunk waits up to about 30 s for the keepalive. That wait is the server's cadence. An in-process hook would save at most the 250 ms poll.
- **A chunk's L can sit past every record forever.** `pg_current_wal_insert_lsn()` returns the insert position as a record *start* pointer. When the last record ended at a page boundary, that is the boundary plus the page header (24 bytes, or 40 at a segment start). The walsender's sent and flushed positions stop at the boundary. With no further WAL, `confirmed_flush_lsn` never reaches L. `pg_switch_wal()` produces this deterministically (L = segment start + 40). This is unverified in code until Task A2's first test. The task drops the fix if that test passes without it.
- **etl has no per-connection `wal_sender_timeout` option** (`etl-config/src/shared/connection.rs`, `PgConnectionOptions`). The setting is user-settable per role or server-wide (since PG 12), which is a change the operator makes, not walle.
- **Backlog per source is computable in-process.** `LogRetention::usage()` (one round trip) plus `walle_core::retention::evaluate_backlogs` gives each group's backlog and its `block` limits. The reader's `AppendGate` already carries a per-source `BlockMap` (12c N7).
- **Stored state.** `walle.backfills` (migration 0008) holds one `cursor jsonb` per backfill. The last migration is `0017_log_namespaces`. `BackfillStore::fail` is epoch-fenced in SQL. `chunk_done` relies on the lease guard check (12a R7), and its residual is re-copied rows only.
- **`assert_backfill_order` lives in `crates/bin/walle/tests/e2e.rs`**, which the parallel cleanup session edits. This plan copies it into `tests/common/order.rs` and leaves `e2e.rs` alone. Folding the copies together is a follow-up.

## The ordering argument, extended

Plan 4a's invariant and insertion rule are unchanged. For every key k that a chunk C emits, the dispatch sequence is: every change of k visible in S(C), then C's row, then every change invisible in S(C). Each new mechanism is shown to produce only chunks that the 4a argument already covers, or to add rows only where a stream change already carries the newer state.

**Follow-up chunks (Task A3).** A follow-up chunk F re-reads a set K of keys that earlier chunks evicted. F has its own window, opened before its transaction, its own snapshot and L, and goes through `snapshot_taken` and `try_insert` like any chunk. The 4a argument never uses the shape of a chunk's `WHERE`, only that the chunk's rows are the table's state at S for the keys it emits. So F's rows are correctly placed. A key of K that F evicts again is requeued (at most `FOLLOWUP_ATTEMPTS` = 3 attempts in all), then given up. Giving up loses no change: every change of the key reaches the sink from the stream. It loses only the backfill's full image, so unchanged TOAST columns stay absent until the key's next full image. Giving up is counted, logged per key, and shown in `walle backfill status`.
- *Which keys.* A key is re-read only if a recorded invisible change of it was a partial update (`Op::Update` with `changed_cols: Some`). Inserts, full updates and deletes already give the sink the key's whole newer state. A moved key's old group key needs nothing either: the stream update carries the move.
- *Cursor.* The keyset cursor still moves over a durable prefix. The follow-up set is persisted in the same `chunk_done` transaction that moves the cursor past the chunk that evicted the keys. So a crash between the two never forgets a follow-up. A follow-up chunk's `chunk_done` removes the keys it settled. A range is complete only when it is exhausted and its follow-up set is empty.

**Key ranges (Task B1).** A range R = [lo, hi) bounds the *first* keyset column: `k1 >= lo AND k1 < hi`, with an open end for the first and last range. Within R, chunks are keyset chunks as in 4a. The ranges partition the key space exactly when the bounds are strictly increasing under the comparison the `WHERE` uses. So the bounds are sorted and deduplicated *in the source DB*, with the column's own collation, and checked strictly increasing there before the plan is stored. Statistics only decide where the bounds fall, never whether a row is covered: a stale or skewed histogram gives unbalanced ranges, never a gap or an overlap. The stored plan is fixed for the life of the backfill, so a resumed or failed-over backfill uses the same bounds.

**Parallel chunks (Task B2).** Chunks of different ranges are disjoint in keys, and each is placed by its own window and snapshot. The 4a argument holds per chunk with no reference to other open chunks, so running them at once changes only memory (open windows) and source load. The XidHistory is pruned below the minimum `xmin` over *all* open windows (4a final fix I1), so concurrent windows keep the history they need.

*(Dropped — D14, see Task B6.)* **`ctid` ranges (Task B6) for `REPLICA IDENTITY FULL` tables with no unique key.** A chunk reads the tuples of pages [p, q) visible in S. Eviction and the group key are 4a's (the group key is the whole row under FULL, and an update moves it). The new cases are rows that move between pages while the backfill runs:
- *A row moves into an unread page range* (it is read again later): two chunks cover the key, which is 4a's "two chunks covering one key" case. Both rows are correctly placed. At-least-once allows the duplicate.
- *A row moves into an already-read page range* (no chunk reads its new version): the move is an UPDATE, which the stream carries. So the sink gets the row's newer state from the stream, in order. If that update was partial (unchanged TOAST), the row's TOAST columns are not delivered. This is the residual D15 decides on.
- *The table is rewritten* (`VACUUM FULL`, `CLUSTER`, a rewriting `ALTER TABLE`, or a repack-style swap). Rows change pages without a streamed change, which would lose rows. Every `ctid` chunk reads `pg_relation_filenode(oid)` *after* its `SELECT`, inside the transaction. The `SELECT`'s `ACCESS SHARE` lock is held to commit, so no rewrite can commit between the scan and that read. A filenode different from the range's stored one discards the chunk, so nothing is dispatched. Every range then restarts from page 0 with the new filenode. Rows already sent are sent again, correctly ordered, since each chunk is placed by its own snapshot. A `TRUNCATE` also changes the filenode, and the window's invisible truncate already evicts the chunk.

## Global Constraints

- **Nothing is added to the source DB.** Chunk transactions stay `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`. New source queries are catalog and statistics reads only: `pg_stats`, `pg_index`, `pg_attribute`, `pg_collation`, `pg_stat_activity`, `pg_replication_slots`, `pg_locks`/`pg_blocking_pids`, `current_setting`, `pg_relation_filenode`, `pg_relation_size`. The only action on the source is cancelling walle's *own* chunk query (Task B3, D12). No `CREATE`, `ALTER`, `GRANT`, `TABLESAMPLE` or extension. The `walle_source_untouched` catalog diff (Task A6, Task B7) asserts this.
- **Per-key order and the delivery guarantees hold**, by the arguments above. Every new dispatch path goes through `Reconciler::try_insert`. No chunk bypasses the window, the insertion rule, the shared emitter chains, or writer `backfill:<source>`.
- **Distributed mode.** All backfill work runs in the reader leader's manager (12a D7). On lease loss, every range task ends without writing a cursor or a failure. Range plans are written first-writer-wins. `chunk_done` keeps the guard check right before the write, and `fail` stays fenced in SQL.
- **Per-source gating (12c).** Backfill emits go through the reader's own emitter, so `discard: block` on the source's namespace holds them. The throttle also pauses reads while the source is blocked (Task B3), so no snapshot is taken that cannot be emitted.
- **Single-container mode keeps working.** `parallelism: 1` (the default, D10) runs exactly 4a's single-range pipeline. Every Docker test runs single mode unless it says otherwise.
- **Config.** New keys go under `sources[].backfill` and the per-request API/CLI fields. Validation errors name the field. Old config files keep working. Each key appears in the generated configuration reference (`just docs-check` coverage) and in `examples/walle.yaml`.
- **Metric names, units and attributes are a public contract.** Each new instrument gets a row in the site's `operations/monitoring.md`. Durations are in seconds and sizes in bytes (`By`).
- **Migrations.** Part A adds `0018_backfill_ranges`, Part B adds `0019_backfill_throttle`. Both are additive and backward-readable. 0018 moves each non-terminal backfill's cursor into range 0, so a 4a backfill in flight across the upgrade resumes where it was. The upgrade test (Task A1) restores the 12c fixture `shared-log-0016.sql.gz`, which holds a backfill killed mid-way, migrates it, and resumes it.
- **No benchmarks on GitHub runners.** The local measurement (Task B7) runs only on a quiet host, with the 1-minute load checked before each run. Otherwise it is deferred and recorded as such. No release tag and no version bump.
- **Repo conventions.** `just ci` stays green. Docker tests are `#[ignore]` with `WALLE_TEST_PG` (default 17), and each part's final task reruns its suites on 15 and 19. Commits are conventional, from the repo's noreply author, and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Do not merge, push or open a PR (the coordinator squash-merges). Do not reference any other organization. Docs go on the site (`site/`), not the README. Do not edit `crates/bin/walle/tests/e2e.rs`, the NATS tests or testkit, the Dockerfile, or the screenshots (the cleanup session owns them).

## Review Focus

1. **A follow-up never reorders a key.** When a key is evicted, re-read and evicted again while its stream changes keep arriving, the sink must see the key's changes in commit order, with each `read` row between the changes its snapshot saw and the ones it did not. (A3 `followup_reevicted_key_keeps_order`; A6 `e2e_toast_followup_delivers_unchanged_toast`)
2. **Range bounds under a non-default collation, with stale statistics.** On a table whose text key column has `COLLATE "C"`, ANALYZEd before half its rows were replaced, every row must arrive exactly once per successful pass (no gap at a bound, no row in two ranges). (B1 `ranges_cover_every_row_once_with_c_collation_and_stale_stats`)
3. **A rewrite during a `ctid` backfill.** A `VACUUM FULL` between two chunks must not lose a row. The backfill restarts its ranges, and the final state at the sink equals the source. (B6 `vacuum_full_mid_ctid_backfill_loses_nothing`)
4. **The source is under DDL pressure.** An `ALTER TABLE` that waits behind a chunk's `ACCESS SHARE` lock must not be stuck behind the backfill for longer than one throttle interval plus the cancel. (B3 `waiting_ddl_cancels_the_blocking_chunk`)
5. **Failover with parallel ranges in flight.** Killing or stalling the reader leader while four ranges have pending chunks must not lose or duplicate log entries beyond at-least-once re-copies, and must keep per-key order. Every range must resume from its own durable cursor. (B5 `backfill_chaos`)

---

# Part A (4b): completeness

### Task A1: Range-shaped backfill state, key strategy and follow-up set in the store (migration 0018)

**Files:**
- Create: `crates/log-sql/migrations/0018_backfill_ranges.sql`
- Modify: `crates/core/src/backfill.rs`, `crates/log-sql/src/backfills.rs`, `crates/testkit/src/` (the `MemoryBackfills` file; find it with `grep -rn "impl BackfillStore" crates/testkit`), the backfill conformance suite (same `grep` for its location), and `crates/log-sql/tests/shared_log_upgrade.rs` (one new test)
- Test: conformance (memory in `just ci`; Postgres ignored), `shared_log_upgrade.rs::backfill_cursor_moves_to_range_zero`

**Interfaces — Produces** (in `walle_core::backfill`):
```rust
pub enum KeySource { PrimaryKey, ReplicaIdentity, Declared, Ctid }  // serde snake_case; Ctid used by Part B
pub struct FollowUp { pub key: Vec<Option<String>>, pub attempts: u32 }
pub struct RangeSpec { pub no: u32, pub lo: Option<String>, pub hi: Option<String> } // text of the first key column, or a block number for Ctid; None = open end
pub struct RangeState { pub spec: RangeSpec, pub cursor: Option<Vec<Option<String>>>, pub exhausted: bool,
    pub followups: Vec<FollowUp>, pub rows: u64, pub chunks: u64, pub evicted: u64, pub gave_up: u64,
    pub filenode: Option<u64> /* Ctid only */ }
pub struct StartPlan { pub key_source: KeySource, pub key_columns: Vec<String>, pub ranges: Vec<RangeSpec>, pub filenode: Option<u64> }
// NewBackfill gains: pub key: Option<Vec<String>>, pub parallelism: Option<u32>
// Backfill gains: key: Option<Vec<String>>, parallelism: Option<u32>, key_source: Option<KeySource>,
//   key_columns: Option<Vec<String>>, ranges: Vec<RangeState>, gave_up: u64
// Backfill.cursor stays: range 0's cursor while there is exactly one range, else None.
pub struct ChunkDone { pub cursor: Option<Vec<Option<String>>> /* None: a follow-up chunk */, pub rows: u64,
    pub evicted: u64, pub last: bool, pub requeue: Vec<FollowUp>, pub settled: Vec<Vec<Option<String>>>, pub gave_up: u64 }
trait BackfillStore {
    // changed: start takes the plan; if ranges already exist (a resume or another leader's plan), they win and are returned
    async fn start(&self, id: &str, estimated_rows: Option<u64>, plan: StartPlan) -> Result<Backfill, BackfillError>;
    // changed: per range
    async fn chunk_done(&self, id: &str, range: u32, done: ChunkDone) -> Result<Backfill, BackfillError>;
    // new (Part B uses it; Part A only tests it): every range back to its lo with no cursor or follow-ups, new filenode; counters kept
    async fn restart_ranges(&self, id: &str, filenode: Option<u64>) -> Result<Backfill, BackfillError>;
}
```
Rules the signatures do not fix:
- `chunk_done` is a single transaction. It appends `requeue` to the range's follow-ups (replacing an entry with the same key, keeping the higher `attempts`), removes `settled` keys, sets the cursor when it is `Some`, sets `exhausted` from `last`, and adds the counts to the range *and* to the backfill row. The backfill becomes `Completed` when every range is exhausted with no follow-ups.
- The follow-up set is capped per range at `MAX_FOLLOWUPS = 50_000` keys. Entries over the cap are counted as `gave_up` at once, with the reason logged by the manager. The cap bounds the jsonb row.
- `start` inserts ranges with `ON CONFLICT DO NOTHING`, so the first writer's plan wins. It records `key_source`, `key_columns` and the filenode only when it inserts.
- The 0018 migration creates `walle.backfill_ranges (backfill_id text REFERENCES walle.backfills(id) ON DELETE CASCADE, range_no int, lo text, hi text, cursor jsonb, exhausted bool, followups jsonb NOT NULL DEFAULT '[]', rows bigint, chunks bigint, evicted bigint, gave_up bigint, filenode bigint, PRIMARY KEY (backfill_id, range_no))`. It adds `key text[]`, `parallelism int`, `key_source text`, `key_columns text[]` and `gave_up bigint NOT NULL DEFAULT 0` to `walle.backfills`. For every `pending` or `running` backfill with a cursor, it inserts range 0 with that cursor, `key_source 'primary_key'`, and `key_columns` left NULL. NULL key columns mean "resolve the PK again at the next chunk", which is 4a's behaviour.

- [ ] **Step 1: Write failing conformance tests** (memory and Postgres):
  - `start_records_the_plan_once`: two `start` calls with different plans; the second returns the first plan's ranges.
  - `chunk_done_per_range_completes_only_when_all_ranges_are_settled`: two ranges; range 0 `last` → still Running; range 1 `last` with a requeue → Running; a follow-up `chunk_done` that settles the key → Completed.
  - `requeue_keeps_the_higher_attempts_and_cap_gives_up`: requeue `k` at 1, then at 2 → one entry with 2; `MAX_FOLLOWUPS + 3` keys → `gave_up == 3` on the range and the backfill.
  - `followups_survive_a_reload`: after `chunk_done` with a requeue, `get` returns them, in key order as inserted.
  - `restart_ranges_clears_cursors_and_followups_keeps_counts`.
  - `chunk_done_on_a_terminal_backfill_is_invalid_transition` (unchanged contract, now per range).
  - `shared_log_upgrade.rs::backfill_cursor_moves_to_range_zero`: restore the 0016 fixture, migrate, `get` the killed-mid-way backfill. Expect one range, no 0 with the old cursor, `Backfill.cursor` equal to it, and `key_columns == None`.
- [ ] **Step 2: Run** `cargo test -p walle-testkit backfill` and `WALLE_TEST_PG=17 cargo test -p walle-log-sql --test backfills_postgres --test shared_log_upgrade -- --ignored` (adjust the test target names to the existing ones). Expected: FAIL.
- [ ] **Step 3: Implement** the types, the migration, `PgBackfills` and `MemoryBackfills`. Update every caller of `start` and `chunk_done` to the new signatures (manager: range 0 and `StartPlan { key_source: PrimaryKey, key_columns: <resolved>, ranges: vec![RangeSpec { no: 0, lo: None, hi: None }], filenode: None }`). Behaviour stays 4a's. Update the API's `BackfillView` mapping so `cursor` still comes from `Backfill.cursor`.
- [ ] **Step 4: Run** `just ci` and the Step 2 commands. Expected: PASS. Also run the existing `backfill_manager` ignored suite: `WALLE_TEST_PG=17 cargo test -p walle-source-postgres --test backfill_manager -- --ignored`. Expected: PASS, unchanged.
- [ ] **Step 5: Commit** `feat(backfill): per-range backfill state with follow-up sets (migration 0018)`.

### Task A2: Idle frontier: insert-LSN normalization (verify first) and `wal_sender_timeout` guidance

**Files:**
- Modify: `crates/sources/postgres/src/backfill/chunk.rs` (`read_in_transaction` reads `wal_block_size` and `wal_segment_size` once per connection, cached on the `SourceConn`), `crates/sources/postgres/src/backfill/manager.rs` (`PgSourceConn`)
- Create: `crates/sources/postgres/src/backfill/lsn.rs`
- Test: in `lsn.rs`; `crates/sources/postgres/tests/backfill_idle.rs` (new, ignored)
- Docs: `site/src/content/docs/operations/backfills.md` ("Idle sources"), `site/src/content/docs/sources/postgres.md`

**Interfaces — Produces:**
```rust
/// The smallest LSN every record that ends at or before `insert` also ends at or before: `insert`,
/// unless it sits exactly after a page header (24 bytes, 40 on a segment's first page), then the page start.
pub(crate) fn record_end_bound(insert: u64, block_size: u64, segment_size: u64) -> u64;
```
`ChunkRead.insert_lsn` keeps the raw value for logs and metrics. The insertion rule uses `record_end_bound(..)`.

- [ ] **Step 1: Write the failing Docker test** `backfill_idle.rs::chunk_after_wal_switch_on_an_idle_cluster_is_dispatched`. Use a source container whose cluster hosts nothing else (the system DB on a second container). Create, publish and fill a 100-row table, wait for the slot to be confirmed, run `select pg_switch_wal()`, then start a backfill with `chunk_size: 1000`. Expect the backfill `Completed` within 90 s, which is less than three idle keepalive intervals. Also assert the precondition the fix rests on: `pg_current_wal_insert_lsn() - pg_current_wal_flush_lsn() = 40` right after the switch.
- [ ] **Step 2: Run** `WALLE_TEST_PG=17 cargo test -p walle-source-postgres --test backfill_idle -- --ignored --nocapture`.
  - Expected: FAIL (the backfill never completes, and the chunk wait grows without bound in the log).
  - **If it passes**, the premise is wrong. Stop and report to the coordinator, keep only the test and the docs, and skip Step 3's code.
- [ ] **Step 3: Write unit tests** in `lsn.rs`, then implement:
  - `bound_is_identity_mid_page`;
  - `bound_drops_short_header` (offset 24 on a non-first page → page start);
  - `bound_drops_long_header_at_segment_start` (offset 40 at a segment start → segment start);
  - `bound_keeps_offset_24_on_a_segment_first_page` (24 on a first page is inside the long header, so it is not a record start, and the function returns it unchanged);
  - `bound_with_8k_and_32k_blocks` (a proptest over block sizes 8192 and 32768 and segment sizes 16 MiB and 1 GiB: the result is ≤ insert and ≥ insert − 40).
- [ ] **Step 4: Run** the unit tests and the Docker test. Expected: PASS. Also record in the test output the measured per-chunk wait on an idle cluster with the default `wal_sender_timeout` and with `ALTER SYSTEM SET wal_sender_timeout = '5s'` (set in the *test container*, not by walle). These numbers go to HANDOFF.
- [ ] **Step 5: Docs.** In "Idle sources": an idle cluster gives one keepalive per `wal_sender_timeout / 2`, so a backfill on a fully idle source runs about one chunk per keepalive. Lowering `wal_sender_timeout` for walle's replication role (`ALTER ROLE ... SET`) or server-wide shortens the wait. That is an operator choice with its own trade-off, a shorter timeout for detecting a dead walsender. walle does not change it. In `sources/postgres.md`, link to that paragraph.
- [ ] **Step 6: Commit** `fix(backfill): a chunk after a page or segment boundary no longer waits for WAL that never comes`.

### Task A3: Follow-up chunks for evicted keys with partial images (most capable model)

**Files:**
- Modify: `crates/sources/postgres/src/backfill/reconcile.rs`, `crates/sources/postgres/src/backfill/chunk.rs` (point mode), `crates/sources/postgres/src/backfill/manager.rs`, `crates/telemetry/src/instruments.rs`
- Test: in-module (`reconcile.rs`, `manager.rs` with the fake reader), `crates/sources/postgres/tests/backfill_manager.rs` (ignored, new cases)

**Interfaces — Consumes:** Task A1 (`ChunkDone`, `FollowUp`, `RangeState`). **Produces:**
```rust
// reconcile.rs
// Window.touched becomes HashMap<Bytes, Vec<Touch>>; struct Touch { xid: u64, partial: bool }
pub(crate) enum Insert { Dispatched { emit: ChunkEmit, rows: u64, evicted: u64,
    /// Indexes (into the rows passed to try_insert) of evicted rows whose invisible changes include a partial update.
    refetch: Vec<usize> }, NotYet(Vec<ChunkRow>), Closed(Vec<ChunkRow>) }
// chunk.rs
pub enum ChunkScope<'a> { After(Option<&'a [Option<String>]>), Keys(&'a [Vec<Option<String>>]) }
// ChunkRequest: `after` is replaced by `scope: ChunkScope<'a>`; Keys ignores `limit` (the manager passes at most chunk_size keys)
// manager.rs
const FOLLOWUP_ATTEMPTS: u32 = 3;
```
Behaviour:
- `dispatch_stream` records `partial = change.op == Op::Update && change.changed_cols.is_some()`. A moved key's old-key entry is never partial.
- A keyset chunk's `refetch` rows become `requeue` entries with `attempts: 1`, persisted in that chunk's `chunk_done`.
- Before starting its next keyset read, a range with follow-ups reads one follow-up chunk of up to `chunk_size` keys, oldest first. The SQL is `... WHERE (<key cols>) IN ((<lit>::<type>, ...), ...) [AND filter] [AND row filter] ORDER BY <key cols>`. Its `chunk_done` has `cursor: None`. `settled` holds every key it asked for that was emitted, was absent (deleted or filtered out), or reached `FOLLOWUP_ATTEMPTS`. `requeue` holds its own `refetch` keys with `attempts + 1`, and `gave_up` counts the ones that reached the limit.
- Follow-up chunks take part in the cursor rule like keyset chunks. `chunk_done` calls stay in chunk order per range.
- Metric: `walle.backfill.followups` `{row}` with `source`, `table`, `outcome` = `queued | emitted | absent | requeued | gave_up`.

- [ ] **Step 1: Write failing reconciler tests:**
  - `partial_invisible_update_is_refetched`: S = 10:20:{}. Stream xid 25 is a partial update of key 1, and xid 26 a full update of key 2. A chunk with keys 1, 2, 3 is dispatched with `rows == 1`, `evicted == 2` and `refetch == [0]`.
  - `visible_partial_update_is_not_refetched`: a partial update with xid 5 (visible) → key not evicted, `refetch` empty.
  - `moved_key_old_image_is_not_refetched`.
  - `invisible_truncate_refetches_nothing`: everything is evicted, but `refetch` is empty, because the truncate removed the rows.
- [ ] **Step 2: Write failing manager tests** (fake reader, `MemoryBackfills`):
  - `refetch_keys_are_persisted_with_the_chunk_that_evicted_them`: the `chunk_done` for chunk 1 holds `requeue == [k1]` and moves the cursor.
  - `followup_chunk_runs_before_the_next_keyset_chunk_and_settles`: the fake reader sees `Keys([k1])` before `After(cursor)`, and the next `chunk_done` has `cursor: None` and `settled == [k1]`.
  - `followup_reevicted_key_keeps_order` (fake emitter records dispatch order, scripted stream): k1 is evicted by a partial update, the follow-up is evicted again by another partial update, and the second follow-up succeeds. Dispatch order for k1: stream u1, stream u2, read(k1). No `read` of k1 precedes a stream change its snapshot did not see.
  - `followup_gives_up_after_three_attempts`: `gave_up == 1`, then the backfill completes, and the metric records `gave_up`.
  - `absent_followup_key_settles`.
  - `followup_respects_the_filter`: the point SQL carries the backfill's filter (assert on the fake's request).
- [ ] **Step 3: Write the failing chunk SQL test** (ignored, real PG) `point_chunk_reads_exactly_the_named_keys_for_awkward_keys`. Reuse the 4a awkward-key table (composite, text, numeric, uuid, timestamptz). Ask for 7 existing keys and 2 absent ones, and get exactly the 7.
- [ ] **Step 4: Run** `cargo test -p walle-source-postgres backfill::` and the ignored test. Expected: FAIL.
- [ ] **Step 5: Implement.** The module docs of `reconcile.rs` and `manager.rs` gain the follow-up paragraph of "The ordering argument, extended" (A3), in prose.
- [ ] **Step 6: Run** the Step 4 commands and `just ci`. Expected: PASS.
- [ ] **Step 7: Commit** `feat(backfill): re-read evicted keys whose stream changes lacked unchanged TOAST columns`.

### Task A4: Key strategies: primary key, replica identity index, or a declared unique key

**Files:**
- Modify: `crates/sources/postgres/src/backfill/chunk.rs` (`key_columns` → `resolve_key`), `crates/sources/postgres/src/backfill/manager.rs` (`probe`, `StartPlan`), `crates/sources/postgres/src/source.rs` (initial snapshot table selection), `crates/bin/walle/src/backfill.rs` and `cli.rs` (`--key`), `crates/api/src/routes/backfills.rs` and `crates/api/src/ops/backfill.rs` (`key` in the request and view), `ui/src/pages/backfills/start-backfill-dialog.tsx` and `backfill-row.tsx`, plus their tests
- Test: in-module; `crates/sources/postgres/tests/backfill_manager.rs` (ignored); API route tests; vitest

**Interfaces — Consumes:** A1 (`KeySource`, `StartPlan`, `NewBackfill.key`). **Produces:**
```rust
pub(crate) struct ResolvedKey { pub source: KeySource, pub columns: Vec<(String /*attname*/, String /*format_type*/)>, pub index_oid: Option<u32> }
pub(crate) fn resolve_key(catalog: &CatalogTable, indexes: &[CatalogIndex], declared: Option<&[String]>) -> Result<ResolvedKey, ChunkError>;
pub enum ChunkError { /* NoPrimaryKey is replaced by */ NoKey(String /* the full operator-facing message */), KeyChanged(String), .. }
```
Resolution order and rules:
1. `declared` (from `--key a,b` / API `key: ["a","b"]`) must equal, in order, the key columns of a valid, non-partial, non-expression, immediate unique btree index whose columns are all `NOT NULL`. Otherwise `NoKey`, with a message naming the first failed condition.
2. The primary key.
3. The replica identity index (`relreplident = 'i'`, the index with `indisreplident`). Postgres already requires it to be unique, non-partial, immediate and over `NOT NULL` columns.
4. Otherwise `NoKey`: "table s.t has no primary key or replica identity index; declare a unique key with --key <columns> (a unique index over NOT NULL columns)". From Part B on, a `REPLICA IDENTITY FULL` table resolves to `Ctid` instead (Task B6).
- The resolved key is stored by `start` (`key_source`, `key_columns`). Every chunk resolves the key again at its snapshot. A different result (the index was dropped, or the PK changed) ends the chunk with `KeyChanged`, which retries like a schema mismatch and then fails the backfill with the message. A range with `key_columns == None` (migrated from 4a) records its resolution on its next chunk.
- The initial snapshot includes tables that resolve by rule 2 or 3. Others are skipped with one WARN listing them (today: skipped silently when there is no PK).

- [ ] **Step 1: Write failing unit tests** for `resolve_key` over synthetic catalogs:
  - `pk_wins_without_declaration`;
  - `replica_identity_index_is_used_without_pk`;
  - `declared_key_must_match_a_unique_not_null_index`, with one case each: a nullable column, a partial index, an expression index, a deferrable index, a non-unique index, and the right columns in the wrong order;
  - `declared_key_overrides_pk_when_valid`;
  - `no_key_message_names_the_fix`.
- [ ] **Step 2: Write failing ignored tests** (real PG):
  - `backfill_without_pk_via_replica_identity_index_lands_once_in_order`: 5,000 rows, concurrent updates, the 4a order check.
  - `declared_key_backfill_lands_once`;
  - `dropped_key_index_fails_the_backfill_with_reason`;
  - `initial_snapshot_includes_identity_index_tables_and_warns_about_others`.
- [ ] **Step 3: Write failing surface tests:**
  - API: `start_with_key_round_trips` (`key` in the request, `key_source` and `key_columns` in the view; OpenAPI regenerated);
  - CLI parse: `backfill start --key a,b`;
  - vitest: the dialog sends `key` when filled, and the row shows the key source.
- [ ] **Step 4: Run** the unit, ignored, API and `just ui-check` tests. Expected: FAIL.
- [ ] **Step 5: Implement.**
- [ ] **Step 6: Run** the Step 4 tests and `just ci`. Expected: PASS.
- [ ] **Step 7: Commit** `feat(backfill): backfill tables without a primary key through their replica identity index or a declared unique key`.

### Task A5: Byte-based chunk sizing

**Files:**
- Create: `crates/sources/postgres/src/backfill/sizing.rs`
- Modify: `chunk.rs` (`ChunkRead.bytes`: the sum of the received text lengths of the replicated columns), `manager.rs`, `crates/bin/walle/src/config.rs` (`chunk_bytes`), `crates/telemetry/src/instruments.rs`
- Test: in `sizing.rs` (proptest), `config.rs` tests, `manager.rs` fake-reader test

**Interfaces — Produces:**
```rust
pub(crate) struct ChunkSizer { /* per range */ }
impl ChunkSizer {
    pub fn new(target_bytes: u64, max_rows: u32) -> Self;  // first limit: min(max_rows, START_ROWS = 100)
    pub fn limit(&self) -> u32;
    pub fn observe(&mut self, rows: u32, bytes: u64);       // EWMA (alpha 0.5) of bytes per row
}
// BackfillConfig gains chunk_bytes: u64 (default 8 MiB); chunk_size keeps its meaning as the row cap (default 5000)
```
- Next limit = `clamp(target_bytes / ewma_bytes_per_row, 1, max_rows)`, growing at most ×4 per chunk and shrinking at once. A chunk with 0 rows leaves the limit unchanged. Redos keep the sizer. Follow-up chunks use the same limit for their key count.
- Config: `chunk_bytes`, a size string such as `8MiB` or a byte count, allowed from 64 KiB to 1 GiB; its errors name `backfill.chunk_bytes`.
- Metric: `walle.backfill.chunk.bytes` (histogram, `By`, `source`).

- [ ] **Step 1: Write failing tests:**
  - `starts_small_then_grows_by_at_most_4x`: 100 → 400 → 1600 → 5000 for 100-byte rows with an 8 MiB target and a 5000 cap.
  - `wide_rows_shrink_at_once`: after a chunk of 100 rows × 1 MiB, the limit is 8.
  - `limit_never_exceeds_cap_or_drops_below_one` (proptest);
  - `empty_chunk_keeps_limit`;
  - config tests for `chunk_bytes` parsing and its bounds;
  - manager `read_limits_follow_the_sizer` (the fake reader sees limits 100, 400, …).
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres backfill::sizing backfill::manager` and `cargo test -p walle config::`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the Step 2 commands and `just ci`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(backfill): size chunks by bytes with a row cap`.

### Task A6: Part A end-to-end, docs, version matrix (most capable model for the tests)

**Files:**
- Create: `crates/bin/walle/tests/backfills_part2.rs`, `crates/bin/walle/tests/common/order.rs` (a copy of `assert_backfill_order`, generalized to any key type and with a `full_image` check)
- Modify: `site/src/content/docs/operations/backfills.md`, `site/src/content/docs/limitations.md` (Backfills), `site/src/content/docs/operations/monitoring.md`, `site/src/content/docs/reference/cli.md`, the generated configuration reference, `examples/walle.yaml`, `HANDOFF.md` (a "Backfills part 2: 4b" section), and `CHANGELOG` (only if the repo regenerates it in a docs commit, as it did after 12c)
- Test: the e2e file

- [ ] **Step 1: Write the e2e tests** (each with its own containers; single mode):
  - `e2e_toast_followup_delivers_unchanged_toast`: a table with a 20 KiB `text` column (TOASTed, default identity) and 20k rows. Writers run partial updates (non-TOAST column only) on random keys while a backfill with `chunk_size 500` runs. At the end, every key's last delivered image has the TOAST column equal to the source, except keys reported as `gave_up`, which the test lists and caps at 1 % with a printed count. `assert_backfill_order` holds, and the follow-up metric shows `emitted > 0`.
  - `e2e_backfill_without_pk_uses_replica_identity_index`.
  - `e2e_idle_cluster_backfill_completes` (Task A2's scenario through the binary, with the system DB on its own container).
  - `e2e_wide_rows_stay_within_chunk_bytes`: 2,000 rows of 1 MiB, `chunk_bytes: 8MiB`. The largest observed chunk is ≤ 4 × 8 MiB (the first growth step), and the process's RSS growth during the backfill is < 256 MiB.
  - `e2e_source_db_untouched_by_part2`: the 4a catalog diff, extended with slots, extensions, policies, roles and role settings, before and after a declared-key backfill, a follow-up-heavy backfill and the idle case.
- [ ] **Step 2: Run** `WALLE_TEST_PG=17 cargo test -p walle --test backfills_part2 -- --ignored`. Expected: PASS. Fix the owning task's code, not the test, when a guarantee fails.
- [ ] **Step 3: Write docs:**
  - `backfills.md`: "Tables without a primary key", "Unchanged TOAST columns and follow-ups" (what `gave_up` means), "Chunk size" (`chunk_bytes`), and the updated "Idle sources";
  - `limitations.md`: the give-up residual, and that the declared key must be a unique index;
  - `monitoring.md`: the new instruments.
- [ ] **Step 4: Run the matrix.** `just ci`, `cargo deny check advisories licenses sources`, `cargo +1.95 check --workspace --locked`, `just ui-check`, `just docs-check`, then `cargo test --workspace --no-fail-fast -- --ignored` on PG 17, 15 and 19, one version at a time. Record the times and counts in HANDOFF.
- [ ] **Step 5: Commit** `test(backfill): part 2 (4b) end-to-end suite and docs`. Report to the coordinator and **stop: merge point for Part A.**

---

# Part B (4c): throughput and load

Part B starts from `main` after Part A's squash-merge. Its Phase 1 approval is part of this plan, but the coordinator may ask for a re-check of B-task interfaces against what Part A actually merged.

### Part B pre-flight amendments (2026-12-05, after Part A merged as f726b10)

Part A changed interfaces the B tasks were written against. Rulings, binding on every B task:
- **Per-range state lives in one runner.** Part A's `Chunks` (manager.rs) already carries per-table state that B2 must make per *range*: the cursor and `exhausted`, the `ChunkSizer` (A5), the follow-up set and the in-flight follow-up keys (A3), the redo and backoff, the key re-check and `record_key` (A4), and the give-up WARN and metric after a durable `chunk_done` (A7). B2's `RangeRun` owns all of these per range. Follow-ups stay per range, as the store already keeps them (`RangeState.followups`).
- **Key resolution is `key.rs::resolve_key`.** B1 consumes `ResolvedKey` from there. B6 extends it: a `REPLICA IDENTITY FULL` table with no usable unique key resolves to `KeySource::Ctid` instead of `NoKey`. The other refusals stay: changes that carry no key, and a column list that omits identity columns (`check_identity_published`).
- **Empty plans are refused.** `StartPlan` with no ranges is rejected by both stores (Part A minor: an empty first plan was not first-writer-wins). This goes in B1, with a conformance test.
- **Redo of a follow-up chunk** gets the manager test Part A deferred: an abandoned follow-up is redone with its keys kept and no attempt added. This goes in B2.
- **Partitioned tables** get one ignored integration test in B2: a partitioned table published without and with `publish_via_partition_root`, backfilled with parallelism 2, landing once and in order.
- **No Linux memory measurement and no benchmarks on GitHub runners.** B7's local measurement runs only on a quiet host, otherwise it is deferred.

### Task B0: Part A follow-ups: fail-closed publication lookup, one order checker

**Files:**
- Modify: `crates/sources/postgres/src/seed.rs` (`read_publication`: look up each table's published columns by oid, not by schema and table name), `crates/sources/postgres/src/source.rs` (initial-snapshot selection), `crates/bin/walle/tests/e2e.rs` and `crates/bin/walle/tests/common/order.rs`
- Test: `seed.rs`/`source.rs` unit tests; `crates/sources/postgres/tests/` (ignored); e2e compile

- The initial-snapshot column-list lookup joins `pg_publication_tables` to `pg_class` on the table's oid (or uses `pg_get_publication_tables(pubname)` directly by `relid`). A table whose published columns cannot be found is skipped and listed in the existing WARN ("published columns unknown"); never treated as fully published.
- `assert_backfill_order` exists once, in `tests/common/order.rs` (generic over the key). `e2e.rs` uses it, its local copy is deleted, and every e2e that called the old one passes unchanged.

- [ ] **Step 1: Write failing tests:**
  - `initial_snapshot_skips_tables_whose_published_columns_are_unknown` (unit, synthetic catalog);
  - an ignored PG test where a table is renamed between the oid query and the column lookup is not practical, so pin the oid join with a test that a table published with a column list under a quoted mixed-case name gets the right columns.
- [ ] **Step 2: Run** the tests. Expected: FAIL.
- [ ] **Step 3: Implement.** Delete the duplicate checker and point `e2e.rs` at `common::order`.
- [ ] **Step 4: Run** `just ci` and `WALLE_TEST_PG=17 cargo test -p walle --test e2e --test backfills_part2 -- --ignored backfill`. Expected: PASS.
- [ ] **Step 5: Commit** `fix(backfill): look up published columns by oid; one backfill order checker`.

### Task B1: Range planning from `pg_stats` (most capable model)

**Files:**
- Create: `crates/sources/postgres/src/backfill/ranges.rs`
- Modify: `manager.rs` (`start` computes the plan), `crates/bin/walle/src/config.rs` (`parallelism`, `min_rows_per_range`)
- Test: in-module and `crates/sources/postgres/tests/backfill_ranges.rs` (ignored)

**Interfaces — Consumes:** A1 (`RangeSpec`, `StartPlan`), A4 (`ResolvedKey`). **Produces:**
```rust
pub(crate) async fn plan_ranges(conn: &mut PgConnection, table_oid: u32, key: &ResolvedKey,
    parallelism: u32, estimated_rows: Option<u64>, min_rows_per_range: u64) -> Result<Vec<RangeSpec>, ChunkError>;
pub(crate) fn range_predicate(spec: &RangeSpec, first_key: &(String, String /*format_type*/), collation: Option<&str>) -> Option<String>;
// BackfillConfig gains parallelism: u32 (default 1, 1..=64), min_rows_per_range: u64 (default 100_000)
// NewBackfill.parallelism (A1) overrides the config per backfill
```
- Effective ranges `n = min(parallelism, estimated_rows / min_rows_per_range)`, at least 1. `n == 1` gives the single open range, with no `pg_stats` read.
- Bounds: `histogram_bounds` of the first key column from `pg_stats` (`schemaname`, `tablename`, `attname`, and `inherited = false`), cast through text to the column's type, n − 1 evenly spaced picks. Then a single source query sorts and deduplicates them with `ORDER BY v COLLATE <column collation>` and checks `lag(v) < v` for every row. With no stats, or a failed check, the plan is one range, with an INFO log naming the reason.
- `range_predicate` gives `(k1 >= lo::type) AND (k1 < hi::type)`, with `COLLATE` set to the column's collation when it is collatable. The chunk SQL ANDs it with the keyset bound, the filter and the row filter.

- [ ] **Step 1: Write failing unit tests:**
  - `predicate_open_ends`;
  - `predicate_quotes_and_casts_like_the_keyset_bound`;
  - `n_respects_min_rows_per_range`;
  - `one_range_without_stats`.
- [ ] **Step 2: Write failing ignored tests:**
  - `ranges_cover_every_row_once_with_c_collation_and_stale_stats`: a text key with `COLLATE "C"`, 200k rows, ANALYZE, then delete half and insert 100k new keys sorting outside the old histogram. Read every range to the end with `chunk_size 997`, and every key appears exactly once.
  - `ranges_for_int_uuid_timestamptz_and_composite_keys` (the same check);
  - `duplicate_histogram_bounds_collapse`;
  - `never_analyzed_table_gets_one_range`.
- [ ] **Step 3: Run** the tests. Expected: FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** the tests and `just ci`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(backfill): split a table into key ranges from its statistics`.

### Task B2: Parallel range execution with a per-source connection budget (most capable model)

**Files:**
- Modify: `manager.rs` (split `Chunks` into a per-range `RangeRun`; the table task drives several), `crates/bin/walle/src/config.rs` (`max_connections`), telemetry
- Test: in-module fake-reader tests; `backfill_manager.rs` (ignored)

**Interfaces — Consumes:** B1, A1 to A5. **Produces:**
```rust
// BackfillConfig gains max_connections: u32 (default 4, 1..=64): chunk reads in flight across the source's tables and ranges
pub(crate) struct ReadPermits { /* tokio::sync::Semaphore plus a pool of idle Box<dyn SourceConn>, at most max_connections */ }
impl ReadPermits { pub async fn acquire(&self) -> ReadPermit; pub fn set_limit(&self, n: u32) /* the throttle's knob, Task B3 */ }
```
- Each range runs 4a's pipeline: its own cursor, sizer, pending queue (≤ `max_pending_chunks`), redo and backoff. A range's redo never drops another range's pending chunks.
- A permit is held from the chunk transaction's `BEGIN` to its commit. It is released before the frontier wait, so a waiting chunk holds no source connection.
- Lease loss, cancel and shutdown stop every range of the table, as 4a does for one. `fail` from any range fails the backfill (fenced).
- Validation: `parallelism ≤ max_connections` per source.
- Metric: `walle.backfill.ranges.active` (gauge, `source`); every existing chunk instrument gains a `range` attribute only when the backfill has more than one range (no new attribute for 4a-shaped runs).

- [ ] **Step 1: Write failing fake-reader tests:**
  - `ranges_read_concurrently_up_to_max_connections`: 4 ranges and 2 permits, so at most 2 reads overlap.
  - `range_redo_leaves_other_ranges_alone`;
  - `waiting_chunk_releases_its_permit`;
  - `cursor_per_range_moves_over_its_own_durable_prefix`;
  - `lease_loss_stops_every_range_without_writes`;
  - `cancel_closes_every_range_window`.
- [ ] **Step 2: Write failing ignored tests:**
  - `parallel_ranges_land_once_in_order_under_writes`: 100k rows, parallelism 4, 4 writers, the order check.
  - `reader_restart_resumes_each_range_from_its_cursor`.
- [ ] **Step 3: Run** the tests. Expected: FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** the tests and `just ci`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(backfill): read key ranges of one table in parallel`.

### Task B3: Adaptive throttling controller (most capable model)

**Files:**
- Create: `crates/sources/postgres/src/backfill/throttle.rs`
- Modify: `manager.rs` (the scheduler polls signals on its aux connection every `throttle.interval` and sets `ReadPermits::set_limit`), `crates/bin/walle/src/config.rs` (`backfill.throttle`), telemetry, `crates/log-sql/migrations/0019_backfill_throttle.sql` and `crates/log-sql/src/backfills.rs` (`record_throttle`)
- Test: in-module (pure controller on a paused clock), `crates/sources/postgres/tests/backfill_throttle.rs` (ignored)

**Interfaces — Produces:**
```rust
pub struct ThrottleConfig { pub enabled: bool /* true */, pub interval: Duration /* 5s */,
    pub max_slot_lag: Option<u64> /* 1 GiB */, pub max_active_backends: Option<u32> /* None */,
    pub max_lock_waiters: Option<u32> /* 5 */, pub max_query_age: Option<Duration> /* None */,
    pub max_log_backlog: Option<f64> /* 0.5 of the source's block limit */, pub max_replay_lag: Option<Duration> /* None (D11) */,
    pub yield_to_ddl: bool /* true */ }
pub struct Signals { pub slot_lag: Option<u64>, pub active_backends: Option<u32>, pub lock_waiters: Option<u32>,
    pub longest_query: Option<Duration>, pub replay_lag: Option<Duration>, pub log_backlog: Option<f64>, pub log_blocked: bool, pub ddl_waiting_on: Vec<i32 /* our pids */> }
pub enum ThrottleState { Running, Throttled { reasons: Vec<&'static str> }, Paused { reasons: Vec<&'static str> } }
pub(crate) struct Controller { /* AIMD */ }
impl Controller { pub fn new(max: u32) -> Self; pub fn step(&mut self, s: &Signals, cfg: &ThrottleConfig) -> (u32 /*limit*/, ThrottleState); }
// BackfillStore gains: async fn record_throttle(&self, source: &SourceId, state: &ThrottleView) -> Result<(), BackfillError>;  // upsert, written only on change
```
- **Signals**, from one source query per interval on the aux connection:
  - `slot_lag` = `pg_current_wal_lsn() - confirmed_flush_lsn` of walle's slot;
  - `active_backends` = active client backends, excluding walle's own by `application_name`;
  - `lock_waiters` = sessions with `wait_event_type = 'Lock'`;
  - `longest_query` = the oldest `query_start` of an active, non-walle client backend;
  - `replay_lag` = the largest `replay_lag` in `pg_stat_replication` (physical standbys), read only when `max_replay_lag` is set;
  - `ddl_waiting_on` = walle chunk pids that appear in `pg_blocking_pids()` of any waiting session.
  - `log_backlog` comes from `LogRetention::usage` plus `evaluate_backlogs` for the source's groups (one system-DB query per interval). `log_blocked` comes from the `BlockMap`.
  - A signal the role cannot see (NULL rows without `pg_read_all_stats`) is `None`, never zero. That is logged once and counted (`walle.backfill.throttle.signal_unavailable`).
- **Control.** `log_blocked` gives `Paused` (limit 0). Any signal over its limit halves the limit (floor 0 gives `Paused`, otherwise `Throttled`). Every signal below 80 % of its limit for one interval adds 1, up to `max_connections`. `max_rows_per_second` stays a hard ceiling on top.
- **Yield to DDL.** When `yield_to_ddl` is on and `ddl_waiting_on` is non-empty, the manager cancels those chunk reads: it drops the read future, and `begin_with` rolls back on drop. The connection is then closed, which ends the query server-side. The affected ranges redo after backoff, and the limit drops to 0 for one interval. walle only ever cancels its own connections.
- **Visibility.**
  - Metrics: `walle.backfill.throttle.limit` (gauge, `source`), `walle.backfill.throttle.events` (counter, `source`, `signal`), and `walle.backfill.throttle.state` (gauge 0/1/2, `source`).
  - Storage: migration 0019 adds `walle.backfill_throttle (source_id PK, state, reasons text[], limit int, max int, updated_at)`, so the API process can show it in distributed mode.

- [ ] **Step 1: Write failing controller tests:**
  - `blocked_log_pauses`;
  - `over_limit_halves_then_recovers_additively`;
  - `unavailable_signal_is_ignored_not_zero`;
  - `max_rows_per_second_still_caps`;
  - `state_reasons_name_the_signals`.
- [ ] **Step 2: Write failing ignored tests:**
  - `slot_lag_throttles_and_recovers`: stop the worker so the slot lags past a 1 MiB test limit, see the limit drop and recover after the worker resumes.
  - `waiting_ddl_cancels_the_blocking_chunk`: a chunk with `pg_sleep` in its filter, and `ALTER TABLE ... ADD COLUMN` in another session. The ALTER completes within `interval + 2 s`, and the backfill still completes.
  - `signals_without_pg_monitor_are_unavailable`: an unprivileged role.
- [ ] **Step 3: Run** the tests. Expected: FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** the tests and `just ci`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(backfill): adaptive throttling from slot lag, source load and walle's own backlog`.

### Task B4: Surface: ranges, parallelism and throttle in the API, UI and CLI

**Files:**
- Modify: `crates/api/src/routes/backfills.rs`, `crates/api/src/ops/backfill.rs`, `crates/api/src/openapi.rs`, the source status route (`SourceStatus.backfill_throttle`), `crates/bin/walle/src/backfill.rs` and `cli.rs`, `ui/src/pages/backfills/*`, the sources page component that shows `SourceStatus`
- Test: API route tests, CLI tests, vitest

- `BackfillView` gains:
  - `parallelism`;
  - `ranges: [{ no, lo, hi, exhausted, rows, chunks, evicted, followups, gave_up }]`;
  - `followups` (pending, summed);
  - `gave_up`.

  `StartBackfillRequest` gains `parallelism`. `SourceStatus` gains `backfill_throttle: { state, reasons, limit, max, updated_at } | null`.
- `walle backfill status` prints a range table when there is more than one range, and the source's throttle line. `walle backfill start --parallelism N`.
- UI: the backfill row expands to the range table with per-range progress. A throttle badge (Running, Throttled with reasons, or Paused with reasons) shows on the backfills page and the source card. The start dialog has a "Parallel ranges" field.

- [ ] **Step 1: Write failing tests**:
  - API `view_lists_ranges_and_throttle`;
  - `start_with_parallelism_validates_bounds` (0 and 65 give 400 with a field-named message);
  - CLI `status_prints_ranges`;
  - vitest for the expanded row and the badge.
- [ ] **Step 2: Run** `cargo test -p walle-api`, `cargo test -p walle cli::` and `just ui-check`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the Step 2 commands and `just ci`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(backfill): show ranges and throttling in the API, UI and CLI`.

### Task B5: Chaos: parallel ranges with reader failover (most capable model)

**Files:**
- Create: `crates/bin/walle/tests/backfill_chaos.rs` (Kafka feature not needed; webhook `at_least_once` only)
- Modify: `crates/bin/walle/tests/common/order.rs` (from Task A6) if a helper is missing

- Topology: distributed mode, 2 readers, 2 workers, 1 system DB, and a source with a 300k-row table (int PK and a 4 KiB TOASTed column).
- Load: 6 writers doing a mix of full updates, partial updates, inserts and deletes over 90 s. A backfill with `parallelism 4`, `max_connections 4` and `chunk_bytes 1MiB` runs during it.
- Events every 5 to 10 s: kill the reader leader (`kill -9`), stall it (`SIGSTOP` for `lease_ttl + 3 s`), or SIGTERM a worker. Seeded and replayable with `WALLE_CHAOS_SEED`.
- Checks:
  - the backfill `Completed`;
  - every source row's final state is delivered;
  - per-key order as in 12a's D10 checker (`assert_backfill_order`);
  - no duplicate log entries per writer position;
  - every range's cursor moved only forward across leaders, which the test reads from `walle.backfill_ranges` once per second;
  - TOAST complete except keys reported `gave_up`.

- [ ] **Step 1: Write the test.**
- [ ] **Step 2: Run** it 3 times on PG 17, once on 15 and once on 19. Expected: PASS every run. Record the runs, events and times in HANDOFF.
- [ ] **Step 3: Mutation check.** Temporarily make `range_predicate` use `<=` for `hi` and confirm the test fails (duplicate rows are allowed, so assert per range that no key was read by two ranges in one pass). Revert.
- [ ] **Step 4: Commit** `test(backfill): chaos with parallel ranges and reader failover`.

### Task B6: `REPLICA IDENTITY FULL` tables without a unique key: `ctid` ranges (most capable model; **owner** D14)

> **Superseded (2026-12-05): D14 dropped by the owner.** Implemented, then reverted (61827eb): identical rows in a keyless FULL table share one group key and collapse on eviction, and a stale leader's unfenced `chunk_done` after another leader's restart can skip pages. Keyless FULL tables are refused; only the D15 pin test remains. See the decisions file's Part B execution record.

**Files:**
- Modify: `chunk.rs` (`ChunkScope::Pages { from: u32, to: Option<u32> }`, a `filenode` read after the select), `ranges.rs` (page ranges from `pg_relation_size / block_size`), `manager.rs` (a filenode mismatch calls `restart_ranges`), `crates/sources/postgres/src/convert.rs` (FULL old-image fill, conditional, see Step 1)
- Test: `crates/sources/postgres/tests/backfill_ctid.rs` (ignored), in-module

- Key resolution rule 4 (A4) becomes: `relreplident = 'f'` and no usable unique key gives `KeySource::Ctid`. Chunks read `WHERE ctid >= '(from,0)'::tid AND ctid < '(to,0)'::tid` (TID Range Scan, PG 14+). The cursor is the next page. Chunk size is in pages, derived from the sizer's row limit and `reltuples / relpages`. Follow-ups do not apply: under FULL, a refetch key is the whole old row, which has no index to look it up by, so `refetch` is ignored and counted as `gave_up`. That is the same residual (D15).
- **Step 1 (verify first):** a Docker test `full_identity_partial_update_old_image_has_toast` checks whether, under `REPLICA IDENTITY FULL`, etl's `old_table_row` for a partial update carries the unchanged TOASTed value.
  - If it does, `convert.rs` fills the new image's unchanged columns from the old image for FULL tables, **on by default** (D15). A source option `sources[].fill_unchanged_toast: true` (default) turns it off. Add an entry to `site/src/content/docs/operations/upgrades.md` describing the behaviour change (sinks receive the values instead of NULL for FULL tables; `changed_cols` is unchanged). This closes the residual for streamed changes generally. Record it in HANDOFF.
  - If it does not, document the residual (D15) and skip the fill.
- [ ] **Step 2: Write failing tests:**
  - `ctid_backfill_without_any_unique_key_lands_in_order` (updates that move rows across pages: `fillfactor 100` and growing updates);
  - `vacuum_full_mid_ctid_backfill_loses_nothing` (a paced backfill, `VACUUM FULL` between chunks, the final state at the sink equals the source, and `restart_ranges` was called once);
  - `truncate_mid_ctid_backfill_is_evicted_then_restarted`;
  - `identity_default_without_pk_is_still_refused`.
- [ ] **Step 3: Run** the tests. Expected: FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** the tests and `just ci`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(backfill): copy REPLICA IDENTITY FULL tables without a unique key by page ranges`.

### Task B7: Part B docs, measurement, version matrix

**Files:** `site/src/content/docs/operations/backfills.md` ("Parallel ranges", "Throttling", "Tables without any unique key"), `site/src/content/docs/sources/postgres.md` (the optional `pg_monitor` grant for full throttling signals; walle never grants it), `limitations.md`, `monitoring.md`, the generated config and CLI references, `examples/walle.yaml`, and `HANDOFF.md` ("Backfills part 2: 4c")

- [ ] **Step 1: Docs**, as listed.
- [ ] **Step 2: Local measurement, only on a quiet host.** Check the 1-minute load before each run, and skip with a note when it is ≥ 2.
  - Setup: 2M rows (≈ 400 B each), a source and system DB in separate containers, an idle stream.
  - Matrix: `parallelism` 1, 2 and 4 × throttle on/off, 3 alternating rounds.
  - Record: rows/s, source CPU (`docker stats`), and the chunk wait p50/p99.
  - Indicative only. If the host is not quiet, record "deferred, host not quiet", as plan 12a did.
- [ ] **Step 3: Run the matrix** as in A6 Step 4, plus `backfill_chaos` (Task B5) on PG 17.
- [ ] **Step 4: Commit** `docs(backfill): part 2 (4c) docs and measurements`. Report to the coordinator and **stop: merge point for Part B.**

## Execution notes (for subagent-driven development)

- Models: sonnet for A1, A5, B4 and the docs; opus for A2, A3, A4, A6, B1, B2, B3, B5, B6 and every review of a task marked "most capable model". The final review and fix wave of each part: opus.
- Task order within Part A: A1 → A2 → A3 → A4 → A5 → A6 (+ A7, the D2 surface, added during execution) (A2 and A5 touch `chunk.rs` and `manager.rs` too, so no two A-tasks run at once). Part B: B0 → B1 → B2 → B3 → B4 → B5 → B6 → B7. B6 may be dropped by the owner without changing the others.
- Briefs, reports and the ledger go in `.superpowers/sdd/2026-12-10-backfills-part2/`. Rulings go in the decisions file's execution record, as in 12c.
- The coordinator is sent a short status note after every task and at each merge point.
