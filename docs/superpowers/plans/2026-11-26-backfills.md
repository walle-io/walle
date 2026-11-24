# walle Backfills (4a) Implementation Plan: snapshot-watermark backfills and the initial snapshot

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Operators can backfill any published table with a primary key at any time, either the whole table or the rows matching a filter. A source or pipeline can ask for an initial snapshot on its first start. Backfilled rows go through the same log → worker → sink path as live changes, marked `Origin::Backfill { backfill_id, .. }`. They never break per-key ordering against live changes, and nothing is written to the source DB.

**Architecture:** Backfills run inside the reader process of their source, because only that process sees the stream. Each chunk runs a keyset `SELECT` in a read-only REPEATABLE READ transaction and records the transaction's `pg_current_snapshot()` and `pg_current_wal_insert_lsn()`. A `Reconciler`, shared by the etl destination and the backfill manager, keeps a window per open chunk. The window records every streamed change of that table from just before the chunk's snapshot. The chunk is put into the reader's own dispatch order only once the stream has passed the chunk's insert LSN. At that point every key touched by a transaction the snapshot cannot see is evicted from the chunk. The remaining rows are dispatched through the reader's `LogEmitter`, whose per-partition chains are shared, under the writer `backfill:<source>`. So the log order of a key is exactly the dispatch order. Progress lives in the system DB. Chunks resume from a persisted cursor.

**Tech Stack:** existing workspace (Rust 1.100.0, tokio, sqlx Postgres, supabase/etl at bb1eec6, OpenTelemetry 0.33). There are no new crate dependencies. etl's text cell parser is vendored (Apache-2.0, see Task 6).

**Spec:** the plan-4 brief from the coordinating session. `HANDOFF.md`: "Decisions round 2" (backfills are walle-owned), "Decisions round 3" (snapshot-based DBLog, zero source footprint), "Scaffold notes" (fencing per writer identity) and "Failure handling & delivery guarantees" (parking, at-least-once). The `LogStore::append` dedupe contract and the `Emitter` contract in `crates/core/src/{log,emit}.rs`. etl's `BeginEvent.xid: u32` and `CommitEvent.end_lsn` (`crates/etl/src/event.rs` at bb1eec6).

## Scope: this plan is 4a; 4b is listed, not planned

4a (this plan) ships the following:
- the ordering machinery;
- whole-table and filtered backfills of tables with a primary key;
- pipelining within one table and parallelism across tables;
- rate and size throttles;
- `walle backfill start|list|status|cancel`;
- `initial_snapshot` per source and per pipeline;
- progress metrics.

4b (later, its own plan) will cover:
- splitting one table into key ranges read in parallel (4a only pipelines the chunks of one table);
- adaptive throttling driven by slot lag or source load;
- tables without a primary key;
- byte-based chunk sizing;
- the management API;
- an in-process stream-frontier hook for idle sources (an upstream etl change, see "Idle sources").

## Design: verified facts and decisions

Verified against the current code (`main` at bb6b07a) and etl at bb1eec6:
- etl's `BeginEvent` carries `xid: u32`, the top-level transaction id. `convert::txn_from_begin` stores it as `Txn.id = u64::from(xid)`. `CommitEvent.end_lsn` is the exclusive end of the commit record. pgoutput proto v1 sends only committed transactions, in commit-LSN order.
- The destination never sees keepalives. etl uses them internally: when it is quiescent it confirms the keepalive `wal_end`, and only then. That moves the slot's `confirmed_flush_lsn`, which a read-only query can see. etl's stored replication checkpoint does not move while idle.
- `LogEmitter` fixes each batch's place in every partition at `dispatch()`. One writer's appends to one partition run in dispatch order. A failed append poisons later appends that have not started yet.
- `PgLog::append` runs the fencing bump before its empty-batch early return. So an empty append records the lease's epoch. `epoch = unix_millis()` at process start, shared by all writers of the process.
- etl's text parser (`parse_cell_from_postgres_text`) is `pub(crate)`. pgoutput sends every value as its type's output-function text, under etl's connection settings (`datestyle ISO`, `intervalstyle postgres`, `extra_float_digits 3`, `timezone UTC`; `etl-config/src/shared/connection.rs`).
- The worker filters per pipeline in `PartitionWorker::wanted` (`crates/worker/src/partition.rs`), and `Op` is not matched exhaustively anywhere outside tests.

Decisions (each also listed under "Rulings to confirm" in the summary):
1. **Chunk rows join the reader's dispatch chain.** If a separate emitter wrote them, its append to partition p could commit after the reader's append of a newer change to p, and the stale row would land after the newer change. So `Emitter` gains `dispatch_as(writer, batch)`, which shares the per-partition chains and the poison flag of the reader's emitter. It writes under another fencing domain with the same epoch.
2. **Writer `backfill:<source_id>`, positions `bf ‖ epoch ‖ counter`.** `Position::backfill(epoch, counter)` is 18 bytes (`b"bf"`, epoch BE, counter BE). It never equals a 16-byte stream position, so no idempotency key collides. The `Reconciler` assigns `counter` at dispatch, from 0 per process. Positions therefore increase in dispatch order within one process, and across processes through the strictly increasing epoch. Because positions follow dispatch order, which the chain also uses, replay dedupe holds and no state needs to be persisted. A chunk is never re-dispatched: a failed chunk is redone as a new chunk with new counters. This uses one writer per source, not one per backfill id, because the writer must be fenced together with its reader (see the Fencing case below).
3. **New op `Op::Read` (`"read"`)** for backfilled rows: `after` set, `before` and `txn` absent.
4. **Targets travel with the change.** `Origin::Backfill { backfill_id, pipelines: Option<Vec<String>> }`. `None` means every pipeline of the source. The field is serde `default` and `skip_serializing_if = "Option::is_none"`, so stream origins and existing log rows are unchanged. The worker skips (commits past) backfill rows that do not target its pipeline. That is what makes a per-pipeline initial snapshot possible.
5. **One table per backfill.** `walle backfill start` with several `--table` flags creates several backfills. The backfill id is `bf-<n>`, from a system-DB sequence.
6. **The text codec is vendored, not reimplemented.** Chunks are read over the simple-query protocol, so every value arrives as output-function text. The connection is opened with etl's `IntoConnectOptions` for the source's `PgConnectionConfig`, so it has the same session settings as the replication connection. Values are parsed with a vendored copy of etl's `parse_cell_from_postgres_text` and then mapped by the existing `convert::cell_to_value`. Stream and backfill decoding are therefore the same functions on the same text. Task 6 opens no upstream PR; it only notes that making the parser `pub` upstream would remove the copy.
7. **The schema of a chunk is the stream's schema.** A chunk is decoded with the `ReplicatedTableSchema` the destination last decoded that table with. If the stream has not shown the table since the process started, the chunk uses the seeded schema plus masks built from the catalog at the chunk's snapshot. Before decoding, the chunk compares the replicated columns (name, type oid, typmod, in order) with the catalog at its snapshot, and abandons itself on any difference (`schema_mismatch`). The version is the destination's cached version for that column set. If none is cached, the chunk registers the set with `first_position` = the last dispatched stream position. That is a stream position, so registry position comparisons stay meaningful.

## The ordering argument

Definitions, for one chunk C of table T:
- S = (xmin, xmax, xip) is the chunk transaction's snapshot, as 64-bit xids from `pg_current_snapshot()`.
- L = `pg_current_wal_insert_lsn()`, read in the same statement, so after S was taken.
- The window W(C) is opened in the `Reconciler` before the chunk transaction starts.
- The insertion point j(C) is C's place in the reader's dispatch sequence.
- A streamed transaction X is visible in S iff `x < xmin || (x < xmax && x ∉ xip)`, where x is X's xid widened to 64 bits (see wraparound below).

**Invariant.** For every key k that C emits, the dispatch sequence is: every change of k from a transaction visible in S, then C's row for k, then every change of k from a transaction not visible in S. The log stores dispatch order per partition (shared chain, Decision 1), and the worker delivers per key in log order. So the sink sees exactly that sequence. C's row equals the state of k after its visible changes. Therefore:
- no backfilled row reaches a sink after a newer live change;
- no live change is lost (chunks only add rows);
- no live change is overwritten by a stale row.

**Insertion rule.** C is dispatched only when both hold:
1. Frontier F ≥ L, where F = max(end LSN of the last `Commit` the destination dispatched, the slot's polled `confirmed_flush_lsn`).
2. Every key with a recorded change in W(C) from a transaction not visible in S has been removed from C's rows (eviction).

The check and the dispatch happen under the `Reconciler` lock. The destination takes the same lock to record a batch into the windows and dispatch it.

**Why the visible changes come first (rule 1).**
- A transaction visible in S finished before S was taken. Postgres inserts the commit record before it removes the transaction from the proc array, so the record ends at or before L.
- The stream is in commit order. If the destination dispatched a `Commit` with `end_lsn ≥ L`, every transaction whose commit ends at or before L was dispatched before it.
- If `confirmed_flush_lsn ≥ L`, etl has confirmed L. That happens either because a durable commit ended at or after L, or because etl was quiescent after receiving L. Both imply that every published transaction ending at or before L was dispatched.

**Why the invisible changes come after (rule 2).** Take an invisible transaction X that touches k. There are three cases:
- X is dispatched after j: it lands after C's row, as required.
- X is dispatched after W opened and before j: W recorded it, so k is evicted and C emits nothing for k.
- X is dispatched before W opened. This is possible only if X ∈ xip, since an xid ≥ xmax was assigned after S, which is after W opened. It also needs X's commit to be flushed and decoded while X is still in the proc array. A synchronous-replication wait does exactly that.

  This case is detected, not assumed away. The `XidHistory` records every dispatched xid ≥ its floor. When S arrives, any xid in xip that is in the history but not in W's own xids makes C abandon itself, and it is redone with a new snapshot. A chunk whose `S.xmin` is below the history's floor is abandoned the same way (`history_gap`).

**Cases, each pinned by a test:**

| case | why it holds | test |
|---|---|---|
| Concurrent live writes to chunk keys | rules 1 and 2 | T4 `invisible_change_in_window_evicts_key`, `visible_change_is_not_evicted`; T9 `e2e_backfill_under_concurrent_writes_keeps_per_key_order` |
| Transaction in progress at the chunk (in xip), committing later | invisible: evicted if dispatched before j, lands after if dispatched after j | T4 `xip_commit_after_insertion_lands_after_row`; T9 `e2e_backfill_with_open_transaction_across_chunk` |
| Transaction in xip that aborts | never streamed, and its rows are not in C (S cannot see them). Rule 1 needs no xip resolution | T4 `aborted_xip_needs_nothing`; T9 same e2e, rollback variant |
| xip transaction streamed before the window opened (lingering commit) | detected through `XidHistory`, chunk redone | T4 `xip_dispatched_before_window_abandons_chunk`; T9 `e2e_sync_rep_lingering_commit_is_not_reordered` (`synchronous_standby_names` set, one transaction with `synchronous_commit = remote_write`) |
| xid wraparound and epoch | widening relative to the latest observed `xmax`: the unique 64-bit value ≡ xid (mod 2³²) in `(ref − 2³¹, ref + 2³¹]`. Postgres keeps every live xid within 2³¹ of the next xid | T3 `widen_across_epoch_boundary`, `widen_roundtrips_within_half_range` (proptest), `visibility_uses_widened_xids` |
| Reader restart (process crash) mid-backfill | in-memory windows die with the process; unfinished chunks are redone from the persisted cursor. At start the new process bumps `reader:<src>` and `backfill:<src>` (empty appends) before the pipeline starts, so the old process's stale appends commit before that or are `Fenced`. The new history's floor is the `xmax` of a snapshot taken at activation, and the gate `S.xmin ≥ floor` rules out xids the previous process may have dispatched | T5 `reader_start_fences_backfill_writer`; T4 `chunk_below_history_floor_abandons`; T9 `e2e_reader_crash_mid_backfill_resumes_in_order` |
| In-process pipeline restart (schema change) | `Reconciler` and windows survive; replayed changes are recorded like new ones (visible: ignored; invisible: evicted); the dedupe skips them in the log | T5 `replay_after_poison_keeps_chunk_order` |
| Backfill restart mid-chunk (chunk append failed or process died) | the cursor moves only when chunks are durable in order. A partly landed chunk is a prefix per partition (poison), each landed row is correctly placed by its own snapshot, and the redo gets new positions, so the dedupe never drops a redo row | T7 `cursor_advances_only_over_durable_prefix`, `failed_chunk_is_redone_with_new_positions`; T9 `e2e_backfill_crash_mid_chunk_no_reorder` |
| Two chunks covering one key (two backfills, or a redo) | a change visible to the later snapshot but not to the earlier one is dispatched before the later chunk (rule 1). Whichever chunk is dispatched second, that change lies in its window, so it evicts the key there, or both rows already show the same state | T4 `two_chunks_same_key_never_regress` |
| Stale reader process | A's chunk append on partition p could otherwise commit after B's newer change on p. B's start bump on `backfill:<src>` waits for A's in-flight appends and fences the rest | T5 `stale_backfill_append_after_bump_is_fenced` (PgLog, ignored) |
| TRUNCATE of the table during a window | recorded per window; an invisible truncate evicts every key | T4 `invisible_truncate_evicts_all` |

## Idle sources

On an idle source, only the polled `confirmed_flush_lsn` moves F. etl confirms a keepalive's `wal_end` when the keepalive arrives and etl is quiescent. Idle chunks therefore wait for walsender keepalives, which come after any WAL activity, including walle's own log writes when the system DB shares the cluster. Task 9 measures this latency and records it in HANDOFF. If it is too slow, 4b adds an etl hook.

## Global Constraints

- **Zero source-DB footprint.** Every chunk transaction is `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`. Only read-only functions are used (`pg_current_snapshot`, `pg_current_wal_insert_lsn`, catalog reads, the slot query). Nothing is created in the source. New tables live in the system DB, schema `walle`.
- **Ack only after a durable append; per pipeline + key, log order reaches the sink; no silent loss.** Backfill rows are additional rows. They never replace or suppress a stream change.
- **Log dedupe precondition.** One writer's appends to one partition stay sequential and position-ordered. That holds for `backfill:<src>` by Decision 2.
- **Fencing contract unchanged.** An empty append records the epoch (made explicit in the `LogStore` docs and conformance in Task 1).
- **The hot path stays cheap.** While no window is open and no backfill is active, the stream pays one uncontended mutex per batch and no allocation. The `Reconciler` lock is never held across an `.await`.
- **New config** goes in `walle.yaml`. Validation errors name the field. Each key gets a README entry and an `examples/walle.yaml` comment. Old config files keep working.
- **Metric names, units and attributes are a public contract.** Each new instrument gets a README metrics table row. Durations are in seconds.
- **Repo conventions:**
  - `just ci` runs `fmt --check`, clippy `--workspace --all-targets -D warnings` and `cargo test --workspace`. Toolchain 1.100.0, MSRV 1.95, edition 2024, `unsafe_code` forbidden.
  - Docker tests are `#[ignore]` with `WALLE_TEST_PG` (default 17). The ignored suites run once more on 15 and on 19 in Task 9.
  - Tests stop the containers they start. Build output stays in this worktree's `target/`.
  - Conventional commits ending with the implementer's own `Co-Authored-By` trailer. Squash-merge only. Do not merge, push or open a PR.
  - Do not reference any other organization or its code.

## Review Focus

1. **Idle source.** A backfill on a source with no writes must still finish, through the slot frontier, within a bounded time. (T9 `e2e_backfill_on_idle_source_completes`, bound 120 s; the measured per-chunk wait goes to HANDOFF.)
2. **Keyset boundaries for awkward keys.** With composite, text (default collation), numeric, uuid and timestamptz keys, chunks of size 7 over 100 rows must emit every row exactly once (no duplicates, nothing skipped at boundaries). (T6 `keyset_covers_every_row_once_for_awkward_keys`)
3. **The table changes under a running backfill.** If the table is dropped, removed from the publication, or loses a replicated column, the backfill must end `failed` with a message, and the reader keeps streaming the other tables. (T7 `table_dropped_mid_backfill_fails_backfill_not_reader`, ignored)
4. **Bad requests.** A table that is not published, has no primary key, or gets an invalid filter must end `failed` with the reason in `walle backfill status`, emit nothing, and leave the reader unaffected. (T7 `invalid_backfills_fail_with_reason`, ignored)
5. **Backpressure and memory.** Under a heavy stream with several tables backfilling, memory stays within `max_pending_chunks` × `chunk_size` rows per table, and stream dispatch never waits on a chunk `SELECT`. (T7 `pending_chunks_are_capped`; T4 `stream_dispatch_without_windows_records_nothing`)

---

### Task 1: Core contracts: `Op::Read`, backfill positions and origins, `dispatch_as`, empty-append fencing

**Files:**
- Modify: `crates/core/src/change.rs`, `crates/core/src/position.rs`, `crates/core/src/emit.rs`, `crates/core/src/log.rs` (docs only)
- Modify: `crates/core/src/payload.rs` (golden for a backfill origin), `crates/testkit/src/memory_log.rs`, `crates/testkit/src/log_conformance.rs`
- Test: in-module tests plus `crates/testkit/tests/memory_log.rs` and `crates/log-sql/tests/conformance_postgres.rs` (they run the conformance suite)

**Interfaces — Produces:**
```rust
pub enum Op { Insert, Update, Delete, Truncate, Message, Read }          // serde "read"
pub enum Origin { Stream, Backfill { backfill_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")] pipelines: Option<Vec<String>> } }
impl Origin { pub fn targets(&self, pipeline: &str) -> bool }            // Stream / None → true
impl Position { pub fn backfill(epoch: u64, counter: u64) -> Self;       // b"bf" ‖ BE ‖ BE, 18 bytes
                pub fn as_backfill(&self) -> Option<(u64, u64)> }        // Display "bf/<epoch>:<counter>"
pub trait Emitter {
    /* existing */ fn dispatch(&self, batch: Vec<Change>) -> EmitFuture; fn reset(&self);
    /// Like `dispatch`, as writer `writer` with this emitter's epoch, in the same per-partition order.
    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture;
    fn epoch(&self) -> u64;
    /// Record this emitter's epoch for its own writer and each of `writers` (one empty append each).
    fn fence(&self, writers: &[&str]) -> EmitFuture;
}
```

- [ ] **Step 1: Write failing tests.**
  - `change.rs::read_op_and_backfill_origin_roundtrip`: JSON of `Op::Read` is `"read"`. `Origin::Backfill { backfill_id: "bf-1", pipelines: None }` serializes without a `pipelines` key and round-trips. `Origin::Stream.targets("p")`. `Backfill{pipelines: Some(["a"])}` targets `"a"`, not `"b"`.
  - `position.rs::backfill_position_is_distinct_and_ordered`: `Position::backfill(1, 2).as_bytes().len() == 18`. `as_backfill` round-trips. `backfill(1, u64::MAX) < backfill(2, 0)`. `as_postgres()` is `None`. Display is `"bf/1:2"`. The idempotency key of a backfill change differs from a stream change with numerically equal (1, 2).
  - `emit.rs::dispatch_as_shares_partition_order_with_dispatch`: use the existing `TestLog`. Dispatch A as the reader, then `dispatch_as("backfill:s", B)`, then dispatch C, all to the same partition, with A's append held. The recorded order per partition is A, B, C. B is appended with writer `backfill:s` and the emitter's epoch.
  - `emit.rs::dispatch_as_failure_poisons_reader`: B's append fails, so C returns `Poisoned` and is never appended.
  - `log_conformance::empty_append_fences_lower_epochs`: an empty append with epoch 5, then an append with epoch 4 on another partition, returns `Fenced`. The memory and PG suites both run it.
- [ ] **Step 2: Run** `cargo test -p walle-core -p walle-testkit` and confirm the new tests fail.
- [ ] **Step 3: Implement.** Factor `LogEmitter::dispatch` into `dispatch_with(lease: WriterLease, batch)`, so `dispatch` and `dispatch_as` share the tails and the poison flag. `fence` dispatches an empty batch for partition 0 per writer, bypassing the grouping (which drops empty batches). Document in `LogStore::append` that an empty append records `lease.epoch` and is fenced like any other. Check that `MemoryLog` does the same (add it if it does not). The payload's op docs gain `read`.
- [ ] **Step 4: Run** `just ci` and `cargo test -p walle-log-sql -- --ignored empty_append_fences_lower_epochs`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(core): backfill positions and origins, Op::Read, Emitter::dispatch_as and fence`.

### Task 2: Backfill state: `BackfillStore` trait, memory and Postgres implementations, conformance

**Files:**
- Create: `crates/core/src/backfill.rs`, `crates/testkit/src/memory_backfills.rs`, `crates/testkit/src/backfill_conformance.rs`, `crates/log-sql/src/backfills.rs`, `crates/log-sql/migrations/0008_backfills.sql`
- Modify: `crates/core/src/lib.rs`, `crates/testkit/src/lib.rs`, `crates/log-sql/src/lib.rs`
- Test: `crates/testkit/tests/memory_backfills.rs`, `crates/log-sql/tests/backfills_postgres.rs` (ignored)

**Interfaces — Produces:**
```rust
// walle_core::backfill
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "snake_case")]
pub enum BackfillState { Pending, Running, Completed, Cancelled, Failed }
pub struct NewBackfill { pub source_id: SourceId, pub namespace: String, pub table: String,
    pub filter: Option<String>, pub pipelines: Option<Vec<String>>, pub initial: Option<String> }
pub struct Backfill { pub id: String, pub source_id: SourceId, pub namespace: String, pub table: String,
    pub filter: Option<String>, pub pipelines: Option<Vec<String>>, pub initial: Option<String>,
    pub state: BackfillState, pub cursor: Option<Vec<Option<String>>>,  // last emitted key, output text per key column
    pub rows: u64, pub chunks: u64, pub evicted: u64, pub estimated_rows: Option<u64>,
    pub error: Option<String>, pub created_at: i64, pub updated_at: i64, pub finished_at: Option<i64> } // unix micros
pub struct ChunkDone { pub cursor: Vec<Option<String>>, pub rows: u64, pub evicted: u64, pub last: bool }
#[async_trait] pub trait BackfillStore: Send + Sync {
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError>;           // id "bf-<n>", Pending
    /// Idempotent per (source, initial key): creates all of `tables` and the marker in one transaction,
    /// or nothing when the marker exists. Returns the created backfills.
    async fn create_initial(&self, source: &SourceId, initial: &str, pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>) -> Result<Vec<Backfill>, BackfillError>;
    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError>;
    async fn list(&self, source: Option<&SourceId>, states: &[BackfillState]) -> Result<Vec<Backfill>, BackfillError>;
    /// Pending → Running (sets estimated_rows); Running stays Running. Err(InvalidTransition) otherwise.
    async fn start(&self, id: &str, estimated_rows: Option<u64>) -> Result<Backfill, BackfillError>;
    /// Only while Running; sets cursor, adds counts; `last` → Completed.
    async fn chunk_done(&self, id: &str, done: ChunkDone) -> Result<Backfill, BackfillError>;
    async fn fail(&self, id: &str, error: &str) -> Result<Backfill, BackfillError>;         // Pending|Running → Failed
    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError>;                    // Pending|Running → Cancelled
}
#[derive(Debug, thiserror::Error)] pub enum BackfillError { NotFound(String),
    InvalidTransition { id: String, from: BackfillState, to: BackfillState }, Backend(Box<dyn Error + Send + Sync>) }
```
Postgres schema: `walle.backfills` (one row per backfill, columns as above, plus `check` on state), `walle.backfill_ids` sequence, and `walle.initial_snapshots(source_id, initial_key, created_at, primary key (source_id, initial_key))`. `PgBackfills::connect(url)` and `from_pool(pool)` mirror `PgParking`.

- [ ] **Step 1: Write the conformance suite** `backfill_conformance::run(factory)` with these tests:
  - `create_assigns_increasing_ids_and_pending`;
  - `create_initial_is_idempotent_per_key` (a second call returns `[]`, and the count is unchanged);
  - `transitions_follow_the_state_machine` (every illegal transition gives `InvalidTransition`; terminal states are final);
  - `chunk_done_accumulates_and_last_completes`;
  - `list_filters_by_source_and_state`;
  - `cancel_wins_over_a_later_chunk_done` (`chunk_done` after `cancel` gives `InvalidTransition`, and the counts are unchanged).
- [ ] **Step 2: Run** `cargo test -p walle-testkit` (memory) and confirm it fails to compile.
- [ ] **Step 3: Implement** the core types, `MemoryBackfills`, the migration and `PgBackfills`. The transitions use `UPDATE … WHERE state = ANY($allowed) RETURNING`.
- [ ] **Step 4: Run** `just ci` and `cargo test -p walle-log-sql --test backfills_postgres -- --ignored`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(backfill): backfill state store (memory, Postgres) with conformance suite`.

### Task 3: Snapshot primitives: `pg_snapshot` parsing, xid widening, visibility, `XidHistory`

**Files:**
- Create: `crates/sources/postgres/src/backfill/mod.rs`, `crates/sources/postgres/src/backfill/snapshot.rs`
- Modify: `crates/sources/postgres/src/lib.rs`
- Test: in-module (`proptest` is already a workspace dev dependency of core; add it to this crate's dev-dependencies)

**Interfaces — Produces:**
```rust
pub(crate) struct PgSnapshot { pub xmin: u64, pub xmax: u64, pub xip: BTreeSet<u64> }
impl PgSnapshot { pub fn parse(text: &str) -> Result<Self, SnapshotParseError>;   // "xmin:xmax:xip1,xip2"
                  pub fn visible(&self, xid: u64) -> bool }
pub(crate) fn widen(xid: u32, reference: u64) -> u64;      // unique v ≡ xid mod 2^32, v ∈ (ref − 2^31, ref + 2^31]
pub(crate) struct XidHistory { /* dense bitset from floor */ }
impl XidHistory { pub fn new(floor: u64, cap_xids: u64) -> Self; pub fn record(&mut self, xid: u64);
                  pub fn contains(&self, xid: u64) -> Option<bool>;   // None if xid < floor
                  pub fn prune_below(&mut self, xid: u64); pub fn floor(&self) -> u64 }
pub(crate) const DEFAULT_HISTORY_CAP: u64 = 1 << 28;      // 32 MiB of bits
```

- [ ] **Step 1: Write failing tests.**
  - `parse_snapshot_forms`: parses `"10:20:"`, `"10:20:12,15"` and 64-bit values above 2³². Rejects `"20:10:"` (xmax < xmin) and garbage.
  - `visibility_rules`: with S = 100:110:{103,105}: 99 visible, 103 not, 104 visible, 110 not, 111 not.
  - `widen_across_epoch_boundary`: with ref = 2³² + 5, `widen(u32::MAX - 2, ref) == 2³² - 3` and `widen(7, ref) == 2³² + 7`. With ref = 3, `widen(u32::MAX, 3)` saturates to `u32::MAX as u64`, because nothing below 0 exists: the clamp is to ≥ 0 and is documented.
  - `widen_roundtrips_within_half_range` (proptest): for x, d with |d| < 2³¹ and x ≥ 2³¹, `widen(x as u32, x + d) == x`.
  - `visibility_uses_widened_xids`: S at epoch 1 near the boundary; a stream xid from epoch 0 just below 2³² widens correctly and is visible.
  - `history_records_prunes_and_caps`: `record`/`contains`; `contains(floor - 1) == None`; with cap 64, recording floor + 100 raises the floor and returns `None` for the oldest.
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres backfill::snapshot` and confirm FAIL.
- [ ] **Step 3: Implement.** `XidHistory` is `Vec<u64>` words with a base xid. When it is over the cap it drops whole words from the front and logs a rate-limited warning that a long-running source transaction is holding back the backfill history.
- [ ] **Step 4: Run** the same command. Expected: PASS. Then run `just ci`.
- [ ] **Step 5: Commit** `feat(backfill): snapshot parsing, xid widening, visibility and dispatch history`.

### Task 4: The `Reconciler`: windows, eviction, insertion rule, positions (most capable model)

**Files:**
- Create: `crates/sources/postgres/src/backfill/reconcile.rs`
- Test: in-module. The tests drive a simulated stream; no database.

**Interfaces — Consumes:** Task 1 (`Emitter::dispatch_as`, `Position::backfill`), Task 3 (`PgSnapshot`, `widen`, `XidHistory`).
**Produces:**
```rust
pub(crate) struct Reconciler { /* Mutex<State> (std), tokio::sync::Notify `advanced`, paused flag */ }
pub(crate) struct WindowId(u64);
pub(crate) struct StreamBatch<'a> { pub changes: &'a [Change], pub commit_end_lsn: Option<u64> } // max end_lsn of the batch's Commits
pub(crate) struct ChunkRow { pub key: Bytes /* group_key */, pub change: Change /* position unset */ }
pub(crate) enum Abandon { Lingering { xid: u64 }, HistoryGap { floor: u64, xmin: u64 } }
pub(crate) type ChunkEmit = Shared<BoxFuture<'static, Result<(), Arc<LogError>>>>;
pub(crate) enum Insert { Dispatched { emit: ChunkEmit, rows: u64, evicted: u64 }, NotYet }   // NotYet also while paused
impl Reconciler {
    pub fn new(source: SourceId, emitter: Arc<dyn Emitter>) -> Self;
    /// Destination side: record `batch` into the history and open windows, then call `dispatch`, under one lock.
    pub fn dispatch_stream(&self, batch: StreamBatch<'_>, dispatch: impl FnOnce() -> EmitFuture) -> EmitFuture;
    /// Start recording history; `floor` is the xmax of a snapshot taken after this call returns (see `set_floor`).
    pub fn activate(&self); pub fn set_floor(&self, snapshot: &PgSnapshot); pub fn deactivate(&self);
    pub fn open(&self, namespace: &str, table: &str) -> WindowId;
    pub fn snapshot_taken(&self, id: WindowId, snapshot: &PgSnapshot) -> Result<(), Abandon>;
    /// Insertion rule; on `Dispatched` the window is closed and positions `Position::backfill(epoch, counter..)` assigned.
    pub fn try_insert(&self, id: WindowId, rows: Vec<ChunkRow>, insert_lsn: u64, slot_frontier: Option<u64>) -> Insert;
    pub fn close(&self, id: WindowId);
    pub fn frontier(&self) -> u64;  pub async fn advanced(&self);   // woken on every stream commit
    pub fn last_stream_position(&self) -> Option<Position>;
    /// For the destination's recover(): stop inserting, await in-flight chunk emits, then resume.
    pub fn pause(&self) -> Vec<ChunkEmit>; pub fn resume(&self);
}
```
Algorithm decisions the signatures do not fix:
- Windows are keyed by `(namespace, table)`. Each window keeps `xids: HashSet<u64>` of all xids dispatched since it opened, and `touched: HashMap<Bytes /*group_key*/, Vec<u64 /*xid*/>>` plus `truncates: Vec<u64>` for its table.
- Changes without `txn` count as invisible.
- The widening reference is the largest `xmax` seen (from `set_floor` and each `snapshot_taken`).
- `snapshot_taken` returns `HistoryGap` if `snapshot.xmin < history.floor()` or the history is inactive. It returns `Lingering` for the first `x ∈ xip` with `history.contains(x) == Some(true) && !window.xids.contains(x)`. Otherwise it stores S and calls `history.prune_below(min(S.xmin over open windows, S.xmin))`.
- `try_insert` returns `NotYet` unless `max(frontier, slot_frontier) ≥ insert_lsn` and not paused. Otherwise it drops every row whose key has an invisible xid in `touched`, or every row if any truncate xid is invisible. It assigns counters in row order, calls `emitter.dispatch_as("backfill:<source>", rows)` while holding the lock, records the emit in the in-flight list and closes the window. An empty remainder dispatches nothing and returns `Dispatched` with `rows: 0`.

- [ ] **Step 1: Write failing tests** with a fake emitter that records `(writer, positions, keys)` in dispatch order. Helper `stream(xid, key, commit_end)`.
  - `visible_change_is_not_evicted`: xid 5 visible in S = 10:20:{}; dispatched after open; the row is emitted.
  - `invisible_change_in_window_evicts_key`: xid 25 (≥ xmax) on key 1, dispatched before insertion; the rows for keys 1 and 2 leave only 2. `evicted == 1`.
  - `xip_commit_after_insertion_lands_after_row`: xid 15 ∈ xip, dispatched after `Dispatched`. The recorded order is chunk row 1, then stream key 1.
  - `aborted_xip_needs_nothing`: xip {15}, never streamed, frontier ≥ L; the chunk is dispatched with all rows.
  - `xip_dispatched_before_window_abandons_chunk`: activate and set the floor; stream xid 15; open; `snapshot_taken(S with xip {15})` gives `Lingering{15}`.
  - `xip_dispatched_after_window_is_fine`: same, but the stream xid 15 comes after open. Ok, and key evicted.
  - `chunk_below_history_floor_abandons`: floor 100, S.xmin 90, gives `HistoryGap`.
  - `not_yet_until_frontier_passes_insert_lsn`: insert_lsn 500; frontier 499 gives `NotYet`; a stream commit with end 500 makes it `Dispatched`; `slot_frontier: Some(600)` alone also suffices.
  - `positions_increase_in_dispatch_order`: two chunks of different tables inserted in the opposite order to their opening; the positions follow dispatch order; the writer is `backfill:<source>` and the epoch is the emitter's.
  - `two_chunks_same_key_never_regress`: chunks A (S1) and B (S2 ⊃ S1, i.e. xid 12 visible in S2, invisible in S1, touching key 1, dispatched between). Insert B first, then A: A evicts key 1. The other order: A dispatched with key 1 before xid 12, B after.
  - `invisible_truncate_evicts_all`.
  - `stream_dispatch_without_windows_records_nothing`: inactive and no windows; `dispatch_stream` calls `dispatch` once; the internal counters show 0 recorded keys.
  - `paused_reconciler_does_not_insert`: after `pause()`, `try_insert` gives `NotYet` until `resume()`.
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres backfill::reconcile` and confirm FAIL.
- [ ] **Step 3: Implement** per the signatures and decisions above. Module docs restate the ordering argument (insertion rule, eviction, lingering detection) in prose and reference this plan's section.
- [ ] **Step 4: Run** the same command. Expected: PASS. Then run `just ci`.
- [ ] **Step 5: Commit** `feat(backfill): reconciler with snapshot windows, eviction and ordered insertion`.

### Task 5: Reader integration: destination dispatch through the `Reconciler`, schema capture, fencing at start (most capable model)

**Files:**
- Modify: `crates/sources/postgres/src/destination.rs`, `crates/sources/postgres/src/source.rs`, `crates/sources/postgres/src/convert.rs` (expose `key_for(schema, values)`, the same `KeyPlan`)
- Test: in-module destination tests, `crates/sources/postgres/tests/stream.rs` (ignored), `crates/log-sql/tests/conformance_postgres.rs` (ignored)

**Interfaces — Consumes:** Task 4. **Produces:**
```rust
impl WalleDestination { pub(crate) fn with_reconciler(self, r: Arc<Reconciler>) -> Self }
/// The schema the stream last decoded each table with, and its version (for Task 6).
pub(crate) struct StreamSchemas { /* Mutex<HashMap<(String,String), (ReplicatedTableSchema, u32)>> */ }
impl StreamSchemas { pub fn get(&self, ns: &str, table: &str) -> Option<(ReplicatedTableSchema, u32)> }
pub(crate) fn key_for(schema: &ReplicatedTableSchema, full_row: &[Cell]) -> Row;   // convert.rs
impl PostgresSource { pub fn with_backfills(self, store: Arc<dyn BackfillStore>, config: BackfillConfig) -> Self }
```
Behaviour:
- `convert` also returns the batch's largest `Commit.end_lsn`.
- `dispatch_changes` calls `reconciler.dispatch_stream(StreamBatch{..}, || emitter.dispatch(..))`. The record and the dispatch happen in one critical section.
- A batch with no changes but with a `Commit` still calls `dispatch_stream` with an empty slice, to move the frontier. It dispatches nothing.
- `stamp_versions` updates `StreamSchemas`.
- `recover()` calls `reconciler.pause()`, awaits the returned emits along with the in-flight writes, resets the emitter, then `resume()`. `shutdown_within` also awaits the chunk emits.
- `PostgresSource::run` awaits `emitter.fence(&["backfill:<source>"])` once, before its loop and before any pipeline starts. It creates one `Reconciler` (shared across in-process pipeline restarts) and hands it, with `StreamSchemas`, to the backfill manager (Task 7; until then `with_backfills` is unused).

- [ ] **Step 1: Write failing tests.**
  - `destination.rs::stream_batches_go_through_the_reconciler`: an open window on `public.t` records the keys of a batch that is dispatched once.
  - `destination.rs::commit_only_batch_moves_frontier`.
  - `destination.rs::recover_waits_for_chunk_emits_before_reset`: a held chunk emit; a stream error triggers recover; `reset` is not called until the chunk emit resolves (the fake emitter records the call order).
  - `stream.rs::reader_start_fences_backfill_writer` (ignored): after `PostgresSource::run` starts, `walle.writer_epochs` has `backfill:<src>` at the reader's epoch.
  - `conformance_postgres.rs::stale_backfill_append_after_bump_is_fenced` (ignored): writer `backfill:s` epoch 1 appends to p0; `fence` at epoch 2; an epoch-1 append to p1 gives `Fenced`. Race it 50 times with an in-flight epoch-1 append: none commits after the bump's commit time.
  - `stream.rs::replay_after_poison_keeps_chunk_order` (ignored): use a `FlakyLog`-style log that fails the first append after a chunk dispatch. After etl's replay, partition order for the chunk's key holds the visible stream changes, then the chunk row, then later changes, with no duplicate offsets for the reader writer.
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres` and confirm FAIL.
- [ ] **Step 3: Implement** as described.
- [ ] **Step 4: Run** `just ci` and `cargo test -p walle-source-postgres -p walle-log-sql -- --ignored` (PG 17). Expected: PASS, and the existing stream tests unchanged.
- [ ] **Step 5: Commit** `feat(backfill): route reader dispatch through the reconciler; fence backfill writer at start`.

### Task 6: Chunk reader: vendored text codec, the chunk query, schema resolution

**Files:**
- Create: `crates/sources/postgres/src/backfill/text_codec.rs`, vendored from etl bb1eec6 `crates/etl/src/postgres/codec/{text.rs,time.rs,bool.rs,hex.rs}`. Add a header naming the source path, the rev and Apache-2.0, and keep etl's tests for those functions.
- Create: `crates/sources/postgres/src/backfill/chunk.rs`
- Test: in-module (codec), `crates/sources/postgres/tests/backfill_chunk.rs` (ignored)

**Interfaces — Consumes:** Task 5 (`StreamSchemas`, `key_for`), `seed::{COLUMNS_SQL, PRIMARY_KEY_SQL, table_schema, PINNED_SETTINGS}` (make them `pub(crate)` as needed). **Produces:**
```rust
pub(crate) fn parse_cell(typ: &Type, text: &str) -> EtlResult<Cell>;     // vendored parse_cell_from_postgres_text
pub(crate) struct ChunkRequest<'a> { pub namespace: &'a str, pub table: &'a str, pub after: Option<&'a [Option<String>]>,
    pub limit: u32, pub filter: Option<&'a str>, pub publication: &'a str }
pub(crate) struct ChunkRead { pub snapshot: PgSnapshot, pub insert_lsn: u64, pub schema: ReplicatedTableSchema,
    pub rows: Vec<Vec<Cell>> /* replicated columns, schema order */, pub keys_text: Vec<Vec<Option<String>>>, pub last: bool }
pub(crate) enum ChunkError { NotPublished, NoPrimaryKey, SchemaMismatch(String), Filter(String), Source(sqlx::Error) }
/// One chunk: BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; pinned settings;
/// `select pg_current_snapshot()::text, pg_current_wal_insert_lsn()::text` (one statement, first);
/// catalog + publication (attnames, rowfilter) check; keyset select (simple protocol, text results); COMMIT.
pub(crate) async fn read_chunk(conn: &mut PgConnection, req: ChunkRequest<'_>, stream: Option<ReplicatedTableSchema>,
    seeded: Option<Arc<TableSchema>>) -> Result<ChunkRead, ChunkError>;
pub(crate) async fn connect_source(config: &PgConnectionConfig) -> Result<PgConnection, sqlx::Error>; // etl's IntoConnectOptions
pub(crate) fn quote_literal(s: &str) -> String;   // '…' with '' doubling; rejects NUL
```
Query shape:
- `select <replicated cols, quoted idents> from <qualified> where (<filter>) and (<rowfilter>) and (<pk…>) > (<'v'::fmt_type …>) order by <pk…> limit <n>`.
- Keyset values come from the previous chunk's key texts, cast with the catalog's `format_type`.
- The filter and the row filter are each wrapped in parentheses.
- `last = rows < limit`.

- [ ] **Step 1: Write failing tests.**
  - `text_codec` (vendored etl tests) plus `quote_literal_escapes_quotes_and_rejects_nul`.
  - `backfill_chunk.rs::backfill_decoding_equals_stream_decoding` (ignored): a table holding every type in `e2e_postgres_edge_values` (numeric NaN/±inf, timestamps ±infinity, timetz, arrays with NULLs, bytea, json, uuid, interval, text with quotes and backslashes). Insert a row, capture the streamed `Change.after` through the reader, then `read_chunk` the same row. The `Value`s are equal and `key_for` yields an equal `group_key`.
  - `snapshot_and_rows_are_consistent` (ignored): a second connection holds an open transaction that inserted id 50. `read_chunk` gives S with that xid in xip and no row 50. `insert_lsn ≥` the LSN of a commit made just before.
  - `keyset_covers_every_row_once_for_awkward_keys` (ignored): composite (text, int), numeric, uuid and timestamptz PKs, 100 rows, limit 7, looping on `after`. Every row exactly once, and the last chunk has `last`.
  - `filter_and_publication_row_filter_and_column_list_apply` (ignored): the publication has a row filter and a column list. Only matching rows and only the listed columns come back, and the schema's replicated columns equal the list.
  - `schema_mismatch_when_stream_schema_differs` (ignored): pass a stream schema missing a column the catalog has; get `SchemaMismatch`.
  - `chunk_transaction_is_read_only` (ignored): a filter like `(select nextval('s')) > 0` gives `Filter` with "read-only transaction" in the message, and the sequence is unchanged.
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres` and confirm FAIL.
- [ ] **Step 3: Implement.** The schema comes from the `stream` schema if present, else `ReplicatedTableSchema::from_masks(seeded, mask from attnames, identity mask = PK)`. Check it against the catalog columns at S (name, type oid, typmod, order); a difference gives `SchemaMismatch`. Values are read with `sqlx::raw_sql` rows: `try_get_raw(i)?.as_str()` in text format, with NULL as `Cell::Null`, each parsed with `parse_cell(column.typ, text)`.
- [ ] **Step 4: Run** `just ci` and `cargo test -p walle-source-postgres --test backfill_chunk -- --ignored`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(backfill): read-only snapshot chunks decoded exactly like the stream`.

### Task 7: The backfill manager: scheduling, pipelining, throttles, cursor, cancel, metrics (most capable model)

**Files:**
- Create: `crates/sources/postgres/src/backfill/manager.rs`
- Modify: `crates/sources/postgres/src/source.rs` (spawn the manager inside `run`; it stops with `shutdown`), `crates/telemetry/src/instruments.rs`, `crates/telemetry/src/lib.rs`, `README.md` (metrics)
- Test: in-module (with `MemoryBackfills`, a fake chunk reader and the Task 4 fake emitter), `crates/sources/postgres/tests/backfill_manager.rs` (ignored)

**Interfaces — Consumes:** Tasks 2, 4, 5 and 6. **Produces:**
```rust
pub struct BackfillConfig { pub chunk_size: u32 /* 5_000 */, pub max_tables: u32 /* 2 */,
    pub max_pending_chunks: u32 /* 2 */, pub max_rows_per_second: Option<u32> /* None */,
    pub poll_interval: Duration /* 1 s, new backfills and cancels */, pub frontier_poll: Duration /* 250 ms, slot */,
    pub retry_backoff: Duration /* 1 s, doubling to 30 s */ }
pub struct BackfillMetrics { pub rows: Counter<u64>, pub chunks: Counter<u64>, pub evicted: Counter<u64>,
    pub chunk_duration: Histogram<f64>, pub active: Gauge<i64>, pub estimated_rows: Gauge<i64> }
```
New instruments, which are part of the public contract:

| name | unit | attributes | what |
|---|---|---|---|
| `walle.backfill.rows` | `{row}` | `source`, `table` | rows dispatched (after eviction) |
| `walle.backfill.chunks` | `{chunk}` | `source`, `table`, `outcome` = emitted, abandoned, failed | chunk outcomes; `abandoned` covers lingering, history_gap and schema_mismatch, with `reason` as an extra attribute |
| `walle.backfill.evicted` | `{row}` | `source`, `table` | chunk rows dropped because the stream had a newer change |
| `walle.backfill.chunk.duration` | s | `source`, `phase` = select, wait, emit | time per chunk phase (`wait` = waiting for the frontier) |
| `walle.backfill.active` | `{backfill}` | `source` | running backfills in this reader |
| `walle.backfill.estimated_rows` | `{row}` | `source`, `table` | `pg_class.reltuples` at start |

Behaviour:
- Every `poll_interval`, the manager lists `Pending|Running` backfills of its source and keeps up to `max_tables` running. It calls `reconciler.activate()`, then takes a snapshot on a source connection and calls `set_floor`, before the first chunk.
- On pickup, the manager validates the table first (published, has a primary key). A failure calls `store.fail(id, reason)` and emits nothing.
- Per table, a loop with up to `max_pending_chunks` chunks in flight:
  1. `open`;
  2. `read_chunk` with `after` = the previous chunk's last key;
  3. `snapshot_taken`;
  4. convert rows to `Change`s (`Op::Read`, `Origin::Backfill{id, pipelines}`, `schema_version`; `txn`, `before`, `changed_cols` None);
  5. loop `try_insert` until `Dispatched`, waking on `reconciler.advanced()` or every `frontier_poll` with a fresh `confirmed_flush_lsn`;
  6. await the emit.
- Chunk n + 1's read starts once chunk n's read returned.
- `chunk_done` is called in chunk order, only when that chunk's emit and every earlier one are `Ok`. That way the persisted cursor always lies over a durable prefix.
- An `Abandon` or a failed emit redoes that chunk (and drops later pending chunks of the table), after the backoff, from the last durable cursor. An emit failure also waits until the destination has recovered (the reconciler is resumed).
- `SchemaMismatch` retries 5 times with backoff, then fails the backfill.
- `NotPublished` or a missing table mid-run fails the backfill.
- `max_rows_per_second` is a token bucket charged on rows read.
- A cancel is seen at the next poll: pending chunks are closed and nothing further is dispatched.
- `deactivate()` runs when no backfill is running.

- [ ] **Step 1: Write failing tests** (in-module, no DB, fake reader scripted per chunk):
  - `cursor_advances_only_over_durable_prefix`: chunk 2's emit resolves before chunk 1's; `chunk_done` is called for 1, then for 2.
  - `failed_chunk_is_redone_with_new_positions`: the chunk 1 emit fails; the redo reads from cursor None and its positions are greater than the failed attempt's.
  - `pending_chunks_are_capped`: with `max_pending_chunks = 2` and the frontier never passing, the third read never starts.
  - `cancel_stops_dispatch`: a cancel between chunks means no later `dispatch_as`, and the state is `Cancelled`.
  - `abandon_retries_with_backoff_then_succeeds` (paused clock).
  - `rate_limit_paces_reads` (paused clock): 10 rows/s with chunk size 5 gives 2 chunks per second.
  - `metrics_recorded_per_outcome` (telemetry testing capture).
  - Ignored, real PG and PgLog:
    - `backfill_manager.rs::whole_table_backfill_lands_once_in_order`;
    - `table_dropped_mid_backfill_fails_backfill_not_reader`;
    - `invalid_backfills_fail_with_reason` (not published, no PK, bad filter).
- [ ] **Step 2: Run** `cargo test -p walle-source-postgres backfill::manager` and confirm FAIL.
- [ ] **Step 3: Implement** as described. The manager runs in its own task. It never holds the `Reconciler` lock across `.await` and never blocks stream dispatch.
- [ ] **Step 4: Run** `just ci` and `cargo test -p walle-source-postgres --test backfill_manager -- --ignored`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(backfill): backfill manager with pipelined chunks, throttles, resumable cursor and metrics`.

### Task 8: Worker targeting, config, initial snapshot, `walle backfill` CLI

**Files:**
- Modify: `crates/worker/src/partition.rs` (`wanted` also checks `origin.targets(&pipeline)`), `crates/bin/walle/src/config.rs`, `crates/bin/walle/src/run.rs`, `crates/bin/walle/src/cli.rs`, `crates/bin/walle/src/main.rs`
- Create: `crates/bin/walle/src/backfill.rs` (the same pattern as `dlq.rs`: `run_backfill(store, cmd, out)` plus the thin `connect_and_run_backfill`)
- Modify: `examples/walle.yaml`, `README.md` (Backfills section: semantics, guarantees, CLI, config, limitations, the idle note)
- Test: `crates/worker/tests/worker.rs`, config unit tests, `crates/bin/walle/src/backfill.rs` unit tests (with `MemoryBackfills`)

**Interfaces — Produces (config):**
```yaml
sources:
  - id: pg
    initial_snapshot: false        # default; true → every published table, all pipelines, on the first start with it
    backfill:                      # all optional, defaults as BackfillConfig
      chunk_size: 5000             # 1..=1_000_000
      max_tables: 2                # 1..=64
      max_pending_chunks: 2        # 1..=16
      max_rows_per_second: null
pipelines:
  - id: p
    initial_snapshot: false        # true → every published table of its source, this pipeline only
```
CLI (`--config` as for `dlq`):
- `walle backfill start --source <id> --table <schema.table>... [--filter <sql>] [--pipeline <id>...]` prints one line per backfill: id, table, state.
- `walle backfill list [--source <id>] [--state <s>...] [--json]`.
- `walle backfill status <id> [--json]` prints state, rows, chunks, evicted, the estimate and progress %, cursor, error and times.
- `walle backfill cancel <id>`.

Startup: `run.rs` passes each source's initial-snapshot requests (key `"source"`, or `"pipeline:<id>"` with its targets) into the reader. Before the pipeline starts, the reader calls `create_initial` with the publication's tables (`seed::read_publication_tables`).

- [ ] **Step 1: Write failing tests.**
  - `worker.rs::skips_backfill_rows_not_targeting_pipeline`: rows with `pipelines: Some(["other"])` are committed past and not delivered. `None`, and lists containing the pipeline, are delivered.
  - `config.rs::backfill_knobs_parse_and_validate`: out-of-range values give errors naming `sources[0].backfill.chunk_size`, and so on. `config_without_backfill_keys_uses_defaults`.
  - `config.rs::pipeline_initial_snapshot_needs_its_source`.
  - `backfill.rs::start_creates_one_per_table_and_prints_ids`; `start_rejects_unknown_source`; `start_rejects_unknown_pipeline_target`; `status_prints_progress`; `cancel_of_finished_backfill_is_an_error`; `list_json_is_an_array`.
  - `stream.rs::initial_snapshot_is_created_once` (ignored): two reader starts with the flag; the backfills are created once.
- [ ] **Step 2: Run** `cargo test -p walle-worker -p walle` and confirm FAIL.
- [ ] **Step 3: Implement** as described.
- [ ] **Step 4: Run** `just ci`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(backfill): initial snapshot, per-pipeline targeting, walle backfill CLI`.

### Task 9: End-to-end ordering suite, docs, version matrix (most capable model for the tests)

**Files:**
- Modify: `crates/bin/walle/tests/e2e.rs`, `README.md` (Known limitations), `HANDOFF.md` (a "Backfills (plan 4a)" section with the measured idle-source chunk wait and e2e timings)
- Test: `crates/bin/walle/tests/e2e.rs` (ignored)

Shared helper `assert_backfill_order(changes, final_rows)`. For every key:
- (a) the delivered sequence, with duplicates of redelivery removed, never puts a `Read` row after a stream change whose commit is newer than the row's snapshot. Check this by the row's value, using a monotone `version` column the writers increment.
- (b) the last delivered state equals the source row (or the key is deleted).
- (c) every source row present at the end, and not later deleted, was delivered at least once by a `Read` row or by a stream change.

- [ ] **Step 1: Write the tests** (each ignored, needs Docker):
  - `e2e_backfill_under_concurrent_writes_keeps_per_key_order`: 20k rows, 4 writers updating random keys (incrementing `version`) during a backfill with chunk size 500. Apply `assert_backfill_order`, and the `walle.backfill.evicted` counter is greater than 0.
  - `e2e_backfill_with_open_transaction_across_chunk`: a transaction that updates keys in the first chunk's range stays open across the chunk. One variant commits it, one rolls it back. The order helper passes, and the rollback variant's keys arrive as `Read` rows with their old values.
  - `e2e_sync_rep_lingering_commit_is_not_reordered`: container started with `synchronous_standby_names = 'walle_never'` and `synchronous_commit = local`. One transaction runs `SET LOCAL synchronous_commit = remote_write`, updates key 1 and commits; it hangs in the sync-rep wait. Start a backfill and wait until `walle.backfill.chunks{outcome="abandoned",reason="lingering"}` ≥ 1, then `pg_cancel_backend` the waiter. The order helper passes for key 1.
  - `e2e_reader_crash_mid_backfill_resumes_in_order`: hard-kill walle after ≥ 2 chunks (like `e2e_hard_kill_restart_loses_nothing_and_keeps_order`), with writers still running; restart. The backfill completes and the order helper passes.
  - `e2e_backfill_crash_mid_chunk_no_reorder`: a `FlakyLog`-style fault (append failure on one partition) during a chunk emit; the order helper passes and the backfill completes.
  - `e2e_backfill_on_idle_source_completes`: no writes; 3 chunks; completes within 120 s; record the per-chunk `wait` p50 and max.
  - `e2e_initial_snapshot_per_pipeline`: two pipelines on one source, only one with `initial_snapshot: true`. Pre-existing rows reach only that one; live changes reach both.
  - `e2e_filtered_backfill_emits_only_matching_rows`.
  - `e2e_source_db_untouched_by_backfill`: after a backfill, the source has no relations, functions, sequences or event triggers that the setup did not create (catalog diff).
- [ ] **Step 2: Run** them on PG 17 and fix the implementation (not the assertions) until they pass. A real ordering bug goes back to the owning task's code, with a regression unit test.
- [ ] **Step 3: Docs.**
  - README: "Backfills" Known limitations:
    - PK required;
    - `Op::Read` semantics;
    - at-least-once duplicates after a redo;
    - an update with unchanged TOAST values carries NULLs (as for streaming);
    - the idle-source wait;
    - a long-running source transaction stalls backfills via `history_gap`;
    - backfills run only in the reader process of their source.
  - HANDOFF: the 4a section and the 4b list.
- [ ] **Step 4: Run** `just ci`, then `cargo test --workspace -- --ignored` with `WALLE_TEST_PG` unset (17), then again with `WALLE_TEST_PG=15` and `WALLE_TEST_PG=19`. Expected: all PASS. Record the counts for the report. Stop any containers left behind.
- [ ] **Step 5: Commit** `test(backfill): end-to-end ordering suite; docs`.

---

## Execution notes (for subagent-driven development)

- Models:
  - most capable for the T4, T5, T7 and T9 implementers and their reviewers, and for the final whole-branch review;
  - standard for T1, T2, T3, T6 and T8, with standard reviewers, except T6's review, which uses the most capable model because decoding equivalence is load-bearing for eviction.
- Order: T1 → T2 and T3 (independent) → T4 → T5 → T6 → T7 → T8 → T9. T4 needs only T1 and T3.
- The ledger goes in `.superpowers/sdd/2026-11-26-backfills/`. Before the workspace is deleted, the rulings and deferred minors are copied to `docs/superpowers/plans/2026-11-26-backfills-decisions.md`, in the format of the earlier records.
