# walle Log Retention and Backlog Limits (plan 10) Implementation Plan

> **Revision 2 (owner approval, 2026-11-30):** every recommended answer approved, except D4: orphaned groups are reported loudly and forgotten automatically after `log.orphan_grace` (default 24h; the first sighting stored in `walle.log_orphans` so the timer survives restarts; a re-added pipeline within the grace resumes normally; each automatic forget is audited and counted). D7 stands only if Task 1's probe passes: lost rows or a reader crash loop stop the plan. Tasks 2, 3, 5, 7, 8, 9 and 13 carry the D4 change.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The internal log stops growing without bound. Entries every consumer group of a partition has committed past are deleted. Each pipeline's undelivered backlog has `max_messages`, `max_bytes` and `max_age` limits with `discard: block` (the default: every reader stops appending, so the WAL waits on the source) or `discard: old` (the pipeline's oldest backlog is skipped and recorded). Log size and backlogs show in metrics, `/api/v1`, the UI, `walle check` and `walle describe`.

**Architecture:** Retention stays a batched `DELETE` on `walle.log_batches`, followed every few seconds by a `VACUUM` the janitor runs (decisions D1, measured: the table stays at 1.5× its live data). A new `walle.log_starts` row per partition holds the low watermark; trims move it in the same transaction as their delete. A *floor* per (group, partition) in `walle.log_floors` is how `discard: old` works: the floor moves, retention trims up to it, and the worker that finds its next offset trimmed skips to the floor and records the range. Only the worker ever moves its committed offset, so exactly-once's *K*/*W* rules are unchanged. Every process with the reader or worker role runs one *log janitor*. It samples usage once a second, publishes the block state to its readers' emitters, raises floors under a per-group advisory try-lock, and trims under a per-partition advisory try-lock. So it is safe on every instance and needs no leader. Byte accounting is a running byte offset: `log_heads.next_byte` and `log_batches.start_byte`, written by the append that already holds the head row lock.

**Tech Stack:** the existing workspace (Rust 1.100, MSRV 1.95, edition 2024, sqlx 0.8 on Postgres 15–19, tokio, OpenTelemetry, axum + utoipa, React 19 UI). No new crates. `std::fs::File::try_lock` (stable since 1.89) for the test port lock. `proptest` 1.12 (a workspace dependency already used by `walle-core`; added as a dev-dependency of `walle-testkit`) for the property test.

**Spec:** the plan-10 brief from the coordinating session (retention, limits with `discard: block | old`, visibility, hardening items, tests). Also:
- `HANDOFF.md`: "Internal transport v0.1" (the log design), "Failure handling & delivery guarantees" (parking limits and `discard`), "Exactly once (plan 5b)" (*K*, *S*, *W*), "Management API (plan 8a)" (pause, D15 lag, D19 growth warning), "Flaky tests" (the port allocator), and the Bench sections.
- Code: `crates/core/src/log.rs` (`LogStore`), `crates/core/src/emit.rs` (`LogEmitter`), `crates/log-sql/src/postgres.rs` (module docs are the concurrency reference), `crates/worker/src/partition.rs` and `partition/exactly_once.rs`, `crates/bin/walle/src/{run,config,check,describe,heartbeat}.rs`, `crates/api/src/{status,dto}.rs`, `ui/src/pages/{overview,pipeline}`.
- Open questions and recommended answers: `2026-12-04-log-retention-decisions.md`. Tasks follow the recommended answers; a different ruling changes only the tasks the decision names.

## Global Constraints

- Rust 1.100 toolchain, MSRV 1.95, edition 2024, `unsafe_code` forbidden. `just ci` (fmt, clippy `-D warnings`, tests) stays green after every task.
- Docker tests are `#[ignore]` and use `WALLE_TEST_PG`. CI runs Postgres 15–19.
- Nothing is added to a source database. All new state lives in schema `walle` of the system DB.
- Never `discard: new`. `discard` accepts only `block` and `old`.
- No entry is deleted while any consumer group of its partition (including paused pipelines, orphaned groups and groups of pipelines with backfills running) still needs it: everything at or above `min over groups of max(committed, floor)` is kept.
- Every skipped entry is recorded: a `walle.log_discards` row, the `walle.log.discarded` counter and a rate-limited WARN log. Nothing is lost silently.
- Only the worker that holds a partition's lease moves that group's committed offset. The janitor never writes `consumer_offsets`.
- Migrations are forward-only and numbered after `0014_sessions.sql`. The downgrade guard and `walle migrate` keep working.
- Prefer maintained crates over custom code. No new dependency without a decision entry.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never reference other organizations or unrelated projects.

## Review Focus

1. **A pipeline added after the log was trimmed** must start at the log start, not at 0, and its first read must never be `Truncated`. A trim racing the registration must not delete what the registration chose. Test: `join_races_trim_without_truncation` (Task 3, Postgres).
2. **An existing system DB with a large untrimmed log** (every deployment before this plan): the migration must backfill `start_byte` correctly, and the first janitor run must delete the backlog in bounded batches (`log.retention.batch`), not in one transaction. Tests: `migration_backfills_start_byte` (Task 2) and `first_trim_of_a_large_log_is_batched` (Task 5).
3. **A pipeline removed from the config** leaves its consumer group behind. It must keep holding retention until `log.orphan_grace` has passed since it was first seen orphaned (counted across restarts), be reported loudly meanwhile, then be forgotten with an audit record; re-added within the grace it resumes from its committed offset. Tests: `orphan_group_holds_retention_and_is_reported`, `orphan_grace_survives_restart`, `readded_pipeline_within_grace_resumes` (Task 5).
4. **`discard: old` while an `exactly_once` worker has a transaction in flight**: no change is delivered twice and nothing is lost beyond the recorded range. Test: `eos_floor_raise_during_inflight_write_skips_exactly_the_range` (Task 6).
5. **A backfill running while `discard: block` trips**: the backfill's chunk appends wait like the stream's, the backfill neither fails nor reorders, and it finishes after the limit clears. Test: `backfill_waits_while_blocked_and_completes_in_order` (Task 6, e2e).

---

## File Structure

- `crates/log-sql/migrations/0015_log_retention.sql` (new): `log_heads.next_byte`, `log_batches.start_byte` (backfilled), `log_starts`, `log_floors`, `log_discards`, autovacuum settings on `log_batches` and its TOAST table.
- `crates/core/src/log.rs`: `LogError::Truncated`, `LogStore::join`, `LogStore::floor`.
- `crates/core/src/retention.rs` (new): the `LogRetention` trait, its value types, and the pure decisions `evaluate_backlogs` and `plan_discards`.
- `crates/core/src/emit.rs`: `AppendGate`, `LogEmitter::with_gate`.
- `crates/log-sql/src/postgres.rs`: byte accounting in `append`, gap detection in `read`, `join`, `floor`.
- `crates/log-sql/src/retention.rs` (new): `impl LogRetention for PgLog`.
- `crates/testkit/src/{memory_log.rs,retention_conformance.rs}`: the memory implementation and the shared conformance suite; `crates/testkit/src/ports.rs`: the cross-process port lock.
- `crates/worker/src/partition.rs`, `partition/exactly_once.rs`: `join` at start, `Truncated` handling.
- `crates/telemetry/src/`: the new instruments (`LogMetrics`) and `walle.log.discarded` in `WorkerMetrics`.
- `crates/bin/walle/src/janitor.rs` (new): the log janitor task. `config.rs`: `log.retention`, `log.backlog`, `pipelines[].backlog`. `cli.rs` + `log_cmd.rs` (new): `walle log status|forget-group`. `check.rs`, `describe.rs`, `run.rs`, `heartbeat.rs`, `main.rs` (masking writer).
- `crates/api/src/{dto,status}.rs`, `routes/log.rs` (new), `routes/pipelines.rs`: log status, pipeline backlog, discards. `openapi.json` regenerated.
- `ui/src/pages/overview/log-card.tsx` (new), `ui/src/pages/pipeline/{backlog-panel,discards-table}.tsx` (new), `pause-control.tsx`.
- `bench/src/main.rs`: `--retention` and the latency report.
- `README.md`, `HANDOFF.md`.

---

### Task 1: Append gate, and the replication slot under a long block (risk probe)

Do this first. It decides whether `discard: block` is safe as specified (D7). If the probe fails, stop and report before Task 2.

**Files:**
- Modify: `crates/core/src/emit.rs`
- Test: `crates/core/src/emit.rs` (unit), `crates/bin/walle/tests/e2e.rs`

**Interfaces:**
- Produces `walle_core::emit::AppendGate`: a cloneable handle around `tokio::sync::watch::Receiver<Option<Blocked>>`, with `AppendGate::open() -> AppendGate` (never blocks, the default), `AppendGate::channel() -> (watch::Sender<Option<Blocked>>, AppendGate)`, `fn blocked(&self) -> Option<Blocked>` and `async fn wait_open(&mut self)`.
- Produces `pub struct Blocked { pub pipelines: Vec<String>, pub reasons: Vec<LimitKind> }` (`LimitKind` from Task 4; until then define it in `emit.rs` and move it in Task 4: `Messages | Bytes | Age`).
- Produces `LogEmitter::with_gate(self, gate: AppendGate) -> Self`. Each partition's append task awaits `wait_open()` right before it calls `LogStore::append` for a non-empty batch. Empty appends (`fence`) never wait. Order and poisoning are unchanged: a waiting append holds its place in the partition's chain.

- [ ] **Step 1: Write the failing unit tests** in `emit.rs`:
  - `gate_holds_appends_until_open`: with a `MemoryLog` and a closed gate, `dispatch` of 3 batches resolves none within 200 ms and `end(p)` stays 0. After the sender sends `None`, all three resolve and the log holds them in dispatch order.
  - `fence_passes_a_closed_gate`: `fence(&["backfill:s"])` resolves while the gate is closed.
  - `gate_keeps_backfill_order`: `dispatch_as("backfill:s", ..)` behind a held `dispatch` is appended after it.
- [ ] **Step 2: Run** `cargo test -p walle-core emit::` — Expected: FAIL (no `AppendGate`).
- [ ] **Step 3: Implement** `AppendGate` and `with_gate`.
- [ ] **Step 4: Run** `cargo test -p walle-core` — Expected: PASS.
- [ ] **Step 5: Write the e2e risk probe** `e2e_reader_blocked_for_three_minutes_resumes_without_loss` (ignored, Docker). The source container runs with `wal_sender_timeout = 10s`. Start walle with one stdout-capturing pipeline and a test-only hook in `run.rs` that hands the test the gate's `watch::Sender` (`#[cfg(test)]`-free: a `RunHooks { append_gate: Option<watch::Sender<..>> }` argument that production passes as `None`). Write 1,000 rows, close the gate, write 5,000 rows over 180 s, assert:
  - the slot's `confirmed_flush_lsn` does not move past the LSN of the first blocked row while closed;
  - at most one reader restart is logged per 60 s (a walsender timeout followed by a reconnect is allowed, a crash loop is not);
  - after opening the gate, all 6,000 rows arrive in order, each once.
- [ ] **Step 6: Run** `cargo test -p walle --test e2e e2e_reader_blocked -- --ignored` on PG 17. Expected: PASS. Record in the task report whether the walsender timed out while blocked, and how the reader recovered. If rows are lost or the reader crash-loops, stop: D7 needs a new answer.
- [ ] **Step 7: Commit** `feat(core): append gate for log backpressure`.

---

### Task 2: Schema, byte accounting, log start, `Truncated` and `join`

**Files:**
- Create: `crates/log-sql/migrations/0015_log_retention.sql`
- Modify: `crates/core/src/log.rs`, `crates/log-sql/src/postgres.rs`, `crates/testkit/src/{memory_log.rs,log_conformance.rs}`, `crates/telemetry/src/metered_log.rs`
- Test: `crates/log-sql/tests/{conformance_postgres.rs,migrations.rs}`, `crates/testkit/tests/memory_log.rs`

**Interfaces:**
- Produces in `walle_core::log`:
  - `LogError::Truncated { partition: u32, offset: u64, start: u64 }`, message `"offset {offset} of partition {partition} was trimmed; the log starts at {start}"`.
  - `async fn join(&self, group: &ConsumerGroup, lease: &ConsumerLease, partition: u32) -> Result<Offset, LogError>` on `LogStore`: the committed offset, or, for a group with none, a new commit at the partition's log start, returned. Fenced like `commit`.
  - `async fn floor(&self, group: &ConsumerGroup, partition: u32) -> Result<Option<Offset>, LogError>` on `LogStore`.
  - `read` contract addition: `from` below the log start → `Truncated` (the start is the first retained offset; `from == start` is fine).
- Migration `0015_log_retention.sql`, exactly these objects:
  - `ALTER TABLE walle.log_heads ADD COLUMN next_byte bigint NOT NULL DEFAULT 0`
  - `ALTER TABLE walle.log_batches ADD COLUMN start_byte bigint`, backfilled per partition as the running sum of `octet_length(payload)` in offset order, then `SET NOT NULL`; `log_heads.next_byte` set to each partition's total.
  - `CREATE TABLE walle.log_starts (partition int PRIMARY KEY, start_offset bigint NOT NULL)`, one row per `log_heads` row, set to the partition's lowest `start_offset` (or its `next_offset` when it has no batch).
  - `CREATE TABLE walle.log_floors (grp text, partition int, floor_offset bigint NOT NULL, raised_at timestamptz NOT NULL DEFAULT now(), reason text NOT NULL CHECK (reason IN ('max_messages','max_bytes','max_age')), PRIMARY KEY (grp, partition))`
  - `CREATE TABLE walle.log_orphans (grp text PRIMARY KEY, first_seen timestamptz NOT NULL DEFAULT now())` (D4).
  - `CREATE TABLE walle.log_discards (seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, pipeline text NOT NULL, partition int NOT NULL, from_offset bigint NOT NULL, to_offset bigint NOT NULL, entries bigint NOT NULL, kind text NOT NULL CHECK (kind IN ('floor_raised','skipped')), reason text NOT NULL, at timestamptz NOT NULL DEFAULT now())` with `CREATE INDEX log_discards_by_pipeline ON walle.log_discards (pipeline, seq)`.
  - `ALTER TABLE walle.log_batches SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000, autovacuum_vacuum_cost_delay = 0, toast.autovacuum_vacuum_scale_factor = 0, toast.autovacuum_vacuum_threshold = 1000, toast.autovacuum_vacuum_cost_delay = 0)` (D1).
  - `init_meta` also seeds `log_starts` for a new log.
- Postgres `append`: the head select becomes `SELECT next_offset, next_byte ... FOR UPDATE`; the batch insert writes `start_byte = next_byte`; the head update adds the payload length. No new statement, no new lock.
- Postgres `read`: unchanged SQL. After the fetch, if `from < end` and the first returned batch starts after `from` (or none is returned), return `Truncated { start: <that batch's start, or end> }`.
- `join` on Postgres, one statement plus a read: `INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) SELECT $1, $2, s.start_offset, $3, $4 FROM walle.log_starts s WHERE s.partition = $2 FOR SHARE ON CONFLICT (grp, partition) DO NOTHING`, then the stored row's `next_offset`, with `ConsumerFenced` when the stored epoch is higher. The `FOR SHARE` on `log_starts` is what makes a concurrent trim (Task 5 locks the row `FOR UPDATE`) wait or be seen.

- [ ] **Step 1: Write the failing conformance tests** in `log_conformance.rs` (run for `MemoryLog` and `PgLog`), with these assertions:
  - `join_fresh_group_starts_at_log_start`: append 10 entries, trim to 4, `join` → `Offset(4)`, `committed` → `Some(Offset(4))`.
  - `join_returns_existing_commit`: commit 7, `join` → `Offset(7)`, no change.
  - `join_is_fenced_like_commit`: commit with epoch 5, `join` with epoch 4 → `ConsumerFenced`.
  - `read_below_start_is_truncated`: trim to 4; `read(p, Offset(2), 10)` → `Truncated { partition: p, offset: 2, start: 4 }`; `read(p, Offset(4), 10)` returns offsets 4..10.
  - `read_of_fully_trimmed_partition_is_truncated`: trim to `end`; `read(p, Offset(0), 1)` → `Truncated { start: end }`; `read(p, end, 1)` → empty.
  - `floor_is_none_until_raised`.
  Trimming arrives in Task 3. Until then these tests trim with a `#[doc(hidden)] pub async fn test_trim(&self, partition: u32, to: Offset)` on `MemoryLog` and `PgLog` (Postgres: delete the batches with `end_offset <= to`, set `log_starts`). Task 3 switches them to `LogRetention::trim` and deletes `test_trim`.
- [ ] **Step 2: Write the failing migration test** `migration_backfills_start_byte` in `crates/log-sql/tests/migrations.rs`: migrate to 0014, insert 3 partitions × 5 batches with payloads of known lengths, migrate to 0015, assert `start_byte` is the running sum per partition, `next_byte` the total, and `log_starts` the lowest offsets. Also `migration_0015_on_empty_log`.
- [ ] **Step 3: Run** `cargo test -p walle-testkit` and `cargo test -p walle-log-sql -- --ignored conformance migrations` — Expected: FAIL.
- [ ] **Step 4: Implement** the migration, the trait additions (defaults: none; every implementor implements them), `PgLog`, `MemoryLog` and the `MeteredLog` pass-through.
- [ ] **Step 5: Run** both suites again. Expected: PASS, and every existing conformance test still passes. Run the `bench` smoke (`walle-bench --rows 200000 --partitions 16 --repeat 1`) and note rows/s in the task report (the append change is one column; Task 10 measures properly).
- [ ] **Step 6: Commit** `feat(log): byte accounting, log start, Truncated and join`.

---

### Task 3: `LogRetention`: usage, trim, floors, discards

**Files:**
- Create: `crates/core/src/retention.rs`, `crates/log-sql/src/retention.rs`, `crates/testkit/src/retention_conformance.rs`
- Modify: `crates/core/src/lib.rs`, `crates/testkit/src/{lib.rs,memory_log.rs,log_conformance.rs}`, `crates/log-sql/src/lib.rs`
- Test: `crates/log-sql/tests/retention_postgres.rs` (new, ignored), `crates/testkit/tests/{retention_memory.rs,retention_property.rs}` (new; `proptest` becomes a dev-dependency of `walle-testkit`)

**Interfaces:**
- Produces in `walle_core::retention`:
  - `pub struct PartitionUsage { pub partition: u32, pub start: Offset, pub end: Offset, pub bytes: u64, pub oldest: Option<i64> /* unix µs of the first retained batch */ }`
  - `pub struct GroupUsage { pub group: String, pub partition: u32, pub committed: Offset, pub floor: Option<Offset>, pub entries: u64, pub bytes: u64, pub oldest: Option<i64> }`, measured from `max(committed, floor)`; bytes are whole batches from the one containing that offset.
  - `pub struct LogUsage { pub now: i64 /* the store's clock, unix µs */, pub partitions: Vec<PartitionUsage>, pub groups: Vec<GroupUsage> }`
  - `pub struct BatchSpan { pub start: Offset, pub end: Offset, pub bytes: u64, pub created_at: i64 }`
  - `pub struct FloorRaise { pub group: String, pub partition: u32, pub to: Offset, pub reason: LimitKind }`; `pub enum LimitKind { Messages, Bytes, Age }` with `as_str()` = `max_messages|max_bytes|max_age`.
  - `pub struct Trimmed { pub partition: u32, pub batches: u64, pub entries: u64, pub bytes: u64, pub start: Offset }`
  - `pub struct Discard { pub pipeline: String, pub partition: u32, pub from: Offset, pub to: Offset, pub entries: u64, pub kind: DiscardKind /* FloorRaised | Skipped */, pub reason: LimitKind, pub at: i64 }`
  - `#[async_trait] pub trait LogRetention: Send + Sync`:
    - `async fn usage(&self) -> Result<LogUsage, LogError>`: one round trip on Postgres.
    - `async fn trim(&self, partition: u32, keep: Duration, max_batches: u32) -> Result<Option<Trimmed>, LogError>`: `None` when another process holds the partition's trim lock; `Some` with zero counts when nothing is trimmable.
    - `async fn oldest_batches(&self, partition: u32, from: Offset, limit: u32) -> Result<Vec<BatchSpan>, LogError>`
    - `async fn raise_floors(&self, group: &str, raises: &[FloorRaise]) -> Result<Option<Vec<Discard>>, LogError>`: `None` when another process holds the group's limits lock. Floors only move up. Each effective raise writes one `floor_raised` record whose `from` is `max(committed, old floor)` read in the same transaction, and whose `entries` is `to - from` (no record when that is ≤ 0).
    - `async fn record_skip(&self, discard: &Discard) -> Result<(), LogError>`
    - `async fn discards(&self, pipeline: &str, after_seq: Option<i64>, limit: u32) -> Result<Vec<(i64, Discard)>, LogError>`
    - `async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32 /* rows */, LogError>`: deletes its `consumer_offsets`, `log_floors` and `log_orphans` rows and, in the same transaction, inserts one `walle.audit` row (`actor` `walle` with `actor_kind` `system` for `ForgetBy::Grace`, or the OS user with `actor_kind` `cli` for `ForgetBy::Cli`; action `log.forget_group`; resource `pipeline:<id>`; `request_id` a fresh uuid; `source_addr` `127.0.0.1`; params `{entries, bytes}` it held; result `ok`). The memory implementation keeps the audit rows in a `Vec` readable by tests.
    - `async fn mark_orphans(&self, orphans: &BTreeSet<String>, configured: &BTreeSet<String>) -> Result<Vec<(String, i64 /* first_seen, unix µs */)>, LogError>`: inserts a `log_orphans` row for each orphan that has none (`ON CONFLICT DO NOTHING`), deletes the rows of every group in `configured`, and returns every orphan with its stored `first_seen`.
    - `async fn vacuum(&self) -> Result<bool, LogError>`: `VACUUM (SKIP_LOCKED) walle.log_batches` on one pooled connection, between `pg_try_advisory_lock($VACUUM_LOCK_CLASS)` and `pg_advisory_unlock`; `false` when another process holds the lock. The memory implementation returns `true` and does nothing.
- Postgres `trim`, one READ COMMITTED transaction, statements in this order (lock order: trim lock, then `log_starts` row; never a `log_heads` row, so appends never wait on a trim):
  1. `SELECT pg_try_advisory_xact_lock($TRIM_LOCK_CLASS, $partition)`; false → roll back, `None`.
  2. `SELECT start_offset FROM walle.log_starts WHERE partition = $1 FOR UPDATE` → `s`.
  3. `F = SELECT min(GREATEST(c.next_offset, COALESCE(f.floor_offset, 0))) FROM walle.consumer_offsets c LEFT JOIN walle.log_floors f USING (grp, partition) WHERE c.partition = $1`. No group → `F = s`.
  4. With `keep > 0`: `F = min(F, end_offset of the last batch with created_at <= now() - keep)`.
  5. `hi` = the `end_offset` of the last of at most `max_batches` batches with `start_offset >= s AND end_offset <= F`, in offset order (bounded below by `s`, so dead index entries left of `s` are never rescanned). None → commit, zero counts.
  6. `DELETE FROM walle.log_batches WHERE partition = $1 AND start_offset >= s AND end_offset <= hi RETURNING end_offset - start_offset, octet_length(payload)`; `UPDATE walle.log_starts SET start_offset = hi`.
- Lock class constants go next to `EPOCH_LOCK_CLASS` in `postgres.rs`, with the module docs' "Lock order" section extended for trims, joins and floor raises.

- [ ] **Step 1: Write the failing conformance suite** `retention_conformance.rs` (memory and Postgres):
  - `trim_keeps_everything_a_group_needs`: groups A committed 30, B committed 10 → trim leaves `start == 10` (batch-aligned at or below 10), and `read(p, 10, ..)` works.
  - `trim_counts_floors`: B committed 10 with floor 25 → start moves to ≤ 25 and ≥ the batch boundary below 25.
  - `trim_with_no_groups_keeps_everything`.
  - `trim_respects_keep`: with `keep = 1h`, nothing is trimmed even though every group is past it.
  - `trim_is_bounded_by_max_batches`: 50 batches trimmable, `max_batches = 20` → 20 trimmed, start at the 20th batch's end.
  - `floors_only_move_up` and `raise_records_floor_raised_once`: raising to 40 then 30 leaves 40 and one record; `from` is `max(committed, old floor)`.
  - `usage_reports_bytes_entries_and_age`: three batches of 100, 200, 300 bytes; a group committed in the middle batch reports bytes 500 and that batch's `created_at`.
  - `forget_group_releases_retention` and `forget_group_writes_one_audit_row`.
  - `mark_orphans_keeps_first_seen` (a second call does not move it) and `mark_orphans_clears_configured_groups`.
  - `vacuum_runs_and_is_exclusive` (Postgres only): two concurrent `vacuum()` calls return one `true` and one `false`, or both `true` one after the other; `n_dead_tup` of `log_batches` drops after a trim and a `vacuum()`.
  - `paused_group_holds_retention`: a group with no commits since setup keeps its entries (pause is just "no commits").
- [ ] **Step 2: Write the Postgres-only tests** in `retention_postgres.rs`:
  - `concurrent_trims_on_two_handles_never_double_delete`: two `PgLog`s trimming one partition in a loop for 5 s while appends and commits run; every result is `None` or a disjoint range; total trimmed entries equal `start` at the end.
  - `trim_never_blocks_appends`: with a trim transaction held open (test hook: a `PgLog` method `trim_holding(..)` under `#[doc(hidden)]`), an append to the same partition commits within 100 ms.
  - `join_races_trim_without_truncation` (Review Focus 1): 200 rounds; in each, an existing group commits `end` while `join` of a fresh group runs concurrently with `trim(p, 0, u32::MAX)`; afterwards `read(p, joined, 1)` never returns `Truncated` and the log start is at most `joined`.
  - `usage_is_one_round_trip`: with `pg_stat_statements` off, count statements via a connection-level counter on the read pool (assert 1).
- [ ] **Step 3: Write the property test** `retention_never_deletes_needed_entries` (proptest against `MemoryLog`, 256 cases, in `crates/testkit/tests/retention_property.rs`): random sequences of append (1..200 entries), commit (monotone per group, ≤ end), join of a new group, raise floor, trim (random `max_batches`), and read from each group's committed offset. Invariants after every op: `start <= min_g max(committed_g, floor_g)`; a read from a group's committed offset is `Truncated` only if that group's floor is above it; every offset at or above `start` reads back the change appended there.
- [ ] **Step 4: Run** `cargo test -p walle-testkit` and `cargo test -p walle-log-sql --test retention_postgres -- --ignored`. Expected: FAIL.
- [ ] **Step 5: Implement** `LogRetention` for `MemoryLog` and `PgLog`. Remove `test_trim` and point Task 2's tests at `trim`.
- [ ] **Step 6: Run** all of the above. Expected: PASS.
- [ ] **Step 7: Commit** `feat(log): retention store (usage, trim, floors, discards)`.

---

### Task 4: Backlog limits: config and pure decisions

**Files:**
- Modify: `crates/core/src/retention.rs`, `crates/bin/walle/src/{config.rs,describe.rs}`, `examples/walle.yaml`
- Test: unit tests in both files; `crates/bin/walle/tests/describe.rs` (or the existing describe test module)

**Interfaces:**
- Produces in `walle_core::retention`:
  - `pub struct BacklogLimits { pub max_messages: Option<u64>, pub max_bytes: Option<u64>, pub max_age: Option<Duration>, pub discard: BacklogDiscard }`; `pub enum BacklogDiscard { Block, Old }` (no `New`).
  - `pub fn evaluate_backlogs(usage: &LogUsage, limits: &dyn Fn(&str) -> BacklogLimits) -> Vec<BacklogState>` with `pub struct BacklogState { pub group: String, pub entries: u64, pub bytes: u64, pub age: Option<Duration>, pub over: Vec<LimitKind>, pub discard: BacklogDiscard }`. Totals are summed over the group's partitions; age is from the oldest partition. A limit is over when the value is **at or above** it.
  - `pub fn plan_discards(state: &BacklogState, limits: &BacklogLimits, usage: &LogUsage, oldest: &BTreeMap<u32, Vec<BatchSpan>>) -> Vec<FloorRaise>`: for a `discard: old` group that is over, take batches oldest first across partitions (by `created_at`, then partition) until every limit is under, and return one raise per touched partition to the end of its last taken batch. The reason is the first over limit in the order `max_bytes`, `max_messages`, `max_age`.
- Config (`crates/bin/walle/src/config.rs`), defaults per D11:
  ```yaml
  log:
    partitions: 16
    orphan_grace: 24h   # forget a group whose pipeline no running instance has, after this; null = never
    retention:
      keep: 0s          # delivered entries kept at least this long
      interval: 1s      # janitor tick, 100ms..60s
      batch: 5000       # batches deleted per partition per tick, >= 100
      vacuum_every: 5s  # janitor VACUUM of log_batches after trims, 1s..10min
    backlog:            # default for every consumer group, configured or orphaned
      max_messages: null
      max_bytes: 10GiB
      max_age: null
      discard: block    # block | old
  pipelines:
    - id: orders
      backlog: { max_bytes: 1GiB, discard: old }   # per-field override of log.backlog
  ```
  Validation: `orphan_grace` null or `>= 1m`; `max_bytes >= 1MiB`, `max_messages >= 1`, `max_age > 0`; `discard: new` is rejected with "discard must be block or old (walle never discards new changes)". `pipelines[].backlog` fields override `log.backlog` field by field.
- `describe` (text and `--json`) prints `log.retention` and each pipeline's effective `backlog`, marking inherited values (`(default)`).

- [ ] **Step 1: Write the failing unit tests** for `evaluate_backlogs` (at-limit counts as over; no limits never over; orphan groups use the default) and `plan_discards`:
  - `plan_discards_takes_oldest_across_partitions`: partitions 0 and 1 with interleaved `created_at`; `max_messages` 300 over by 150 → raises cover exactly the 2 oldest batches of 100, one per partition.
  - `plan_discards_never_splits_a_batch` and `plan_discards_for_block_is_empty`.
  - `plan_discards_stops_when_batches_run_out` (returns what it has; the next tick continues).
- [ ] **Step 2: Write the failing config tests**: defaults, override merge, `discard: new` rejected with that message, the bounds above, and `example_config_is_valid` still passing with the new commented block.
- [ ] **Step 3: Run** `cargo test -p walle-core retention` and `cargo test -p walle config` — Expected: FAIL.
- [ ] **Step 4: Implement.** Move `LimitKind` here from `emit.rs`.
- [ ] **Step 5: Run** them and the describe tests. Expected: PASS.
- [ ] **Step 6: Commit** `feat(config): backlog limits and retention settings`.

---

### Task 5: The log janitor

**Files:**
- Create: `crates/bin/walle/src/janitor.rs`
- Modify: `crates/bin/walle/src/run.rs`, `crates/telemetry/src/lib.rs` (+ a `LogMetrics` module), `crates/core/src/instances.rs`, `crates/bin/walle/src/heartbeat.rs`
- Test: `crates/bin/walle/src/janitor.rs` (unit, memory log), `crates/bin/walle/tests/janitor.rs` (new, ignored, Postgres)

**Interfaces:**
- Consumes: `LogRetention` (Task 3), `evaluate_backlogs`, `plan_discards`, `BacklogLimits` (Task 4), `AppendGate` (Task 1).
- Produces `janitor::spawn(log: Arc<dyn LogRetention>, settings: JanitorSettings, limits: Arc<dyn Fn(&str) -> BacklogLimits + Send + Sync>, block_tx: Option<watch::Sender<Option<Blocked>>>, metrics: LogMetrics, shutdown: CancellationToken) -> (JoinHandle<()>, watch::Receiver<JanitorReport>)`.
  - `JanitorSettings { interval, keep, batch, vacuum_every, orphan_grace: Option<Duration>, configured: BTreeSet<String> /* pipeline ids in this config */ }`, plus `registry: Arc<dyn InstanceRegistry>` to read the other instances' configured pipelines.
  - `JanitorReport { usage: Option<LogUsage>, backlogs: Vec<BacklogState>, blocked: Option<Blocked>, orphans: Vec<String> }`, used by the heartbeat and `walle log status`.
- Each tick, in order: `usage()`; `evaluate_backlogs`; send the block state (groups over a limit with `discard: block`) to `block_tx` when set; for each `discard: old` group that is over, `oldest_batches` per partition from `max(committed, floor)` (limit `batch`) then `plan_discards` then `raise_floors`; then `trim(p, keep, batch)` for every partition; then, when anything was trimmed since the last `vacuum()` and `vacuum_every` has passed, `vacuum()`. A backend error logs WARN (once a minute) and the tick ends; the last block state is kept (fail closed: a blocked reader stays blocked while usage cannot be read).
- `run.rs` spawns one janitor per process whose roles include `reader` or `worker`. Readers get `LogEmitter::with_gate` with the janitor's gate (reader processes only pass `block_tx`).
- Logs: WARN when a pipeline starts or stops blocking (with the limit, value and the sources stopped), repeated every 60 s while blocked; WARN on every effective floor raise (pipeline, partition, range, entries, reason).
- `InstanceReport` gains `pipelines: Vec<String>` (the ids in its config), `blocked: Option<Blocked>` and `log: Option<LogSummary { bytes, entries, oldest_age_secs }>` (serde defaults for old reports). Every instance reports `pipelines`, the API-only ones included.
- Orphans (D4), each tick after `usage()`: groups in `usage.groups` not in `configured` nor in any non-stale instance's `pipelines` (skipped entirely when the registry read fails or lists no instance); `mark_orphans`; WARN on the first tick and every 10 minutes per orphan (with its age, what it holds, the remaining grace and the `forget-group` command); for each orphan whose `first_seen` is older than `orphan_grace` (by `usage.now`), `forget_group(group, ForgetBy::Grace)` and a WARN. A block caused by an orphan says so in its WARN.
- Metrics (`LogMetrics`, observable gauges fed from the last report, plus counters):
  - `walle.log.size` (bytes, by `partition`), `walle.log.entries` (by `partition`), `walle.log.age` (s, by `partition`);
  - `walle.backlog.changes`, `walle.backlog.bytes`, `walle.backlog.age` (by `pipeline`);
  - `walle.backlog.blocked` (0/1 by `pipeline`);
  - `walle.log.trimmed.entries`, `walle.log.trimmed.bytes` (counters), `walle.log.trim.duration` and `walle.log.vacuum.duration` (histograms, s);
  - `walle.log.floor.raised` (counter of entries, by `pipeline`, `reason`);
  - `walle.log.orphans` (gauge) and `walle.log.orphans.forgotten` (counter).
  Every janitor reports the same gauges; README says to aggregate them with `max`.

- [ ] **Step 1: Write the failing unit tests** (memory log, manual clock via short intervals):
  - `janitor_trims_what_every_group_passed`, `janitor_blocks_and_unblocks` (over → `Some(Blocked)` with the pipeline; under → `None`), `janitor_raises_floors_for_discard_old` (one `floor_raised` record with the exact range), `janitor_keeps_block_state_on_usage_error` (a failing store wrapper).
  - `orphan_group_holds_retention_and_is_reported` (Review Focus 3): a group not in `configured` keeps its entries, appears in `orphans`, and with a default `max_bytes` it blocks once over.
  - `orphan_is_forgotten_after_grace`: with `orphan_grace = 2s`, the orphan is forgotten after it, one audit row is written, the counter is 1 and retention moves past its offset.
  - `orphan_grace_survives_restart`: a janitor marks the orphan, is dropped, a new one starts 1.5 s later with `orphan_grace = 2s` and forgets it within ~0.5 s, not 2 s.
  - `readded_pipeline_within_grace_resumes`: an orphan marked, then its id put back in `configured`: its `log_orphans` row goes, its committed offset is unchanged, and it is never forgotten.
  - `pipeline_on_another_instance_is_not_orphaned`: a group missing from this config but listed in another non-stale instance's report is not an orphan.
  - `no_orphans_judged_without_registry`: a failing registry → no `mark_orphans`, no forget.
  - `first_trim_of_a_large_log_is_batched` (Review Focus 2): 20,000 trimmable batches, `batch = 5000` → 4 ticks, each trim ≤ 5,000 batches.
- [ ] **Step 2: Write the failing Postgres tests** `crates/bin/walle/tests/janitor.rs`:
  - `two_janitors_share_the_work`: two janitors on one system DB for 10 s with appends and commits; no errors, the log start ends at the minimum committed offset, and `log_discards` holds no duplicate `floor_raised` for one raise.
  - `janitor_trim_keeps_append_latency`: append p99 with the janitor running is within 2× of without it over 2,000 appends (a coarse guard; Task 10 measures).
- [ ] **Step 3: Run** — Expected: FAIL. **Step 4: Implement.** **Step 5: Run** `cargo test -p walle janitor` and `-- --ignored janitor`. Expected: PASS.
- [ ] **Step 6: Commit** `feat: log janitor (retention, limits, metrics)`.

---

### Task 6: Workers: `join`, trimmed offsets and skips

**Files:**
- Modify: `crates/worker/src/partition.rs`, `crates/worker/src/partition/exactly_once.rs`, `crates/worker/src/lib.rs` (`WorkerError::LogTruncated`), `crates/telemetry/src/lib.rs` (`WorkerMetrics::discarded`)
- Test: `crates/worker/tests/retention.rs` (new), `crates/worker/tests/exactly_once.rs`, `crates/bin/walle/tests/e2e.rs`

**Interfaces:**
- Consumes: `LogStore::join`, `LogStore::floor`, `LogError::Truncated` (Task 2); `LogRetention::record_skip` (Task 3; the worker is given `Option<Arc<dyn LogRetention>>`, `None` in tests that do not trim).
- `load_committed` calls `join` instead of `committed` (the "0 if none" fallback goes away). `exactly_once` reconcile treats the joined offset as *W* (a sink *K* below it is still `SinkDiverged`).
- On `Truncated { offset, start }` from a read at the worker's position `x`: read `floor(group, partition)` = `f`.
  - `f > x`: skip to `f`. `record_skip(Discard { from: x, to: f, entries: f - x, kind: Skipped, reason: <the floor's reason>, .. })`, add `f - x` to `walle.log.discarded{pipeline, reason}`, WARN (once a minute per partition), then: `at_most_once` and `at_least_once` commit `f`; `exactly_once` writes an empty `SinkSession::write(vec![], SinkCommit { next: f, seq: S + 1, epoch })` and on `Committed` commits *W* = `f`.
  - otherwise: `WorkerError::LogTruncated { partition, offset: x, start }`, fatal ("offset {x} of partition {p} was trimmed while this pipeline still needed it; this is a bug, please report it"). Never a silent skip.
- Parked changes are untouched by a skip: retries, `exhausted` and `on_failure.limits` work as before. A blocked key's changes inside the skipped range are skipped like any other.

- [ ] **Step 1: Write the failing worker tests** (`MemoryLog`, `MemoryTxnSink`):
  - `fresh_pipeline_starts_at_log_start`: trim to 50 before the worker starts; it delivers 50.. and commits.
  - `floor_raise_skips_and_records_exact_range` for `at_least_once` and `at_most_once`: worker paused at 20, floor raised to 60 and trimmed; on resume the worker records `Skipped [20, 60)`, counts 40, delivers 60.., and nothing below 60 after the skip.
  - `eos_floor_raise_during_inflight_write_skips_exactly_the_range` (Review Focus 4): the sink holds a write of [20, 30) open while the floor is raised to 60 and trimmed; after the write commits, the worker's next read is `Truncated`, it records `Skipped [30, 60)`, commits an empty transaction to 60, and the sink has [20, 30) and 60.. once each.
  - `truncated_without_floor_is_fatal`: trim past the group's commit with `MemoryLog::test_trim_unchecked` (a `#[doc(hidden)]` helper that ignores consumer groups) → `WorkerError::LogTruncated`.
  - `skip_keeps_parked_keys_blocked`: a dead-parked key stays blocked after a skip; its parked entry still redelivers.
- [ ] **Step 2: Run** `cargo test -p walle-worker --test retention` — Expected: FAIL. **Step 3: Implement.** **Step 4: Run** the whole `walle-worker` suite. Expected: PASS.
- [ ] **Step 5: Write the e2e tests** (ignored, Docker), wiring included:
  - `e2e_discard_old_records_and_delivers_the_rest`: two pipelines on one source, one paused with `backlog: { max_messages: 500, discard: old }`; write 3,000 rows; resume; the paused pipeline's delivered ∪ `log_discards` skipped ranges equals every log entry of its partitions exactly once; the other pipeline got all 3,000.
  - `e2e_block_stops_every_reader_and_resumes` (D7): two sources, one pipeline per source; pipeline A paused with `max_messages: 500`; source B's reader also stops (status `blocked` names A); resume A; both deliver everything once, in order per key.
  - `backfill_waits_while_blocked_and_completes_in_order` (Review Focus 5): start a 2,000-row backfill while blocked; it reports running, not failed; after the resume `assert_backfill_order` passes.
- [ ] **Step 6: Run** the three e2e tests on PG 17. Expected: PASS.
- [ ] **Step 7: Commit** `feat(worker): start at the log start and skip discarded ranges`.

---

### Task 7: API status and the pause warning

**Files:**
- Modify: `crates/api/src/{dto.rs,status.rs,routes/pipelines.rs,routes/mod.rs,openapi.rs}`; create `crates/api/src/routes/log.rs`; regenerate `openapi.json` (`just openapi`)
- Test: `crates/api/tests/{status.rs,log.rs (new)}`

**Interfaces:**
- `PipelineStatus.backlog: BacklogView { changes, bytes, oldest_age_secs: Option<f64>, limits: LimitsView { max_messages, max_bytes, max_age_secs, discard }, state: "ok" | "blocking" | "discarding", discarded: u64 /* skipped entries, all time */ }`, read from the store on request with the existing 2 s lag cache.
- `GET /api/v1/log` (action `ReadStatus`, added to the route table in `authz.rs`): `LogStatus { partitions: Vec<PartitionUsageView>, bytes, entries, oldest_age_secs, physical_bytes /* pg_total_relation_size of log_batches */, blocked: Option<BlockedView>, orphans: Vec<OrphanView { group, first_seen, forget_at: Option<String>, entries, bytes }>, retention: { keep_secs, interval_secs } }`.
- `GET /api/v1/pipelines/{id}/discards?after=<seq>&limit=<n ≤ 500>` (action `ReadDlq`): `Vec<DiscardView>`.
- `SourceStatus.blocked: Option<BlockedView>`: set when its readers report a block.
- `PAUSE_GROWTH_WARNING` becomes a function of the pipeline's effective limits, e.g. `"while paused the backlog grows by the source's change rate; at 10 GiB (backlog.max_bytes) every source stops reading and the WAL is retained on the sources (discard: block)"`, and for `old`: `"...; past 1 GiB (backlog.max_bytes) the oldest changes are discarded and recorded (discard: old)"`. Wording pinned by a test.

- [ ] **Step 1: Write the failing tests**: `pipeline_status_reports_backlog_and_limits`, `log_status_lists_partitions_orphans_and_block`, `discards_page_by_seq`, `pause_warning_names_the_limit_and_policy` (both policies), and `every_route_has_an_action` still passing with the new routes.
- [ ] **Step 2: Run** `cargo test -p walle-api` — Expected: FAIL. **Step 3: Implement**, then `just openapi`. **Step 4: Run.** Expected: PASS, including `openapi_json_is_current`.
- [ ] **Step 5: Commit** `feat(api): log status, pipeline backlog and discards`.

---

### Task 8: UI: overview log card, pipeline backlog and discards

**Files:**
- Create: `ui/src/pages/overview/log-card.tsx`, `ui/src/pages/pipeline/backlog-panel.tsx`, `ui/src/pages/pipeline/discards-table.tsx` (+ tests next to them)
- Modify: `ui/src/pages/overview/overview-page.tsx`, `ui/src/pages/pipeline/pipeline-page.tsx`, `ui/src/pages/pipeline/pause-control.tsx`, `ui/src/api/schema.gen.ts` (regenerated), `ui/src/app/queries.ts`

**Interfaces:** consumes `GET /api/v1/log`, `PipelineStatus.backlog`, `GET /api/v1/pipelines/{id}/discards` (Task 7).

- [ ] **Step 1: Write the failing tests** (vitest + Testing Library, as the existing page tests):
  - `log card shows size, entries, oldest age and a blocked banner naming the pipelines`;
  - `log card lists orphaned groups with what they hold and when they will be forgotten`;
  - `backlog panel shows each set limit as a usage bar and the policy`; `unset limits read "no limit"`;
  - `discards table lists ranges with reason and kind and pages by seq`; it is hidden when the caller lacks the `ReadDlq` action;
  - `pause control shows the server's warning text` (replace the pinned growth text in `pipeline-page.test.tsx`).
- [ ] **Step 2: Run** `cd ui && bun run test` — Expected: FAIL. **Step 3: Implement** with the existing components and theme tokens. **Step 4: Run** `just ui-check` (generated client, lint, typecheck, tests, build) and `just licenses`. Expected: PASS.
- [ ] **Step 5:** Refresh `docs/screenshots/` for the overview and pipeline pages with the demo compose (`just compose-smoke` setup).
- [ ] **Step 6: Commit** `feat(ui): log size, backlog limits and discards`.

---

### Task 9: CLI: `walle log`, `check` and `describe`

**Files:**
- Create: `crates/bin/walle/src/log_cmd.rs`
- Modify: `crates/bin/walle/src/{cli.rs,main.rs,check.rs}`
- Test: `crates/bin/walle/tests/log_cmd.rs` (new, ignored), `check.rs` unit tests

**Interfaces:**
- `walle log status [--json]`: the `LogStatus` of Task 7 computed directly from the system DB (`usage()` plus the config), like `walle dlq`. Never migrates; refuses pending migrations.
- `walle log forget-group <id> [--yes]`: calls `forget_group(id, ForgetBy::Cli)`; refuses a group that is in the current config ("pipeline <id> is configured; remove it from the config first"), prints what it holds (entries, bytes) and asks for confirmation unless `--yes`; then `forget_group`. Its effect: retention no longer waits for the group. If the pipeline comes back later it starts at the log start.
- `walle check --connect`: a Warn finding per pipeline whose backlog is at or above 80 % of a limit; a Fail finding per blocked pipeline; a Warn per orphan group with when it will be forgotten and the `forget-group` command; a Warn when `log.orphan_grace` is `null`.

- [ ] **Step 1: Write the failing tests**: `log_status_json_matches_api_shape`, `forget_group_refuses_configured_pipeline`, `forget_group_releases_retention`, `check_warns_near_limit_and_fails_when_blocked`, `check_lists_orphans`.
- [ ] **Step 2: Run** — Expected: FAIL. **Step 3: Implement.** **Step 4: Run** `cargo test -p walle` and `-- --ignored log_cmd`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(cli): walle log status and forget-group`.

---

### Task 10: Chaos test and the retention benchmark

**Files:**
- Modify: `bench/src/main.rs`, `bench/README.md`
- Create: `crates/bin/walle/tests/retention_chaos.rs` (ignored)

**Interfaces:** consumes everything above.

- [ ] **Step 1: Write the chaos test** `retention_never_loses_needed_entries_under_chaos` (Postgres, 90 s): 2 `PgLog` handles each running a janitor (`interval = 100ms`, `batch = 200`); writers appending to 8 partitions; three pipelines (`at_least_once` with a flaky in-memory sink, `exactly_once` with `MemoryTxnSink`, one paused for 30 s with `discard: block` and generous limits); every 5–10 s one worker task or janitor is aborted and restarted. Assert at the end: for each pipeline, every appended entry was delivered (at least once / exactly once) or lies in a recorded skipped range (none expected here); the log start equals the minimum committed offset (± one batch) after a final janitor tick; no `LogTruncated` error.
- [ ] **Step 2: Run** it 3 times. Expected: PASS each time; record the times.
- [ ] **Step 3: Add** `--retention on|off` (default `on`, janitor settings from the defaults) and per-operation latency (append and read p50/p99/p999 from exact samples, not buckets) to `walle-bench`. Report the steady-state size of `log_batches` with its TOAST table (sampled every 30 s) and its dead-tuple count; with retention on the size must plateau (the D1 measurement: about 1.5× the live data).
- [ ] **Step 4: Run** `walle-bench --rows 1000000 --writers 8 --batch 1000 --partitions 16 --repeat 3 --retention off` and `--retention on`, alternating, 3 pairs, recording the 1-minute load before each run. Gate: with retention on, median rows/s within 2 % of off, append p99 within 10 %, read p99 within 10 %. Over the gate: tune `retention.batch` and `interval` first, and report the numbers if still over. A run at load above 6 is recorded as inconclusive, not as a pass or fail.
- [ ] **Step 5: Commit** `test: retention chaos test and benchmark`.

---

### Task 11: Hardening: test ports and secret masking

**Files:**
- Modify: `crates/testkit/src/ports.rs`, `crates/testkit/src/pg.rs`, `crates/testkit/src/kafka.rs`, `crates/bin/walle/src/{config.rs,main.rs}`, `crates/telemetry/src/config.rs`
- Test: `crates/testkit/src/ports.rs` (unit), `crates/testkit/tests/ports_cross_process.rs` (new), `crates/bin/walle/src/config.rs` and `main.rs` unit tests

**Interfaces:**
- `ports::free_port() -> PortLease` (was `u16`): `PortLease { port: u16, _lock: std::fs::File }` holding an exclusive `File::try_lock` on `<temp_dir>/walle-test-ports/<port>.lock` for as long as the container helper keeps it (the `PgContainer` / `KafkaContainer` fields). A locked port is skipped. Docker's "port is already allocated" start error is retried on a fresh port by both helpers (Postgres up to its existing 3 attempts; Kafka the same).
- `Interpolated::patterns` also emits each percent-encoded form with lowercase hex digits.
- `main.rs::init_logging` wraps the fmt writer in a `MaskingWriter` (a `MakeWriter` that masks each formatted event with the config's `Interpolated` and `LiteralKeys` before writing), so every log line is masked, including those from long-running tasks. The config is loaded before logging; commands that log before the config is read keep the plain writer.
- `OtlpConfig` gets a manual `Debug` that prints the endpoint through `redact::redact_url` (userinfo and query removed).

- [ ] **Step 1: Write the failing tests**:
  - `ports_are_unique_across_processes`: the test binary re-executes itself (`std::env::current_exe`, env flag) as 4 children that each take 50 ports and hold them; the union has no duplicates.
  - `mask_lowercase_percent_encoding`: a value `p@ss/word` masked in `"p%40ss%2fword"`.
  - `log_lines_are_masked`: an event `warn!(error = "auth failed for https://u:s3cretvalue@h")` written through `MaskingWriter` with `s3cretvalue` interpolated contains `${TOKEN}` and not the value.
  - `otlp_debug_hides_credentials`: `format!("{:?}", OtlpConfig { endpoint: "https://u:pw@c:4317?token=x" .. })` contains neither `pw` nor `token=x`.
- [ ] **Step 2: Run** — Expected: FAIL. **Step 3: Implement.** **Step 4: Run** `cargo test -p walle-testkit -p walle -p walle-telemetry` and `cargo test -p walle-testkit -- --ignored pg_ports`. Expected: PASS.
- [ ] **Step 5:** Spans exported through OTLP are not masked by `MaskingWriter`. Check every span field that carries an error text in `crates/worker` and `crates/sources`; if any can hold an interpolated value, note it in README Known limitations (do not build a span processor in this plan).
- [ ] **Step 6: Commit** `fix: cross-process test port lock; mask every log line`.

---

### Task 12: The plan 8a 2 % gate, re-run

**Files:**
- Modify: `docs/superpowers/plans/2026-12-01-management-api-decisions.md` (measurement record), possibly `crates/telemetry/src/*` and the counter call sites (fallback)

- [ ] **Step 1:** Wait for a quiet machine: the 1-minute load under 6 for 5 minutes (`uptime`), Docker containers other than the bench stopped. If that does not happen during Phase 2, record "not run: load <values>" and skip to Step 4.
- [ ] **Step 2: Run** the D14 comparison: base `085d382` vs current `main` + this branch, `walle-bench --rows 1000000 --writers 8 --batch 1000 --partitions 16 --repeat 3 --retention off`, 3 alternating pairs, recording load per run.
- [ ] **Step 3:** A pooled median drop over 2 % with load under 6 in every run → implement the documented fallback (atomic totals next to each counter call, the SDK meter only when telemetry is on) and re-run. Otherwise record the pass.
- [ ] **Step 4: Commit** `docs: 2 % telemetry gate re-run` (and the fallback commit if made).

---

### Task 13: Docs and final verification

**Files:**
- Modify: `README.md` (new "Log retention and backlog limits" section; Configuration table; Metrics table; Management API; `walle log`; Known limitations), `HANDOFF.md` (new "Log retention (plan 10)" section: design, decisions, measurements, test times), `examples/walle.yaml`

- [ ] **Step 1:** README: how retention works (what is kept and why), the limits and both policies with the exact block scope (every reader, D7), what a discard records and where to see it, orphan groups and `forget-group`, defaults and how to size them, the janitor's cost, the `max` aggregation note for gauges, the upgrade note (migration 0015 backfills `start_byte`; the first ticks trim the old log in batches).
- [ ] **Step 2:** HANDOFF: the section above, including Task 1's probe result, Task 10's numbers and Task 12's outcome, and per-source log namespaces as the later redesign that would let `block` stop only one source (D7). Remove the "log has no size limit" statements from the plan 8a section (point to the new one).
- [ ] **Step 3: Run** `just ci`, `just deny`, `just ui-check`, `just docker-smoke`, and `cargo test --workspace --no-fail-fast -- --ignored` on PG 15, 17 and 19. Expected: all pass; record the counts and times in HANDOFF.
- [ ] **Step 4: Commit** `docs: log retention and backlog limits`. Stop before merging (the coordinator squash-merges).
