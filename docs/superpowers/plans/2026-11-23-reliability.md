# walle Reliability (3a) Implementation Plan — per-key parking, DLQ, delivery guarantees, log dedupe

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A failing message holds back only its own key (not its partition), is retried durably with backoff, and ends in a queryable dead-letter queue that operators control with `walle dlq …`; parked-store limits follow NATS discard semantics; sinks declare which delivery guarantees they support; replayed changes never duplicate in the log.

**Architecture:** A new `ParkingStore` trait in `walle-core` (delivery side, per pipeline) with an in-memory impl + conformance suite in `walle-testkit` and a Postgres impl in `walle-log-sql`. The worker's per-partition task becomes: drain due parked heads for its partition → read the log → deliver unparked changes → park failures and every later change of a parked key → commit past everything it delivered or parked. Retry processing lives in the same partition task (keys map to one partition, so no cross-task races). `LogStore::append` gains per-writer, per-partition replay dedupe. `SinkFactory::capabilities()` declares supported `DeliveryGuarantee`s; config validation rejects unsupported ones; `at_most_once` commits before delivering.

**Tech Stack:** existing workspace; `humantime` 2.4.0 (durations in YAML), `bytesize` 2.7.0 (sizes in YAML). No new infra.

**Spec:** `HANDOFF.md` — "Failure handling & delivery guarantees (decided 2026-11-23, plan 3a)", plus "Spike known limitations". Prior execution record: `docs/superpowers/plans/2026-11-22-spike-decisions.md`.

## Global Constraints

- Zero source-DB footprint, Durable-only ack rule, PG test matrix 15–19, `#[ignore]` + `WALLE_TEST_PG` for Docker tests — unchanged from the spike plan.
- Ordering invariant: for one pipeline and one group key, changes reach the sink in log order; a change is never delivered while an earlier change of the same key is parked in `retrying`, or in `dead` with `exhausted: block`.
- No silent loss: every change read from the log is either delivered, parked, or recorded as a tombstone (`walle.discarded`: pipeline, partition, log_offset, group_key, reason, at). Tombstones never hold payloads.
- Defaults: `retry {initial: 1s, max: 10m, max_attempts: null (forever), jitter ±15%}`, `exhausted: block`, `limits {max_messages: 100000, max_bytes: 256MiB, max_age: null}`, `discard: block`, `sink.delivery: at_least_once`.
- `discard` has exactly two values (NATS semantics): `block` = stop accepting new parked entries and stop advancing the partition (backpressure); `old` = purge the oldest entries of the pipeline (any status) to make room, tombstoned with reason `discarded_old`. `max_age` applies only to `dead` entries (purged with reason `expired`).
- Sink errors: `Retryable` → park as `retrying`; `Fatal` → park directly as `dead` (retrying cannot help).
- `exactly_once` exists in the enum and config, and validation rejects it for every current sink (`"<kind> does not support exactly_once"`).
- Squash-merge only; branch `feat/reliability`. Conventional commits.

## Review Focus

1. Crash between parking and committing the consumer offset must not lose or double-park: restart re-reads the batch and parking is idempotent on `(pipeline, partition, log_offset)`. (Tasks 3–5)
2. A key whose last parked entry is resolved must unblock, and a change of that key read in the same tick must not overtake a still-parked entry (single partition task owns both paths). (Task 5)
3. Operator `skip`/`discard`/`retry` while the worker runs: the worker must observe the new state on its next tick without restart and without reordering. (Tasks 5, 7)
4. `discard: block` at the limit must not busy-spin or drop anything; `discard: old` must tombstone every purged row, and purging a key's blocking head unblocks that key. (Task 5)
5. Log dedupe must not drop legitimately distinct changes that share a position (multi-table TRUNCATE: same position, different tables). (Task 1)
6. An all-or-nothing sink (webhook) failing one key must not park the other keys that shared its batch. (Task 5)

---

### Task 1: Replay dedupe in `LogStore::append`

**Files:** Modify `crates/core/src/log.rs` (trait docs), `crates/testkit/src/memory_log.rs`, `crates/testkit/src/log_conformance.rs`, `crates/testkit/tests/memory_log.rs`, `crates/log-sql/src/postgres.rs`, `crates/log-sql/tests/conformance_postgres.rs`. Create `crates/log-sql/migrations/0002_writer_positions.sql`.

**Interfaces — Produces:**
- Contract (document on `append`): per `(writer, partition)` the store remembers the last appended position `P` and the set `K` of `idempotency_key`s appended at exactly `P`. In a new batch, a change is **skipped** if `position < P`, or `position == P` and its idempotency key ∈ `K`. Remaining changes are appended in order; `P`/`K` are updated in the same transaction. The returned `OffsetRange` covers only appended changes (`start == end` when all were skipped). Positions within a batch are assumed non-decreasing (they are, from the reader).
- PG: `walle.writer_positions(writer text, partition int, position bytea not null, keys bytea[] not null, primary key (writer, partition))`, updated inside the existing append transaction after the fence check (lock order stays writer_epochs → log_heads → writer_positions).

- [ ] **Step 1: failing conformance checks** (pub fns + MemoryLog tests + `run_all` + ignored PG tests): `reappending_same_batch_appends_nothing` (append 3, re-append same 3 → empty range, `end` unchanged); `partial_replay_appends_only_new` (append positions 1..=3, then 2..=5 → only 4,5 appended); `same_position_distinct_keys_are_kept` (two changes, same position, tables `a`/`b` → both appended; re-append both → nothing); `dedupe_is_per_writer` (writer B may append a position writer A already used); `dedupe_is_per_partition`.
- [ ] **Step 2:** `cargo test -p walle-testkit` → FAIL; PG: `cargo test -p walle-log-sql -- --ignored` → FAIL.
- [ ] **Step 3:** Implement in MemoryLog and PgLog.
- [ ] **Step 4:** both suites PASS (PG 17); `just ci` PASS.
- [ ] **Step 5:** Commit `feat(log): skip replayed changes per writer and partition`.

### Task 2: Sink capabilities and `delivery` config

**Files:** Modify `crates/core/src/sink.rs`, `crates/sinks/stdout/src/lib.rs`, `crates/sinks/webhook/src/lib.rs`, `crates/testkit/src/sink_conformance.rs`, `crates/bin/walle/src/config.rs`, `crates/bin/walle/src/registry.rs`, `examples/walle.yaml`.

**Interfaces — Produces (in `walle-core::sink`):**
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryGuarantee { AtMostOnce, AtLeastOnce, ExactlyOnce }
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkCapabilities { pub guarantees: &'static [DeliveryGuarantee], pub per_message_outcome: bool }
pub trait SinkFactory: Send + Sync {
    fn kind(&self) -> &'static str;
    fn capabilities(&self) -> SinkCapabilities;          // new, required
    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError>;
}
impl SinkRegistry { pub fn capabilities(&self, kind: &str) -> Option<SinkCapabilities>; }
```
- stdout: `[AtMostOnce, AtLeastOnce]`, `per_message_outcome: true`. webhook: `[AtMostOnce, AtLeastOnce]`, `per_message_outcome: false`.
- Config: `PipelineConfig.sink.delivery: DeliveryGuarantee` (default `at_least_once`). `Config::validate` receives the registry (or its capability lookup) and rejects unsupported guarantees with `pipeline <id>: sink <kind> does not support <mode>`.
- `sink_conformance::run_all` additionally takes the factory's `SinkCapabilities` and, when `per_message_outcome == false`, asserts every outcome of a batch has the same `Ok`/`Err` class.

- [ ] **Step 1: failing tests:** `capabilities_lookup` (registry), `delivery_defaults_to_at_least_once`, `exactly_once_rejected_for_webhook` (message as above), `at_most_once_accepted_for_webhook`, `unknown_delivery_value_rejected`; stdout/webhook conformance pass their capabilities.
- [ ] **Step 2:** `cargo test -p walle-core -p walle -p walle-sink-stdout -p walle-sink-webhook` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `just ci` PASS.
- [ ] **Step 5:** Commit `feat(sink): declared delivery guarantees and validation`.

### Task 3: `ParkingStore` trait, in-memory impl, conformance suite

**Files:** Create `crates/core/src/parking.rs`, `crates/testkit/src/memory_parking.rs`, `crates/testkit/src/parking_conformance.rs`, `crates/testkit/tests/memory_parking.rs`. Modify `crates/core/src/lib.rs`, `crates/testkit/src/lib.rs`.

**Interfaces — Produces (in `walle-core::parking`):**
```rust
pub type ParkedId = i64;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "snake_case")]
pub enum ParkedStatus { Retrying, Dead }
#[derive(Debug, Clone, PartialEq)]
pub struct NewParked { pub partition: u32, pub log_offset: Offset, pub group_key: Bytes, pub change: Change,
                       pub status: ParkedStatus, pub attempts: u32, pub next_attempt_at: Option<i64 /*unix µs*/>, pub last_error: Option<String> }
#[derive(Debug, Clone, PartialEq)]
pub struct Parked { pub id: ParkedId, pub pipeline: String, pub partition: u32, pub log_offset: Offset, pub group_key: Bytes,
                    pub change: Change, pub status: ParkedStatus, pub attempts: u32, pub next_attempt_at: Option<i64>,
                    pub last_error: Option<String>, pub created_at: i64, pub bytes: u64 }
#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum Blocking { DeadBlocks, DeadSkips }   // from `exhausted`
#[derive(Debug, Clone, PartialEq, Eq)] pub struct Tombstone { pub pipeline: String, pub partition: u32, pub log_offset: Offset, pub group_key: Bytes, pub reason: String, pub at: i64 }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)] pub struct ParkedUsage { pub messages: u64, pub bytes: u64 }
#[derive(Debug, Clone, PartialEq, Eq)] pub struct ParkedFilter { pub status: Option<ParkedStatus>, pub partition: Option<u32>, pub limit: usize }
#[derive(Debug, thiserror::Error)] pub enum ParkError { #[error("parked entry {0} not found")] NotFound(ParkedId), #[error(transparent)] Backend(Box<dyn std::error::Error + Send + Sync>) }

#[async_trait]
pub trait ParkingStore: Send + Sync {
    /// Idempotent on (pipeline, partition, log_offset): re-parking an existing entry is a no-op.
    async fn park(&self, pipeline: &str, entries: Vec<NewParked>) -> Result<(), ParkError>;
    /// Group keys among `keys` that are currently blocked in `partition` under `blocking`.
    async fn blocked_keys(&self, pipeline: &str, partition: u32, keys: &[Bytes], blocking: Blocking) -> Result<Vec<Bytes>, ParkError>;
    /// The head (lowest log_offset) `Retrying` entry of each key in `partition` whose blocking head it is and whose
    /// `next_attempt_at <= now`, ordered by log_offset, at most `max`. Under `DeadSkips`, dead entries are not heads.
    async fn due(&self, pipeline: &str, partition: u32, now: i64, blocking: Blocking, max: usize) -> Result<Vec<Parked>, ParkError>;
    async fn delivered(&self, id: ParkedId) -> Result<(), ParkError>;                         // removes the entry
    async fn failed(&self, id: ParkedId, status: ParkedStatus, attempts: u32, next_attempt_at: Option<i64>, error: String) -> Result<(), ParkError>;
    async fn usage(&self, pipeline: &str) -> Result<ParkedUsage, ParkError>;
    /// Delete the oldest entries (by id) until usage is within the limits; tombstone each with `reason`. Returns count.
    async fn purge_oldest(&self, pipeline: &str, max_messages: u64, max_bytes: u64, reason: &str, now: i64) -> Result<u64, ParkError>;
    /// Delete `Dead` entries created before `before`; tombstone with reason `expired`. Returns count.
    async fn expire_dead(&self, pipeline: &str, before: i64, now: i64) -> Result<u64, ParkError>;
    // Operator operations
    async fn list(&self, pipeline: &str, filter: ParkedFilter) -> Result<Vec<Parked>, ParkError>;
    async fn retry_now(&self, pipeline: &str, ids: Option<&[ParkedId]>, now: i64) -> Result<u64, ParkError>;      // None = all dead; → Retrying, attempts 0
    async fn remove(&self, pipeline: &str, ids: &[ParkedId], reason: &str, now: i64) -> Result<u64, ParkError>;   // skip/discard; tombstoned
    async fn tombstones(&self, pipeline: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError>;
}
```
- `bytes` = length of the JSON-encoded `change`.
- `walle_testkit::MemoryParking::new()`; `walle_testkit::parking_conformance::{each check as pub fn, run_all}` taking `make: impl AsyncFn() -> P`.

- [ ] **Step 1: failing conformance checks:** `park_is_idempotent_on_offset`; `blocked_keys_reflects_retrying_entries`; `dead_blocks_under_deadblocks_only`; `due_returns_only_heads_in_offset_order` (key K has offsets 5,7 → only 5; after `delivered(5)` → 7); `due_respects_next_attempt_at`; `failed_updates_attempts_and_schedule`; `usage_counts_messages_and_bytes`; `purge_oldest_tombstones_and_fits_limits`; `expire_dead_only_touches_old_dead`; `retry_now_revives_dead`; `remove_tombstones_with_reason`; `pipelines_are_isolated`; `partitions_are_isolated`.
- [ ] **Step 2:** `cargo test -p walle-testkit` → FAIL.
- [ ] **Step 3:** Implement trait + `MemoryParking`.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(core): ParkingStore trait with in-memory impl and conformance suite`.

### Task 4: `PgParking` in `walle-log-sql`

**Files:** Create `crates/log-sql/src/parking.rs`, `crates/log-sql/migrations/0003_parking.sql`, `crates/log-sql/tests/parking_postgres.rs`. Modify `crates/log-sql/src/lib.rs`.

**Interfaces:**
- Consumes: Task 3 trait and conformance suite.
- Produces: `PgParking::connect(url) -> Result<PgParking, ParkError>` (shares the `walle` schema and migrator with PgLog); also `PgParking::from_pool(pool)` so `run` can share one pool.
- Schema: `walle.parked(id bigserial primary key, pipeline text not null, partition int not null, log_offset bigint not null, group_key bytea not null, change bytea not null, status text not null check (status in ('retrying','dead')), attempts int not null, next_attempt_at timestamptz, last_error text, created_at timestamptz not null default now(), bytes int not null, unique (pipeline, partition, log_offset))`; index `(pipeline, partition, group_key, log_offset)`; index `(pipeline, status, next_attempt_at)`. `walle.discarded(pipeline text, partition int, log_offset bigint, group_key bytea, reason text, at timestamptz, primary key (pipeline, partition, log_offset, at))`.
- `park` uses `INSERT … ON CONFLICT (pipeline, partition, log_offset) DO NOTHING`; `purge_oldest`/`expire_dead`/`remove` delete + insert tombstones in one statement (CTE).

- [ ] **Step 1:** `parking_postgres.rs` runs every parking conformance check (`#[ignore]`, fresh DB each) → FAIL.
- [ ] **Step 2:** Implement → PASS on PG 17 (and once on 15, 19).
- [ ] **Step 3:** `just ci` PASS.
- [ ] **Step 4:** Commit `feat(log-sql): Postgres ParkingStore`.

### Task 5: Worker — per-key parking, retry, exhausted, limits/discard, at_most_once

**Files:** Modify `crates/worker/src/lib.rs` (split into `src/lib.rs`, `src/partition.rs`, `src/policy.rs` if it grows past ~500 lines), `crates/worker/Cargo.toml`, `crates/worker/tests/worker.rs`. Create `crates/worker/tests/parking.rs`.

**Interfaces:**
- Consumes: `ParkingStore`, `Blocking`, `NewParked`, `ParkedStatus` (Task 3); `DeliveryGuarantee` (Task 2); existing `LogStore`, `Sink`.
- Produces:
  ```rust
  pub struct FailurePolicy { pub retry: RetryPolicy, pub exhausted: Exhausted, pub limits: ParkLimits, pub discard: Discard }
  pub struct RetryPolicy { pub initial: Duration, pub max: Duration, pub max_attempts: Option<u32>, pub jitter: f64 /*0.15*/ }
  pub enum Exhausted { Block, Skip }          // → Blocking::{DeadBlocks, DeadSkips}
  pub struct ParkLimits { pub max_messages: u64, pub max_bytes: u64, pub max_age: Option<Duration> }
  pub enum Discard { Block, Old }
  // WorkerConfig gains: pub pipeline: String, pub delivery: DeliveryGuarantee, pub failure: FailurePolicy,
  //                     pub per_message_outcome: bool  (from the sink's capabilities)
  // WorkerConfig.retry moves into failure.retry.
  // Worker::new(log, parking: Arc<dyn ParkingStore>, sink, config)
  ```
  `RetryPolicy` replaces the spike's (initial/max kept; `max_attempts`, `jitter` added). Backoff for attempt n ≥ 1: `min(max, initial · 2^(n-1)) · U(1-jitter, 1+jitter)`.
- Partition task loop (one per partition, owns both paths):
  1. `expire_dead` if `max_age` set (at most once per 30 s).
  2. **Retry path:** `due(...)`; deliver those heads (one `deliver` call, they are distinct keys); per outcome: Ok → `delivered(id)`; Retryable → attempts+1; if `max_attempts` reached → `failed(Dead)` else `failed(Retrying, next = now + backoff)`; Fatal → `failed(Dead)`.
  3. **Log path:** read batch from committed offset; drop other-source changes (commit past them); `blocked_keys` for the batch's keys; walk in order: a change whose key is blocked (or became blocked earlier in this batch) is queued for parking; others form the delivery batch. Deliver; first non-Ok per key marks that key blocked from that change on (Retryable → `Retrying`, attempts 1, next = now + backoff(1); Fatal → `Dead`), and every later change of that key in the batch is parked behind it. `park` all queued entries, then `commit` to batch end.
  4. **Limits before parking:** if `usage + new` would exceed `max_messages`/`max_bytes`: `Discard::Old` → `purge_oldest` to make room (reason `discarded_old`), then park; `Discard::Block` → do not park or commit; log once per minute at WARN; sleep with backoff (cancellable) and retry the same batch next tick (retry path keeps running so space can free up).
  4b. **All-or-nothing sinks** (`per_message_outcome == false`): when a delivery batch with more than one distinct key fails, re-deliver it split into single-key runs, in log order, within the same tick, so only the keys that actually fail get parked. Fatal on a single-key run is attributed to that key only.
  5. `at_most_once`: commit to batch end **before** `deliver`; failures are tombstoned (reason `at_most_once_failed`), never parked or retried; parked store untouched.
  6. Idle: `wait_for` the log with timeout = min(1 s, time until the next due parked entry).
- Removes the spike's "Fatal stops the run" for at_least_once (Fatal now parks as dead). Fatal-stops remains only for log errors (fenced, regression…) and parking-store non-Backend errors; Backend errors from the parking store retry with backoff like log Backend errors.

- [ ] **Step 1: failing tests** (`tests/parking.rs`, MemoryLog + MemoryParking + scripted sinks):
  - `failing_key_parks_others_flow` (key 7 fails Retryable forever; keys 1..6 in the same partition all delivered and committed; key 7's changes all parked in order).
  - `parked_key_drains_in_order_after_recovery` (sink fails key 7 twice then succeeds → sink sees key 7's changes exactly in log order after earlier ones; parked store empty; later new key-7 changes arrive after the drained ones).
  - `fatal_parks_dead_and_blocks_by_default`; `exhausted_skip_unblocks_after_dead`.
  - `max_attempts_moves_to_dead` (max_attempts 3 → 3 attempts then dead).
  - `backoff_schedule_with_jitter` (pure fn test: bounds per attempt, cap respected).
  - `crash_between_park_and_commit_is_idempotent` (a LogStore wrapper over MemoryLog returns `LogError::ConsumerFenced` on the first `commit`, so the worker stops with Err after parking; start a fresh Worker over the same MemoryLog + MemoryParking with a higher consumer epoch → no duplicate parked rows, no loss, order kept).
  - `all_or_nothing_sink_isolates_failing_key` (sink with `per_message_outcome: false` fails any batch containing key 7 → keys sharing batches with 7 are delivered after the split; only key 7 parked).
  - `discard_block_holds_at_limit` (max_messages 2; third failure → partition stops advancing, nothing dropped, no busy loop: ≤ 20 deliver calls in 2 s; after operator `remove` frees space → advances).
  - `discard_old_purges_and_tombstones` (max_messages 2 → oldest purged, tombstone reason `discarded_old`, purged key unblocked).
  - `max_age_expires_dead_only`.
  - `operator_remove_unblocks_running_worker` (remove dead head via store while worker runs → key's later changes delivered within 2 s, in order).
  - `at_most_once_commits_before_delivery_and_never_retries` (sink fails one change → tombstone `at_most_once_failed`, never redelivered, committed == end).
  - Update existing `tests/worker.rs` to the new constructor; replace tests whose meaning changed (Fatal no longer stops the run under at_least_once) and keep fenced/log-error fail-fast tests.
- [ ] **Step 2:** `cargo test -p walle-worker` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS; `just ci` PASS.
- [ ] **Step 5:** Commit `feat(worker): per-key parking, retries, DLQ policies and at-most-once`.

### Task 6: `on_failure` config and run wiring

**Files:** Modify `crates/bin/walle/src/config.rs`, `crates/bin/walle/src/run.rs`, `crates/bin/walle/Cargo.toml`, root `Cargo.toml` (`humantime`, `bytesize` workspace deps), `examples/walle.yaml`, `README.md` (config reference + update "Known limitations": remove "one bad message stops the process").

**Interfaces — Produces:**
```yaml
pipelines:
  - id: users_to_hook
    source: main
    sink: { kind: webhook, delivery: at_least_once, config: { url: ... } }
    on_failure:                       # all optional; defaults from Global Constraints
      retry: { initial: 1s, max: 10m, max_attempts: null }
      exhausted: block                # block | skip
      limits: { max_messages: 100000, max_bytes: 256MiB, max_age: 7d }
      discard: block                  # block | old
```
- Parsing: durations via `humantime`, sizes via `bytesize`; `deny_unknown_fields`; validation: `initial > 0`, `max >= initial`, `max_attempts >= 1` when set, `max_messages >= 1`, `max_bytes >= 1KiB`.
- `run.rs`: one `PgParking` sharing the PgLog pool; each `Worker` gets `pipeline`, `delivery`, `failure` from config.

- [ ] **Step 1: failing tests:** `on_failure_defaults`, `on_failure_full_block_parses`, `durations_and_sizes_parse` (`1s`, `10m`, `7d`, `256MiB`), `invalid_retry_rejected`, `unknown_discard_value_rejected` (`new` must be rejected), `worker_config_from_pipeline` (run.rs unit).
- [ ] **Step 2:** `cargo test -p walle` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `just ci` PASS.
- [ ] **Step 5:** Commit `feat(bin): on_failure config and parking wiring`.

### Task 7: `walle dlq` operator commands

**Files:** Modify `crates/bin/walle/src/cli.rs`, `crates/bin/walle/src/main.rs`. Create `crates/bin/walle/src/dlq.rs`. Modify `README.md` (operator section).

**Interfaces — Produces:**
- CLI keeps `walle [--roles …] [--config …]` as the run command (no subcommand = run) and adds `walle dlq <list|retry|skip|discard|tombstones> --config <path> --pipeline <id> [...]`:
  - `list [--status retrying|dead] [--partition N] [--limit 50] [--json]` → table: id, partition, offset, key (hex, truncated), status, attempts, next attempt, last error (truncated), created.
  - `retry (--id N ... | --all-dead)` → `retry_now`; prints count.
  - `skip --id N ...` → `remove(reason "skipped_by_operator")`; `discard (--id N ... | --all-dead | --all)` → `remove(reason "discarded_by_operator")`; `--all` requires `--yes`.
  - `tombstones [--limit 50] [--json]`.
- `dlq.rs`: `pub async fn run_dlq(config: &Config, cmd: DlqCommand, out: &mut dyn std::io::Write) -> Result<(), DlqError>` (testable without a terminal); unknown pipeline id → error naming it.

- [ ] **Step 1: failing tests:** CLI parsing tests (`no_subcommand_runs`, `dlq_list_parses`, `discard_all_requires_yes`); `dlq.rs` tests against `MemoryParking` via an injectable store (`list_prints_entries`, `retry_all_dead`, `skip_tombstones`, `unknown_pipeline_errors`, `json_output_is_valid`).
- [ ] **Step 2:** `cargo test -p walle` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `just ci` PASS.
- [ ] **Step 5:** Commit `feat(bin): walle dlq operator commands`.

### Task 8: End-to-end reliability tests

**Files:** Modify `crates/bin/walle/tests/e2e.rs`.

- [ ] **Step 1: e2e tests** (`#[ignore]`, PG container + wiremock):
  - `e2e_failing_key_does_not_block_others`: the receiver returns 500 for any batch that contains key 7 (the worker's single-key split isolates it); 500 changes over 50 keys → all keys except 7 delivered; key 7 parked in order; `walle dlq list` shows them; receiver recovers → key 7 delivered in order; parked store empty.
  - `e2e_fatal_goes_to_dlq_and_operator_retry_delivers`: receiver 400 for key 3 → dead; `walle dlq retry --all-dead` after the receiver is fixed → delivered in order.
  - `e2e_reader_replay_does_not_duplicate_log`: hard-kill reader mid-stream, restart → `walle.log_batches` holds each change exactly once (count distinct idempotency keys == total rows in the log).
  - `e2e_discard_old_tombstones`: `limits.max_messages: 5`, `discard: old`, receiver always 500 for key 9 with 10 changes → 5 parked, 5 tombstoned `discarded_old`.
  - `e2e_at_most_once_never_redelivers`: `delivery: at_most_once`, receiver 500 once → that change tombstoned, never redelivered.
- [ ] **Step 2:** `cargo test -p walle --test e2e -- --ignored` on PG 17 → PASS (fix defects where they live, with a regression test there); then the full ignored suite on PG 15 and 19.
- [ ] **Step 3:** `just ci` PASS.
- [ ] **Step 4:** Commit `test(e2e): per-key parking, DLQ, replay dedupe and delivery modes`.

---

## Out of scope (plan 3b and later)
OpenTelemetry metrics/traces (parked depth, retries, tombstones, slot lag, delivery latency) · envelope v1 (column names, schema_version) and DDL tracking · latency pass toward p99 ≤ 150 ms · `exactly_once` with a `TransactionalSink` (arrives with Kafka or a database sink) · management API for DLQ operations · per-group in-memory parked-key cache (perf) · SQLite backends.
