# walle Exactly-Once (5b) Implementation Plan — `TransactionalSink`, the worker's exactly_once path, Kafka transactions

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `sink: { kind: kafka, delivery: exactly_once, config: {...} }` passes config validation and delivers each change to Kafka exactly once, as seen by a `read_committed` consumer. This holds across worker crashes, restarts, producer fencing, Kafka outages, and the parked/DLQ redelivery path.

**Architecture:**
- Core gains `TransactionalSink` / `SinkSession` (`write(batch, SinkCommit) -> TxnOutcome`).
- The worker gains an `exactly_once` mode in `PartitionWorker`, in its own submodule. In that mode the worker:
  - opens one session per partition, which fences older ones;
  - reconciles walle's committed offset *W* against Kafka's *K*;
  - parks blocked keys before each transaction;
  - advances *K* only through Kafka.
- The parking store gains a pending-redelivery record, settled by Kafka's sequence *S*.
- The Kafka crate gains `KafkaTransactionalSink`. It uses one transactional producer per walle partition. Each transaction also commits *K* and *S* through `send_offsets_to_transaction` to the consumer group `{group_prefix}{pipeline}-{p}`, on partition 0 of the empty `walle-offsets` topic.

**Tech Stack:** existing workspace only (Rust 1.100.0, tokio, sqlx, rdkafka 0.40.0 / librdkafka 2.16.0, testcontainers 0.28). No new dependencies.

**Spec:** `docs/superpowers/plans/2026-11-27-kafka-sink.md`, section "Plan 5b: exactly_once". It was approved by the owner and is the source of truth for the protocol, the reconcile table, the failure cases and the test names. Read it alongside this plan. Also: `docs/superpowers/plans/2026-11-27-kafka-sink-decisions.md` (5a rulings), `HANDOFF.md` "Failure handling & delivery guarantees" and "Kafka sink (plan 5a)", and `crates/core/src/parking.rs` (blocking heads and due runs).

## Rulings this plan makes on top of the approved design

Each ruling keeps the design's guarantees. Each is recorded in the decisions record at the end.

- **R1 — `build_transactional` takes the pipeline id.** `transactional.id` and the group name contain the pipeline id (design: `{prefix}{pipeline}-{p}`), but the design's signature `build_transactional(&self, config)` cannot see it. The signature becomes `fn build_transactional(&self, pipeline: &str, config: serde_json::Value) -> Option<Result<Arc<dyn TransactionalSink>, SinkError>>`. `TransactionalSink` also gets `fn kind(&self) -> &'static str` for metrics and errors.
- **R2 — after a `Rejected` change, its later changes follow `exhausted`.** The failure table says "the key blocked behind it per `exhausted`". The log-path step says "every later change of the same keys … behind it". These are reconciled as follows:
  - `exhausted: block` (`Blocking::DeadBlocks`): the later changes of the key in `send` are parked behind the dead head.
  - `exhausted: skip` (`DeadSkips`): only the rejected change is parked (dead), and the later changes of its key stay in `send`.
  - This is what both modes already do under at_least_once.
- **R3 — the retry path only takes parked entries below *K*.** Under exactly_once, a log batch parks its blocked keys' changes *before* the transaction that moves *K* past them. A redelivery of those entries before that transaction commits could duplicate them when the batch is redone after a crash. The bad sequence is:
  1. The batch parks key A's changes.
  2. The worker crashes before the commit.
  3. The retry path delivers A's head and the just-parked changes.
  4. The redo of the batch finds A no longer blocked and sends those changes again.

  So the retry path cuts every due run at the first entry with `log_offset >= K`. An entry becomes eligible exactly when the log transaction covering its offset commits. This adds one step to the design's retry path. It does not change the trait: the cut is done in the worker, after `due`.
- **R4 — the worker keeps *K* and *S* in memory, and *W* follows.** Under exactly_once, `from` is always the in-memory *K* of the open session. Reconcile runs only at open and reopen. A failed `LogStore::commit(K)` (backend error) is not a reason to re-read *W*. It sets `walle_behind` and is retried at the start of the next tick. `ConsumerFenced` still stops the run. The existing "reload the committed offset after a transient error" step is skipped in this mode, because a reload could move `from` back below *K*.

Everything else follows the design as written. Behaviour the design leaves open is decided in the tasks:
- error mapping of each librdkafka transactional call (Task 7);
- the `transactions` config block (Task 6);
- blocking calls run in `spawn_blocking` (Task 7);
- the `walle.transactions` counter (Task 4).

## File structure

| file | change | responsibility |
|---|---|---|
| `crates/core/src/sink.rs` | modify | `SinkCommit`, `TxnOutcome`, `TransactionalSink`, `SinkSession`, `SinkFactory::build_transactional`, `SinkRegistry::build_transactional` |
| `crates/core/src/parking.rs` | modify | `PendingRedelivery`, `ParkError::RedeliveryPending`, 4 trait methods |
| `crates/testkit/src/memory_parking.rs` | modify | in-memory redelivery records |
| `crates/testkit/src/parking_conformance.rs` | modify | redelivery checks, added to `run_all` |
| `crates/log-sql/migrations/0009_parked_redelivery.sql` | create | table `walle.parked_redelivery` |
| `crates/log-sql/src/parking.rs` | modify | Postgres redelivery methods |
| `crates/log-sql/tests/parking_postgres.rs` | modify | new checks in the `conformance!` list |
| `crates/testkit/src/memory_txn_sink.rs` | create | `MemoryTxnSink`: a scriptable in-memory `TransactionalSink` with fencing |
| `crates/testkit/src/txn_sink_conformance.rs` | create | behaviour every `TransactionalSink` must have |
| `crates/worker/src/lib.rs` | modify | `Worker::exactly_once`, new `WorkerError` variants, internal `SinkHandle` |
| `crates/worker/src/partition.rs` | modify | dispatch to the exactly_once tick; shared helpers become `pub(super)`-visible to the submodule |
| `crates/worker/src/partition/exactly_once.rs` | create | open/reconcile, log path, retry path, settle pending |
| `crates/worker/src/recorder.rs`, `crates/telemetry/src/instruments.rs` | modify | `walle.transactions` counter |
| `crates/worker/tests/exactly_once.rs` | create | worker tests against `MemoryTxnSink` + `MemoryParking` + `MemoryLog` |
| `crates/sinks/kafka/src/config.rs` | modify | `transactions` block, owned properties, cross-checks |
| `crates/sinks/kafka/src/produce.rs` | create | the enqueue/await loop shared by `deliver` and transactional `write` (moved out of `sink.rs`) |
| `crates/sinks/kafka/src/txn.rs` | create | `KafkaTransactionalSink`, `KafkaSession`, offsets topic, error mapping |
| `crates/sinks/kafka/src/testing.rs` | modify | `read_topic_uncommitted`, `open_transaction_records`, `commit_group_offset` |
| `crates/sinks/kafka/tests/exactly_once.rs` | create | kafka-it tests |
| `crates/bin/walle/src/{registry,run,config}.rs` | modify | capabilities, validation, building transactional sinks |
| `crates/bin/walle/tests/e2e.rs` | modify | exactly_once e2e tests including the chaos test |
| `README.md`, `examples/walle.yaml`, `HANDOFF.md` | modify | docs |

## Global Constraints

- **Zero source-DB footprint:** walle never creates objects in the user's source DB. The Kafka sink touches only its configured Kafka cluster. It may create the offsets topic there (`create_offsets_topic: true`, the default).
- **Ack the source only after a durable log append:** this is unchanged. This plan touches only the delivery side.
- **For one pipeline + key, changes reach the sink in log order:** this holds in what a `read_committed` consumer sees, including the parked-redelivery path.
- **No silent loss:** every change is delivered, parked or tombstoned.
- **No duplicates under exactly_once:** a `read_committed` consumer sees each change at most once. The only documented exception is the offsets-retention fallback (Task 9, README).
- **`K < W` is never resolved silently:** the worker stops with `WorkerError::SinkDiverged` and exits non-zero.
- `exactly_once` is accepted only for kinds whose capabilities list it (kafka). `stdout` and `webhook` keep rejecting it with `"pipeline p1: sink webhook does not support exactly_once"`.
- No new dependency. `cargo check -p walle --no-default-features` must still build, with no `kafka` kind.
- Repo conventions:
  - `just ci` is fmt --check, clippy `--workspace --all-targets -D warnings`, and `cargo test --workspace`.
  - Toolchain 1.100.0, MSRV 1.95, edition 2024, `unsafe_code` forbidden.
  - Docker tests are `#[ignore = "needs Docker"]`. Postgres comes from `WALLE_TEST_PG` (default 17), Kafka from `WALLE_TEST_KAFKA` (default 4.3.2). Every container a test starts is removed when the test ends.
  - Conventional commits, each ending with the implementer's own `Co-Authored-By` trailer. Squash-merge only. Do not merge, push or open a PR.
- New config fields get a validation error naming the field, a README entry and an `examples/walle.yaml` comment.
- Disk: build only in this worktree's `target/`, debug only, no `--release`.

## Review Focus

1. **Two sessions for one partition interleave** (a stale worker that has not noticed it was fenced, plus a new one). Expected: the old session's next `write` is `Fenced` and its worker stops. The new worker continues from *K* with no duplicates. Nothing the old worker does after being fenced becomes visible. (Task 3 conformance `older_session_is_fenced_by_newer_open`; Task 4 `eos_fenced_session_stops_worker`; Task 7 `eos_newer_session_fences_older`.)
2. **`Unknown` whose reopen reports neither `S` nor `S + 1`.** Example: a different deployment committed to the same group. Expected: `SinkDiverged`, and nothing is re-sent or assumed. (Task 4 `eos_unknown_commit_with_unexpected_sequence_stops`.)
3. **The consumer group holds offsets that are not walle's** (metadata is not `walle:1:<n>`, for example a reused group name). Expected: `open` fails `Fatal` with the group name and the metadata, and the worker stops with `SinkOpen`. It never starts from those offsets. (Task 7 `eos_foreign_group_metadata_is_fatal`.)
4. **A due parked run reaches past *K*** (the crash-redo case of R3). Expected: no change is delivered twice. (Task 5 `eos_retry_path_ignores_entries_at_or_after_sink_offset`.)
5. **Kafka stays down longer than `transaction_timeout_ms`.** The broker then aborts the open transaction itself. Expected: the write reports `Retry` or `Unknown` (never `Committed`). The partition blocks with backoff, nothing is parked, and after recovery each change is visible once. (Task 7 `eos_kafka_outage_blocks_then_delivers_exactly_once` sets `transaction_timeout_ms: 10000` and keeps the broker down for 15 s.)

---

### Task 1: Core transactional sink API

**Files:**
- Modify: `crates/core/src/sink.rs`
- Test: unit tests in the same file

**Interfaces:**
- Produces (exact names, used by every later task):
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkCommit { pub next: Offset, pub seq: u64 }      // K and S

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnOutcome {
    Committed,
    Retry(SinkError),
    Rejected(Vec<(usize, SinkError)>),   // indexes into the batch, ascending, non-empty
    Fenced(String),
    Unknown(SinkError),
}

#[async_trait]
pub trait TransactionalSink: Send + Sync {
    fn kind(&self) -> &'static str;
    /// Fence earlier sessions of `partition`, then report what is committed (`None` = nothing).
    /// `Retryable` errors may be retried; `Fatal` ones need an operator.
    async fn open(&self, partition: u32) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError>;
}

#[async_trait]
pub trait SinkSession: Send {
    /// All of `batch` plus `commit`, atomically. `batch` may be empty (offset-only transaction).
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome;
}

// SinkFactory gains (default `None`):
fn build_transactional(&self, pipeline: &str, config: serde_json::Value)
    -> Option<Result<Arc<dyn TransactionalSink>, SinkError>> { None }

// SinkRegistry gains:
pub fn build_transactional(&self, kind: &str, pipeline: &str, config: serde_json::Value)
    -> Result<Arc<dyn TransactionalSink>, SinkError>;
```
  - An unknown kind fails `Fatal("unknown sink kind: {kind}")`.
  - A factory returning `None` fails `Fatal("sink {kind} does not support exactly_once")`.
- `Offset` is `walle_core::log::Offset`.

- [ ] **Step 1: Write the failing tests.** Add them in `sink.rs` `mod tests`, using a `NullTxn` factory whose `build_transactional` returns a session that records writes.
  - `registry_builds_transactional_kind`: `kind()` round-trips.
  - `registry_transactional_unknown_kind_is_fatal`: the message is `"unknown sink kind: nope"`.
  - `registry_transactional_unsupported_is_fatal`: `NullFactory` (no override) gives `"sink null does not support exactly_once"`.
  - `sink_commit_is_copy_and_ordered_fields`: construct `SinkCommit { next: Offset(5), seq: 2 }` and compare.
- [ ] **Step 2:** Run `cargo test -p walle-core sink::` and check that they fail to compile or fail.
- [ ] **Step 3:** Implement the items above. Write the doc comments from the design's "Core API" block. The `TxnOutcome` variant docs must state what is visible in each case: Committed = all of it plus the commit; Retry, Rejected = nothing; Fenced = nothing more from this session; Unknown = the caller must reopen and compare `seq`.
- [ ] **Step 4:** Run `cargo test -p walle-core` and check that it passes.
- [ ] **Step 5:** Commit `feat(core): TransactionalSink, SinkSession and SinkCommit`.

### Task 2: Pending redelivery in the parking store (trait, memory, Postgres, conformance)

**Files:**
- Modify: `crates/core/src/parking.rs`, `crates/testkit/src/memory_parking.rs`, `crates/testkit/src/parking_conformance.rs`, `crates/log-sql/src/parking.rs`, `crates/log-sql/tests/parking_postgres.rs`
- Create: `crates/log-sql/migrations/0009_parked_redelivery.sql`

**Interfaces:**
- Produces:
```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRedelivery { pub partition: u32, pub seq: u64, pub ids: Vec<ParkedId> }

// ParkError gains:
#[error("a redelivery is already pending for {pipeline}/{partition} (seq {seq})")]
RedeliveryPending { pipeline: String, partition: u32, seq: u64 },

// ParkingStore gains (all atomic, one statement each on Postgres):
/// Record that a transaction with sequence `seq` carries `ids`. At most one per (pipeline, partition):
/// an existing record → `RedeliveryPending` (nothing written).
async fn begin_redelivery(&self, pipeline: &str, partition: u32, seq: u64, ids: &[ParkedId]) -> Result<(), ParkError>;
async fn pending_redelivery(&self, pipeline: &str, partition: u32) -> Result<Option<PendingRedelivery>, ParkError>;
/// The transaction `seq` committed: delete the record and its ids that still exist (ids an operator
/// removed meanwhile are ignored), without tombstones. Returns the number of entries deleted.
/// No record, or a record with another seq → `Ok(0)` and nothing changes.
async fn finish_redelivery(&self, pipeline: &str, partition: u32, seq: u64) -> Result<u64, ParkError>;
/// The transaction `seq` did not commit: delete the record only. Other seq or none → no-op.
async fn abandon_redelivery(&self, pipeline: &str, partition: u32, seq: u64) -> Result<(), ParkError>;
```
- Migration `0009_parked_redelivery.sql`: `walle.parked_redelivery (pipeline text, partition int, seq bigint NOT NULL, ids bigint[] NOT NULL, PRIMARY KEY (pipeline, partition))`. The comment must say the table has no foreign key to `walle.parked`, so that `dlq skip` deletes are never blocked. `finish_redelivery` is one CTE: delete the record `WHERE seq = $3 RETURNING ids`, then `DELETE FROM walle.parked WHERE pipeline = $1 AND partition = $2 AND id = ANY(ids)`.
- `pipelines_are_isolated` and `partitions_are_isolated` style isolation also applies to these records.

- [ ] **Step 1: Write the failing conformance checks** in `parking_conformance.rs` and add each to `run_all`:
  - `begin_and_pending_redelivery_round_trip`: begin(P, 0, 7, [a, b]). Then pending is `Some { partition: 0, seq: 7, ids: [a, b] }`, other partitions and pipeline Q are `None`.
  - `second_begin_is_rejected`: the second begin with seq 8 → `RedeliveryPending { seq: 7, .. }`, and the record is unchanged.
  - `finish_redelivery_deletes_ids_and_record`: returns 2. `list_all` no longer holds a or b, other entries remain, pending is `None`, and `tombstones(P, 10)` is empty.
  - `finish_redelivery_ignores_removed_ids`: `remove(P, [a], "skipped", now)` before finish. Finish returns 1, with no error.
  - `finish_redelivery_with_other_seq_is_noop`: finish(seq 6) returns 0. The record and the entries are unchanged.
  - `abandon_redelivery_keeps_entries`: abandon(7). Pending is `None`, and a and b are still listed and unchanged. abandon(6) on a fresh record is a no-op.
- [ ] **Step 2:** `cargo test -p walle-testkit` (memory runs them through the existing memory conformance test) → FAIL.
- [ ] **Step 3:** Implement the trait methods (with docs from the Interfaces block) and the memory impl (a `BTreeMap<(String, u32), PendingRedelivery>` in `State`).
- [ ] **Step 4:** `cargo test -p walle-testkit` → PASS.
- [ ] **Step 5:** Write the migration and the Postgres impl. Add the six check names to `conformance!` in `parking_postgres.rs`. Also add `finish_redelivery_is_one_statement_atomic`: run finish concurrently with `remove` of the same ids 20 times. Each run ends with no record, no remaining ids, and no error.
- [ ] **Step 6:** `cargo test -p walle-log-sql --test parking_postgres -- --ignored` → PASS.
- [ ] **Step 7:** Commit `feat(parking): pending redelivery records for exactly_once`.

### Task 3: `MemoryTxnSink` and the transactional sink conformance suite

**Files:**
- Create: `crates/testkit/src/memory_txn_sink.rs`, `crates/testkit/src/txn_sink_conformance.rs`
- Modify: `crates/testkit/src/lib.rs` (export `MemoryTxnSink`, `TxnScript`, `pub mod txn_sink_conformance`)

**Interfaces:**
- Consumes: Task 1 types.
- Produces:
```rust
/// What the next `write` of any session does (FIFO; `Commit` when the queue is empty).
pub enum TxnScript {
    Commit,
    /// Commit, then never return (the test aborts the worker: crash after the sink commit).
    CommitThenHang,
    /// Never return and never commit (crash mid-transaction).
    Hang,
    Retry(String),
    /// Commit, then report `Unknown`.
    UnknownCommitted,
    /// Do not commit, report `Unknown`.
    UnknownAborted,
}
pub struct MemoryTxnSink { .. }
impl MemoryTxnSink {
    pub fn new() -> Self;
    pub fn script(&self, steps: impl IntoIterator<Item = TxnScript>);
    /// Changes matching this are `Rejected` (Fatal) whenever written; the transaction is not committed.
    pub fn reject_if(&self, f: impl Fn(&Change) -> bool + Send + Sync + 'static);
    /// Fail the next `n` opens with `err`.
    pub fn fail_opens(&self, n: usize, err: SinkError);
    /// Overwrite partition `p`'s committed state (simulates expiry with `None`, or divergence).
    pub fn set_committed(&self, p: u32, c: Option<SinkCommit>);
    pub fn committed(&self, p: u32) -> Option<SinkCommit>;
    /// Every committed change of partition `p`, in commit order (what a read_committed consumer sees).
    pub fn visible(&self, p: u32) -> Vec<Change>;
    pub fn opens(&self, p: u32) -> usize;
    /// Number of `write` calls, per outcome name ("committed", "retry", ...), for assertions.
    pub fn writes(&self) -> BTreeMap<&'static str, usize>;
}
```
  - Each `open(p)` bumps `p`'s epoch. A session whose epoch is below the current one gets `Fenced("fenced by a newer session")` on `write`.
  - A write commits atomically (it appends to `visible` and sets `committed`) or does nothing.
  - `Hang` and `CommitThenHang` await `std::future::pending()`.
- Conformance suite (generic `make: impl AsyncFn() -> S`, plus a `bad: Change` hook for rejection, `Option<Change>` because some sinks cannot be made to reject):
  - `open_fresh_reports_nothing`
  - `write_then_reopen_reports_commit`
  - `offset_only_write_commits`: empty batch, `seq` advances, and `visible` is unchanged (checked by the caller-supplied `visible` closure).
  - `older_session_is_fenced_by_newer_open`
  - `rejected_write_is_invisible`: only if `bad` is `Some`. The outcome is `Rejected` naming its index, and a reopen still reports the previous commit.
  - `run_all`

  Each check takes `visible: impl AsyncFn(u32) -> Vec<Change>` so the Kafka crate can supply a `read_committed` reader.

- [ ] **Step 1:** Write the conformance checks, and a test `memory_txn_sink_conformance` in `memory_txn_sink.rs` that runs `run_all` against `MemoryTxnSink`. Also add unit tests `script_commit_then_hang_commits_before_hanging` (a `timeout` around `write`, then `committed(0)` is `Some`) and `unknown_aborted_does_not_commit`.
- [ ] **Step 2:** `cargo test -p walle-testkit` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `cargo test -p walle-testkit` → PASS.
- [ ] **Step 5:** Commit `test(testkit): MemoryTxnSink and transactional sink conformance`.

### Task 4: Worker exactly_once — open, reconcile and the log path

**Files:**
- Modify: `crates/worker/src/lib.rs`, `crates/worker/src/partition.rs`, `crates/worker/src/recorder.rs`, `crates/telemetry/src/instruments.rs`
- Create: `crates/worker/src/partition/exactly_once.rs`, `crates/worker/tests/exactly_once.rs`

**Interfaces:**
- Consumes: Task 1; `MemoryTxnSink` and `TxnScript` (Task 3); `MemoryParking`; `MemoryLog`.
- Produces:
```rust
impl Worker {
    /// A worker whose pipeline delivers exactly once through `sink`.
    pub fn exactly_once(log, parking, schemas, sink: Arc<dyn TransactionalSink>, config: WorkerConfig) -> Self;
}
// WorkerError gains:
#[error("partition {partition}: sink and walle disagree: {detail}")]
SinkDiverged { partition: u32, detail: String },
#[error("partition {partition}: fenced by a newer sink session: {message}")]
SinkFenced { partition: u32, message: String },
#[error("partition {partition}: opening the sink failed: {message}")]
SinkOpen { partition: u32, message: String },
#[error("worker misconfigured: {0}")]
Misconfigured(String),
```
  - Internally `enum SinkHandle { Plain(Arc<dyn Sink>), Transactional(Arc<dyn TransactionalSink>) }` replaces `Worker::sink` and `PartitionWorker::sink`.
  - `run` returns `Misconfigured` when `delivery == ExactlyOnce` does not match `SinkHandle::Transactional`, or the reverse. Both messages name the pipeline.
  - `SinkDiverged.detail` for `K < W` is exactly: `"the sink has offset {K}, walle has committed {W}: walle is ahead of the sink (a reset consumer group, another cluster, or deleted offsets); resolve it before restarting"`.
  - Metric: counter `walle.transactions` with attributes `pipeline`, `sink`, `path` (`log` | `retry`) and `outcome` (`committed` | `retry` | `rejected` | `fenced` | `unknown`). The recorder method is `pub(crate) fn transaction(&self, path: &'static str, outcome: &'static str)`. Existing `deliveries` and `call` are recorded per write: a `Committed` write records every change `Ok`; other outcomes record every change `Failed` with the outcome's error (or the rejected change's own error).

**Protocol to implement** (design steps 1, 2 and 5, plus R2 and R4). The state is `Eos { session: Box<dyn SinkSession>, committed: SinkCommit, walle_behind: bool }`, where `committed` starts at `SinkCommit { next: Offset(0), seq: 0 }` when the sink reports none.

1. **Open.** Call `sink.open(p)`:
   - `Retryable` error: back off with `INFRA_RETRY` and retry until shutdown.
   - `Fatal` error: stop with `SinkOpen`.

   Then read *W* (`load_committed`) and reconcile per the design table:
   - `K == W`: start at *K*.
   - `K > W`: commit `W := K` (with `walle_behind` on a backend error), then start at *K*.
   - `K < W`: stop with `SinkDiverged`.
   - *K* absent, *W* present: start at *W* with `seq 0`, and log once at `warn`: `"sink has no committed offsets for partition {p}; starting at walle's offset {W} (offsets expired, a new offsets topic, or a pipeline switched to exactly_once)"`.
   - Both absent: start at 0.

   Then settle a pending redelivery (Task 5; until then, a no-op stub).
2. **Each tick:**
   - If `walle_behind`, retry `LogStore::commit(K)`. Then expiry, the retry path (Task 5; a stub returning `false` until then), then the log path.
   - The `at_least_once` `Held` mechanism is not used. On `make_room == false` the tick parks nothing, writes nothing, and returns `Stalled`. The next tick redoes the batch from *K*.
3. **Log path:**
   - Read `[K, end)` and compute `wanted`.
   - Compute the blocked keys (as today) and park their changes behind their heads before any write. This uses `make_room` / `park`, so the parking limits apply.
   - `send` = the unblocked wanted changes, schema-resolved. Then `write(send, SinkCommit { next: end, seq: S + 1 })`, including when `send` is empty.
   - Outcomes:
     - `Committed`: set `committed = {end, S+1}` and `from = end`, then commit *W* (R4).
     - `Retry(e)`: log at `warn`, back off (`INFRA_RETRY`, consecutive count), and write the same `send` again. Nothing is parked and no attempt is charged. This loop lives inside the tick and exits on shutdown.
     - `Rejected(f)`: park each `f[i]` as `Dead` (attempts 1, `last_error` = its message). Per R2, under `DeadBlocks` also park the later changes of those keys in `send` behind them. Park durably, then drop the parked changes from `send` and write again. After `send.len() + 1` rounds, stop with `WorkerError::Fatal` ("sink kept rejecting").
     - `Fenced(m)`: stop with `SinkFenced`.
     - `Unknown(e)`: drop the session and reopen (retrying as in step 1). Then:
       - reopened `== {end, S+1}`: handle as `Committed`;
       - reopened `== {K, S}`, or absent while `S == 0`: write again;
       - anything else: `SinkDiverged`, with detail `"after an unknown commit outcome the sink reports offset {k} seq {s}; expected offset {K} seq {S} or offset {end} seq {S+1}"`.
   - Transient errors from the log, parking or schemas follow the existing `Interrupt::Transient` path. In this mode the reload step does not touch `from` (R4).

- [ ] **Step 1: Write the failing tests** in `crates/worker/tests/exactly_once.rs`. Use one partition, a `MemoryLog` filled with lsn == offset, the shared `fill` helper copied from `parking.rs`, and `wait_until`. Assertions name the values:
  - `eos_delivers_and_commits_both_sides`: 10 changes. Then `visible(0)` holds lsns 0..10 in order, `committed(0) == Some({next: 10, seq: N})` with `N >= 1`, and walle's committed offset is `10`.
  - `eos_fresh_start_at_zero`: both offsets absent. The first write's commit is `next = end`, `seq = 1`.
  - `eos_walle_commit_behind_sink_catches_up`: `set_committed(0, {next: 6, seq: 3})`, with *W* committed at 2 via the log. After start, *W* reaches 6 before any write, `visible` gets only lsns 6..10, and the first write has `seq 4`.
  - `eos_walle_commit_ahead_of_sink_stops`: *K* = 2 and *W* = 6. `run` returns `SinkDiverged` with the exact detail, and `writes()` is empty.
  - `eos_missing_sink_offsets_falls_back_to_walle`: *K* absent and *W* = 4. Then `visible` is lsns 4..10, the first `seq` is 1, and a captured `tracing` warn contains `"starting at walle's offset 4"`.
  - `eos_worker_restart_mid_batch_delivers_once`: script `[Hang]`. Abort the worker after the write starts, restart with a new `Worker`, and the script is now empty. Then `visible` is lsns 0..10 exactly once and `opens(0) == 2`.
  - `eos_crash_after_sink_commit_before_walle_commit` (pins the `K > W` path end to end): script `[CommitThenHang]`, abort, restart. Then `visible` has no duplicate, and *W* == *K*.
  - `eos_fenced_session_stops_worker`: start the worker, then call `sink.open(0)` from the test (a newer session) and append changes. `run` returns `SinkFenced`, and the new changes are not visible.
  - `eos_unknown_commit_resolved_committed` and `eos_unknown_commit_resolved_aborted`: scripts `[UnknownCommitted]` and `[UnknownAborted]`. In both cases `visible` is lsns 0..10 exactly once and `opens(0) == 2`.
  - `eos_unknown_commit_with_unexpected_sequence_stops`: script `[UnknownAborted]`, and during the write (via a sink hook) `set_committed(0, {next: 3, seq: 9})`. Then `SinkDiverged`.
  - `eos_retryable_sink_error_blocks_partition_without_parking`: script `[Retry("down"), Retry("down"), Commit]`, `max_attempts: Some(1)`. Then everything is visible once, `all_parked` is empty, and `writes()["retry"] == 2`. Use paused time or `INFRA_RETRY`-sized waits.
  - `eos_rejected_change_is_dead_parked_rest_committed`: `reject_if(lsn == 3)`, keys `[1,2,1,3,1]` at lsns 0..5 (lsn 3 has key 3), `exhausted: block`. Then lsn 3 is parked `Dead`, `visible` is lsns 0,1,2,4 in order, and *K* == 5.
  - `eos_rejected_change_blocks_its_key_under_block`: keys `[1,1,1]`, reject lsn 1, `exhausted: block`. Then lsn 1 is `Dead`, lsn 2 is parked `Retrying` behind it, and `visible` is lsn 0 only.
  - `eos_rejected_change_under_skip_lets_later_changes_flow`: the same with `exhausted: skip`. Then lsn 1 is `Dead`, and `visible` is lsns 0 and 2.
  - `eos_crash_after_park_before_commit_no_duplicates`: key 1's head is parked dead at lsn 0 (pre-parked), and the log is lsns 1..6 with keys `[1,2,1,2,2]`. Script `[Hang]`, abort, restart. Then key 1's lsns 1 and 3 are parked exactly once each (no duplicate offsets), `visible` is lsns 2, 4 and 5 exactly once, and *K* == 6.
  - `eos_offset_only_transaction_for_filtered_batch`: a worker for source `a` and a log of only source `b` changes. Then `visible` is empty, `committed(0).next == end`, and *W* == end.
  - `eos_all_blocked_batch_is_offset_only`: every key pre-parked dead. Then the batch is parked behind, `visible` is empty, and *K* == end.
  - `eos_walle_commit_failure_is_caught_up`: a `FlakyLog` (copy it from `worker.rs`) fails the first `commit`. Then nothing is written twice, and *W* reaches *K*.
  - `eos_open_retryable_error_retries_then_starts`: `fail_opens(2, retryable)`. Then delivery completes and `opens(0) == 3`. `eos_open_fatal_error_stops`: a fatal open gives `SinkOpen`.
  - `eos_misconfigured_worker_is_rejected`: `Worker::new` with `delivery: ExactlyOnce` → `Misconfigured`, and `Worker::exactly_once` with `AtLeastOnce` → `Misconfigured`.
  - `eos_transactions_are_counted`: with `walle_telemetry::testing`, after a `[Retry, Commit]` script, `walle.transactions{path=log,outcome=retry}` == 1 and `{outcome=committed}` >= 1.
- [ ] **Step 2:** `cargo test -p walle-worker --test exactly_once` → FAIL.
- [ ] **Step 3:** Implement the protocol above. Start by moving `partition.rs`'s exactly_once-agnostic helpers so the child module `partition::exactly_once` can call them: `wanted`, `behind`, `make_room`, `park`, `expire`, `parking_may_be_nonempty`, `sleep`, `infra_delay`, `load_committed`. Private items are visible to the child module, so no `pub` is needed. Then:
  - `tick` dispatches on `SinkHandle`;
  - `run` opens before the loop in exactly_once mode;
  - the transient-error branch of `run` skips `load_committed` in exactly_once mode (R4).
- [ ] **Step 4:** `cargo test -p walle-worker` → PASS. The existing `worker`, `parking`, `metrics` and `trace` suites must stay green unchanged.
- [ ] **Step 5:** Commit `feat(worker): exactly_once log path with reconcile against the sink`.

### Task 5: Worker exactly_once — the retry path and settling pending redeliveries

**Files:**
- Modify: `crates/worker/src/partition/exactly_once.rs`, `crates/worker/tests/exactly_once.rs`

**Interfaces:**
- Consumes: Task 2 (`begin_redelivery`, `pending_redelivery`, `finish_redelivery`, `abandon_redelivery`, `PendingRedelivery`); Task 4 state and helpers.

**Protocol** (design steps 3 and 4, plus R3):
- **Settle** (at every open and reopen, after reconcile). If a pending record exists:
  - Kafka `S == row.seq`: `finish_redelivery`, and record the retried deliveries as `Ok`.
  - `S < row.seq`: `abandon_redelivery`. When *K* was absent at open, also warn `"cannot tell whether parked redelivery seq {n} committed; its changes will be sent again"`.
  - `S > row.seq`: `SinkDiverged`, with detail `"a parked redelivery with seq {n} is pending but the sink is at seq {S}"`.
- **Retry path.** Run `due(...)` as today, then cut each run at its first entry with `log_offset >= K` (R3), and drop empty runs. If nothing is left, return `false`. Then, as today, run the lease check (commit *K*) and resolve schemas. Then:
  1. `begin_redelivery(pipeline, p, S+1, ids)`.
  2. `write(changes, SinkCommit { next: K, seq: S+1 })`.
  3. Act on the outcome:
     - `Committed`: `finish_redelivery(S+1)` and `S += 1`. Record `retry(Ok)` per entry. Return `true`.
     - `Rejected(f)`: `abandon_redelivery`. Mark each `f[i]` `Dead` with `failed(id, Dead, attempts+1, None, msg, now)`. Rebuild the batch from the remaining runs: under `DeadBlocks`, cut each affected key's run at the rejected entry; under `DeadSkips`, drop only that entry. If anything remains, repeat from step 1 (bounded as in Task 4).
     - `Retry(e)`: `abandon_redelivery` and record `retry(Failed)` per entry. No attempt is charged. Return `Err(Interrupt::Transient(..))`, so the partition backs off as a whole.
     - `Unknown`: reopen (Task 4 rules). Then:
       - reopened `seq == S+1` (and `next == K`): handle as `Committed`;
       - reopened `seq == S`: `abandon_redelivery` and return `true` (the runs are retried on the next tick);
       - anything else: `SinkDiverged`.
     - `Fenced`: `SinkFenced`.
  - `ParkError::RedeliveryPending` from `begin` is `Interrupt::Stop`: only a second live worker could cause it.

- [ ] **Step 1: Write the failing tests:**
  - `eos_parked_redelivery_exactly_once_across_crash`, with both branches as two `#[tokio::test]`s, `_committed` and `_not_committed`. Pre-park lsn 0 (key 1, `Retrying`, due) and set *K* = *W* = 1.
    - `_committed`: script `[CommitThenHang]`, abort, restart. Then lsn 0 is visible once, the parked store is empty, pending is `None`, and `committed(0).seq == 1`.
    - `_not_committed`: script `[Hang]`, abort, restart. The restart first abandons the record (pending `None` after open), then redelivers. Then lsn 0 is visible once.
  - `eos_parked_redelivery_rejected_marks_dead_and_retries_rest`: pre-park key 1 at lsns 0 and 1 and key 2 at lsn 2 (all due), *K* = 3, `reject_if(lsn == 0)`, `exhausted: block`. Then lsn 0 is `Dead` with attempts 1, lsn 1 is still parked, lsn 2 is visible once, and pending is `None`.
  - `eos_parked_redelivery_retry_backs_off_without_charging`: script `[Retry("down"), Commit]`. Then the entry is delivered once, its `attempts` never changed, and pending was abandoned and then finished.
  - `eos_parked_redelivery_unknown_resolved_by_sequence`: `[UnknownCommitted]` and `[UnknownAborted]` variants. Each gives exactly-once visibility.
  - `eos_retry_path_ignores_entries_at_or_after_sink_offset`: pre-park key 1's dead head at lsn 0. The log is lsns 1..4 (key 1, then 2, 3). Script `[Hang]` on the log write; at this point lsn 1 is parked behind at an offset `>= K = 1`. Run `retry_now` on lsn 0 before the restart. After the restart, lsn 0 is visible once, lsn 1 is visible once (after lsn 0), and lsns 2 and 3 are visible once.
  - `eos_operator_retry_of_dead_entry_delivers_once`: a rejected change becomes dead. Clear `reject_if`, run `retry_now(P, Some(&[id]))`, wait. Then it is visible once, after the key's earlier changes.
  - `eos_pending_redelivery_with_ahead_sequence_stops`: pending seq 2 and sink seq 5 at open → `SinkDiverged`.
- [ ] **Step 2:** `cargo test -p walle-worker --test exactly_once` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `cargo test -p walle-worker` → PASS.
- [ ] **Step 5:** Commit `feat(worker): exactly_once parked redelivery settled by the sink sequence`.

### Task 6: Kafka config — the `transactions` block

**Files:**
- Modify: `crates/sinks/kafka/src/config.rs`

**Interfaces:**
- Produces:
```rust
#[derive(Debug, Clone, Deserialize)] #[serde(deny_unknown_fields)]
pub struct Transactions {
    #[serde(default = "walle-")] pub transactional_id_prefix: String,   // non-empty
    #[serde(default = "walle-")] pub group_prefix: String,              // non-empty
    #[serde(default = "walle-offsets")] pub offsets_topic: String,      // valid_topic_name
    #[serde(default = true)] pub create_offsets_topic: bool,
    #[serde(default = 60000)] pub timeout_ms: u64,                      // 1000..=900000
}
// KafkaConfig gains: #[serde(default)] pub transactions: Option<Transactions>,
impl KafkaConfig {
    /// `client_properties` plus `transactional.id = {prefix}{pipeline}-{partition}` and
    /// `transaction.timeout.ms`; checks the exactly_once constraints.
    pub fn transactional_properties(&self, pipeline: &str, partition: u32) -> Result<BTreeMap<String, String>, SinkError>;
    /// The resolved `Transactions` (the block, or its defaults when absent).
    pub fn transactions(&self) -> Transactions;
}
```
  The serde defaults are written as default functions; the values are as shown. Rules, all `Fatal` with these messages:
  - `acks: leader` with exactly_once: `"acks leader cannot be used with delivery exactly_once (transactions need acks all)"`.
  - `message_timeout_ms > transactions.timeout_ms`: `"message_timeout_ms ({m}) must not exceed transactions.timeout_ms ({t}) under exactly_once"`.
  - The plain `client_properties` path (at_least_once, at_most_once) with a `transactions` block: `"sink.config.transactions is only valid with delivery: exactly_once"`. This check sits in `KafkaSink::new`, not in `client_properties`.
  - `transaction.timeout.ms`, `isolation.level` and `transactional.id` in `properties` are rejected (they are owned, with the typed field `transactions.timeout_ms` for the first and none for the others).

- [ ] **Step 1:** Write the failing tests:
  - `transactions_defaults`: no block. `transactional_properties("p1", 3)` has `transactional.id == "walle-p1-3"`, `transaction.timeout.ms == "60000"`, `enable.idempotence == "true"` and `acks == "all"`.
  - `transactions_prefixes_apply`
  - `acks_leader_rejected_for_exactly_once`
  - `message_timeout_over_transaction_timeout_rejected`
  - `transaction_timeout_range_checked`: 999 and 900001 are rejected.
  - `illegal_offsets_topic_rejected`: `"a b"`.
  - `transactions_block_requires_exactly_once`: `KafkaSinkFactory.build(config with transactions)` fails with that exact message.
  - `transaction_properties_are_owned`: `transaction.timeout.ms`, `isolation.level` and `transactional.id` in `properties` are rejected.
- [ ] **Step 2:** `cargo test -p walle-sink-kafka config::` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** → PASS.
- [ ] **Step 5:** Commit `feat(kafka): transactions config for exactly_once`.

### Task 7: `KafkaTransactionalSink`

**Files:**
- Create: `crates/sinks/kafka/src/produce.rs`, `crates/sinks/kafka/src/txn.rs`, `crates/sinks/kafka/tests/exactly_once.rs`
- Modify: `crates/sinks/kafka/src/sink.rs` (`deliver` calls `produce::produce_all`; behaviour unchanged), `crates/sinks/kafka/src/lib.rs`, `crates/sinks/kafka/src/testing.rs`

**Interfaces:**
- Consumes: Task 1, Task 6, and the 5a `encode`, `TopicTemplate`, `classify` and `WalleContext`.
- Produces:
  - `produce::produce_all(producer: &FutureProducer<WalleContext>, template: &TopicTemplate, batch: &[Change], traceparent: Option<&str>, queue_full_timeout: Duration) -> BatchOutcome`. This is 5a's enqueue/await loop moved as is, including `failed_at_enqueue` and `enforce_key_order`. All 14 existing kafka-it tests and the unit tests must pass unchanged.
  - `pub struct KafkaTransactionalSink`, built by `KafkaTransactionalSink::new(pipeline: &str, config: KafkaConfig) -> Result<Self, SinkError>`, which contacts no broker. `KafkaSinkFactory::build_transactional` returns `Some(..)`, and its capabilities list all three guarantees.
  - Testing feature: `testing::read_topic_uncommitted(bootstrap, topic, expect, timeout) -> Vec<Received>` (`read_uncommitted`); `testing::open_transaction_records(bootstrap, topic) -> i64`, the sum over partitions of the high watermark minus the last stable offset (the `read_committed` `fetch_watermarks`). The implementer must first prove with a unit-style kafka-it check (`open_transaction_records_sees_an_open_transaction`) that a `read_committed` client's watermark query returns the LSO. If it does not, compute the LSO as the position a `read_committed` consumer reaches at end of partition, and record the choice; and `testing::commit_group_offset(bootstrap, group, topic, offset, metadata)`, a plain consumer commit used to plant foreign or diverged offsets. `KafkaSession::produce_without_commit_for_test(&mut self, batch)` (feature `testing`): begin, produce and flush, then return without committing.

**Behaviour:**
- **`open(p)`**
  1. Once per sink (a `tokio::sync::OnceCell`), ensure the offsets topic exists:
     - With `create_offsets_topic`: AdminClient `create_topics` with 1 partition and the broker-default replication (`TopicReplication::Fixed(-1)`). `TopicAlreadyExists` counts as success.
     - Without it: metadata must show the topic, else `Fatal("offsets topic {t:?} does not exist and transactions.create_offsets_topic is false")`.
  2. Build the producer from `transactional_properties(pipeline, p)` and call `init_transactions(timeout_ms)` in `spawn_blocking`. A retriable error is `Retryable` (the worker retries `open`); any other error is `Fatal`.
  3. Build a `BaseConsumer` with `group.id = {group_prefix}{pipeline}-{p}`, `isolation.level = read_committed` (so the offset fetch requires stable offsets) and `enable.auto.commit = false`. Take `group_metadata()`, then `committed_offsets([(offsets_topic, 0)], timeout)` in `spawn_blocking`. Drop the consumer.
  4. Offset `Invalid` → `None`. Otherwise parse the metadata `walle:1:<u64>` into `SinkCommit { next, seq }`; any other metadata gives `Fatal("consumer group {g:?} holds offsets walle did not write (metadata {m:?}); use another transactions.group_prefix or delete the group")`. `UnstableOffsetCommit` is `Retryable`.
- **`write(batch, commit)`**
  1. `begin_transaction`, then `produce_all` (no traceparent rule change).
  2. If any outcome is an error, call `abort_transaction` and return `Rejected(the Fatal-class indexes)` if any, else `Retry(first error)`.
  3. Otherwise call `send_offsets_to_transaction({(offsets_topic, 0): next, metadata "walle:1:{seq}"}, cgm, timeout)`, then `commit_transaction(timeout)`.
  4. Every transactional call runs in `spawn_blocking`, with a cloned `Arc` of the producer. On errors (an `RDKafkaError` from any of them):
     - fenced codes (`Fenced` -144, `ProducerFenced` 90, `InvalidProducerEpoch` 47, `TransactionalIdAuthorizationFailed` 53): `Fenced`, and the session is dead;
     - `is_retriable()` on commit: retry commit until `timeout_ms` has elapsed since `begin`, then `Unknown`;
     - `txn_requires_abort()`: abort, then `Retry`, or `Unknown` if the abort fails;
     - `is_fatal()` (other): `Unknown`, and the session is dead (the worker reopens);
     - any other error on `send_offsets`: abort, then `Retry`.
  5. A dead session's `write` returns `Unknown("session closed")` without calling Kafka.
- Dropping a session drops its producer through 5a's `drop_off_runtime`.

- [ ] **Step 1: Write the failing kafka-it tests** in `tests/exactly_once.rs`. Each test uses its own container (`KafkaContainer::start()`) and unique topic and pipeline names. Read back through `read_topic` (`read_committed`).
  - `eos_conformance`: Task 3's `run_all`. `bad` is a change whose value exceeds `message_max_bytes: 1000`, and `visible` decodes `read_topic` values back to lsns.
  - `eos_open_creates_offsets_topic`: after `open`, metadata shows `walle-offsets` with 1 partition. A second sink's open is fine.
  - `eos_open_requires_offsets_topic_when_creation_off`: the exact `Fatal` message.
  - `eos_commit_records_offset_and_sequence`: write a batch with `{next: 7, seq: 1}`, then an empty batch with `{next: 9, seq: 2}`. A fresh sink's open reports `{9, 2}`.
  - `eos_crash_mid_transaction_aborts_and_resumes_exactly`:
    1. Session A calls `produce_without_commit_for_test(10 changes)`. `read_topic_uncommitted` now sees 10, and `read_topic` sees 0.
    2. `mem::forget`-free drop of A (just `drop`).
    3. A fresh `open` (B) fences A, and the broker aborts A's transaction.
    4. B writes the same 10 with `{10, 1}`.
    5. `read_topic` sees exactly those 10, once each, in per-key order, and `open_transaction_records == 0`.
  - `eos_newer_session_fences_older`: A opens, B opens, A writes → `Fenced`. B writes → `Committed`, and only B's records are visible.
  - `eos_kafka_outage_blocks_then_delivers_exactly_once`: `timeout_ms: 10000` and `message_timeout_ms: 5000`.
    1. `stop()` the broker.
    2. A write returns `Retry` or `Unknown` within 12 s, never `Committed`.
    3. Keep the broker down for 15 s, then `restart()`.
    4. Apply the worker rule in the test: on `Unknown`, reopen and compare `seq`. Then write until `Committed`.
    5. `read_topic` sees each change once.
  - `eos_rejected_change_is_dead_parked_rest_committed` (kafka-it half): the batch is `[small, too large (2000 bytes), small]` with `message_max_bytes: 1000`. The result is `Rejected([(1, Fatal)])`, and `read_topic` sees nothing. Rewriting `[small, small]` → `Committed`, and both are visible.
  - `eos_foreign_group_metadata_is_fatal`: `commit_group_offset(group "walle-p-0", "walle-offsets", 5, "x")`, then `open` gives the exact `Fatal` message.
  - `eos_record_shape_matches_at_least_once`: the same change through `KafkaSink::deliver` and through `write` yields identical key, value and header names.
- [ ] **Step 2:** `cargo test -p walle-sink-kafka --test exactly_once -- --ignored` → FAIL.
- [ ] **Step 3:** Move the produce loop into `produce.rs`, then run the 5a suites: `cargo test -p walle-sink-kafka -- --include-ignored` → PASS (no behaviour change).
- [ ] **Step 4:** Implement `txn.rs` and the testing helpers.
- [ ] **Step 5:** `cargo test -p walle-sink-kafka -- --include-ignored` → PASS (the 5a tests plus the new ones).
- [ ] **Step 6:** Commit `feat(kafka): transactional sink with offsets in Kafka`.

### Task 8: Binary wiring and e2e, including the chaos test

**Files:**
- Modify: `crates/bin/walle/src/registry.rs`, `crates/bin/walle/src/run.rs`, `crates/bin/walle/src/config.rs`, `crates/bin/walle/tests/e2e.rs`

**Interfaces:**
- Consumes: `SinkRegistry::build_transactional` (Task 1); `Worker::exactly_once` (Task 4); the Kafka factory (Task 7); the testing helpers (Task 7).
- Behaviour:
  - `run` builds `registry.build_transactional(kind, &pipeline.id, config)` for `delivery: exactly_once` pipelines, and `registry.build` for the others. Every sink is still built before any network use.
  - The `sinks` vector carries an enum (`Plain(Arc<dyn Sink>, bool)` | `Transactional(Arc<dyn TransactionalSink>)`), and the worker is constructed with `Worker::new` or `Worker::exactly_once` to match.

- [ ] **Step 1: Write the failing tests:**
  - Config tests:
    - `exactly_once_accepted_for_kafka` (`#[cfg(feature = "kafka")]`): replaces `exactly_once_rejected_for_kafka`.
    - `exactly_once_rejected_for_webhook` and `exactly_once_rejected_for_stdout`: keep the existing exact messages.
  - Registry tests:
    - `declared_capabilities`: kafka lists `[AtMostOnce, AtLeastOnce, ExactlyOnce]`.
    - `every_exactly_once_factory_builds_transactional`: loop over `kinds()`. Every kind whose capabilities list `ExactlyOnce` builds with a minimal valid config (`kafka`: `{brokers: "127.0.0.1:1", topic: "t"}`), and every kind that does not list it gets the "does not support" `Fatal` from `build_transactional`.
  - E2E tests (`#[ignore = "needs Docker"]`, PG plus Kafka containers, using the 5a e2e harness and decoders):
    - `e2e_kafka_exactly_once_delivers_each_change_once`: 30 keys × 3 rounds of insert, update, delete.
      - The topic, read with `read_committed`, holds every change of the pipeline's log exactly once. Compare the set of `walle-idempotency-key` headers with the log's changes: equal, and no header repeats.
      - Per-key order equals log order (`assert_per_key_order`).
      - walle's committed offset equals the sink's *K* for every partition.
    - `e2e_kafka_exactly_once_survives_repeated_kills` (the chaos test). Config: `log.partitions: 2`, `sink.config.linger_ms: 100`, `max_batch` default.
      1. A writer task inserts and updates 40 keys for 20 rounds, continuously, across the kills.
      2. Repeat 6 times: start `run`; wait until `open_transaction_records(topic) > 0` (a transaction holds records on the broker; poll every 5 ms, give up after 10 s and count a miss); then hard-kill `run` by aborting its task (the same as `e2e_hard_kill_restart_loses_nothing_and_keeps_order`).
      3. Final run until the writer is done and *K* reaches the log end on both partitions.
      4. Assert:
         - no `walle-idempotency-key` appears twice in `read_topic`;
         - the set equals the log's pipeline changes;
         - per-key order equals log order;
         - `read_topic_uncommitted` count > `read_topic` count, which proves at least one aborted transaction;
         - at most 1 of the 6 kill rounds missed an open transaction (printed per round).
      - This must pass 5/5 consecutive runs locally before commit. Record the wall time.
    - `e2e_kafka_exactly_once_rejected_change_goes_to_dlq`: a row whose payload is over 1000 bytes with `message_max_bytes: 1000`.
      - That change is parked `Dead`, and `walle dlq list` (the existing dlq helper) shows it.
      - Every other change is visible once.
      - Under the default `exhausted: block`, later changes of that key are parked behind, not visible.
    - `e2e_kafka_exactly_once_diverged_stops_with_error`:
      1. Run to completion, stop.
      2. Use `commit_group_offset` to set group `walle-{pipeline}-0` to *K* − 1 with metadata `walle:1:1`.
      3. Restart. `run` returns `RunError::Worker` whose source is `SinkDiverged`, and its message contains `"walle is ahead of the sink"`.
- [ ] **Step 2:** `cargo test -p walle` → the unit tests FAIL. Then `cargo test -p walle --test e2e -- --ignored e2e_kafka_exactly_once` → FAIL.
- [ ] **Step 3:** Implement the wiring.
- [ ] **Step 4:** Run the new e2e tests, then the whole e2e binary → PASS. Run the chaos test 5 times in a row.
- [ ] **Step 5:** Commit `feat(walle): exactly_once pipelines on the kafka sink`.

### Task 9: Docs

**Files:**
- Modify: `README.md` (Delivery section at line ~34; Kafka sink "Ordering and failures" and a new "Exactly once" subsection; Known limitations ~515 and ~688), `examples/walle.yaml`, `HANDOFF.md`

The README "Exactly once" subsection covers these points, in this order:
1. Consumers must read with `isolation.level=read_committed`. Kafka's default `read_uncommitted` shows records of aborted transactions, which look like duplicates.
2. What it guarantees, and the protocol in five lines (*K*, *S*, `walle-offsets`, fencing by `transactional.id`).
3. The `transactions` block table (Task 6), and the uniqueness of `transactional_id_prefix` and `group_prefix` across deployments that share a cluster.
4. Cost: one producer (and its connections) per walle partition per exactly_once pipeline.
5. Under exactly_once, sink outages block the partition; they are never parked per key. `retry.max_attempts` does not apply. Only rejected changes (too large, invalid topic, authorization) go to the DLQ.
6. `SinkDiverged`: what it means and how to resolve it:
   - reset walle (`walle dlq` does not apply here);
   - or delete the group / set its offset, and the risk of each.
7. The offsets-retention fallback:
   - when it triggers: idle longer than `offsets.retention.minutes` (7 days by default), or a new offsets topic or cluster;
   - what it costs: changes in the one window between a Kafka commit and walle's commit can be re-sent;
   - the advice: raise `offsets.retention.minutes` for the offsets topic's groups, or keep pipelines non-idle.
8. Switching an existing pipeline to exactly_once starts at walle's committed offset (the same fallback, with no duplicates, because *W* is exact then).

Add an `examples/walle.yaml` commented exactly_once block, and update the parsing test `example_kafka_pipeline_is_valid` so it covers the new block. In HANDOFF, add a section "Exactly once (plan 5b, 2026-11-28)" listing the design, the suites and per-test times; Task 10 fills in the numbers.

- [ ] **Step 1:** Write the docs. `cargo test -p walle example_` → PASS.
- [ ] **Step 2:** Commit `docs: exactly_once delivery on Kafka`.

### Task 10: Full verification, the PG 19 harness flake, HANDOFF numbers

**Files:**
- Modify: `crates/testkit/src/pg.rs` (only if the cheap fix works), `HANDOFF.md`

- [ ] **Step 1: Fix the PG 19 flake if cheap.** In `PgContainer::start`, retry `get_host_port_ipv4(5432)` on `PortNotExposed` every 100 ms for up to 10 s before panicking. Docker Desktop publishes the port mapping shortly after start under parallel starts. Verify with `WALLE_TEST_PG=19 cargo test --workspace --no-fail-fast -- --ignored` twice. If the panic still appears, revert and record it as a deferred item with the evidence.
- [ ] **Step 2:** Run `just ci` → green.
- [ ] **Step 3:** Run `cargo check -p walle --no-default-features` → builds.
- [ ] **Step 4:** Run `cargo test --workspace --no-fail-fast -- --ignored` on PG 17 → all pass. Record counts per binary and the new tests' times (run alone).
- [ ] **Step 5:** Run the same with `WALLE_TEST_PG=15` and with `WALLE_TEST_PG=19` once each. A failure that the HANDOFF documents as a pre-existing flake is retried once and reported.
- [ ] **Step 6:** Fill the HANDOFF section with the numbers. Run `docker ps -a --filter label=walle.test.kafka` and check that no containers started by this run are left.
- [ ] **Step 7:** Commit `docs(handoff): exactly_once verification results` (plus `test(testkit): ...` for the flake fix if it landed).

## Execution notes (for subagent-driven development)

- **Models.**
  - The most capable model implements and reviews Tasks 4, 5, 7 and 8 (protocol, worker integration, reconciliation, Kafka transactions, chaos e2e). It also does the final whole-branch review and the fix wave.
  - A mid-tier model does Tasks 1, 2, 3, 6, 9 and 10 and their reviews. Task 2's Postgres half is reviewed by the capable model if the mid-tier reviewer flags concurrency.
- **Order:** 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8 → 9 → 10. Task 6 depends only on Task 1 and may run before Task 4 if useful. Task 7 needs Tasks 1, 3 and 6. Task 8 needs everything before it.
- **Ledger** in `.superpowers/sdd/`. Before deleting it, copy rulings and deferred minors into `docs/superpowers/plans/2026-11-28-exactly-once-decisions.md` and commit that file.
- **Reviewers check each task against the spec section and R1–R4,** not only against this plan's wording. Any deviation from the approved design needs a recorded ruling.
- **Containers:** each kafka-it and e2e test starts its own containers and removes them when it ends. `docker container prune -f` must not be used: other sessions' containers may be running.
