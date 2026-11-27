# Plan 5b execution record: rulings, open items and deferred minors

This record covers the execution of [plan 5b](2026-11-28-exactly-once.md). Its entries were copied from the execution ledger before the ledger was deleted. HANDOFF.md, "Exactly once (plan 5b)", has the per-test wall times.

The owner approved the plan as written, including rulings R1–R4 and no offsets keepalive.

## Fixed after the execution (owner's request)

- **Important A** (found by the fix-wave re-review, left open by Ruling F-d, fixed afterwards on this branch at the owner's request):
  - Location: `crates/worker/src/partition/exactly_once.rs`, `resolve_unknown`.
  - The defect: after an `Unknown` outcome, the reopened sink's report counted as "committed" when it matched the session's own position (`next`, `seq`), whatever its epoch. With overlapping instances, a stalled fenced worker could take another writer's `(K, S)` for its own commit and finish its redelivery record, deleting parked entries that were never delivered (dead entries without a tombstone).
  - The fix: "committed" now requires the exact commit, epoch included. A report past the session's last commit that was written by another nonzero epoch means another worker took the sequence: the worker abandons its own redelivery record (a no-op on the log path) and stops with `SinkFenced` ("... another worker owns the partition"). Its reopen may also fence the newer worker, which then stops too; the README says to restart one instance.
  - Tests: `eos_unknown_redelivery_taken_by_another_writer_is_not_finished` and `eos_unknown_log_write_taken_by_another_writer_stops` (both failed on the old code: the worker kept running, and the first deleted `x`).
  - The README's "never a loss" for the overlapping-instances residual now holds.

## Rulings

Each ruling ends with what it costs if wrong.

- Ruling P1: Task 4 may add `TxnScript::UnknownSetting(Option<SinkCommit>)` to `MemoryTxnSink`. The plan's "sink hook" was unspecified, and this is the smallest scriptable equivalent. — Cost if wrong: one extra test-only variant.
- Ruling P2: the field is `transactions.timeout_ms`, as Task 6 owns the interface. Review Focus 5's `transaction_timeout_ms` means this field. — Cost if wrong: none.
- Ruling P3 (models): opus implemented and reviewed Tasks 4, 5, 7 and 8, the final review and the fix wave. sonnet did Tasks 1, 2, 3, 6, 9 and 10. — Cost if wrong: extra fix rounds.
- Ruling T3-a: the conformance `visible` closure is `AsyncFn(&S, u32)`, because `make` builds a fresh sink for each check. — Cost if wrong: none.
- Ruling T4-a: when K is present and W is absent, W is treated as 0 and walle commits `W := K`. The design's table has no explicit row for this case, and this is the only reading that loses nothing. — Cost if wrong: none.
- Ruling T4-b: when an `Unknown` resolves to committed, its deliveries are recorded `Ok`, because they were delivered. — Cost if wrong: a small fix.
- Ruling T5-a: the `Eos::pending` flag is accepted. Before any other transaction, an unsettled redelivery record is settled against the in-memory S. This closes a silent-loss path: a failed abandon followed by a log commit. — Cost if wrong: a little extra state.
- Ruling T7-a: transactional producers set `metadata.recovery.strategy=none` (overriding `properties`), and a watchdog turns a stuck transactional call into `Unknown`.
  - Why: in librdkafka 2.16, after an all-brokers-down outage, the default `rebootstrap` makes `send_offsets_to_transaction` ignore its timeout.
  - Recovery still works: the reopen after `Unknown` builds a new producer, which re-bootstraps.
  - The abandoned calls run on detached threads, so they never block runtime shutdown (fix round 1).
  - Cost if wrong: after broker IP changes, a partition is stuck until its reopen.
- Ruling T7-b: the testkit Kafka container gets a separate inter-broker listener. Transactional produce fails with NOT_ENOUGH_REPLICAS without it. — Cost if wrong: none.
- Ruling T7-c: the produce wait inside a transaction is bounded by the transaction deadline, not by `message_timeout_ms`, because delivery reports outlived `message_timeout_ms` in the outage test. — Cost if wrong: a longer worst-case write.
- Ruling T7-d: the binary test updates (`exactly_once_accepted_for_kafka`, `declared_capabilities`) were made early, in Task 7. Between Task 7 and Task 8, a kafka exactly_once pipeline failed with `Misconfigured`; it never ran silently at-least-once. — Cost if wrong: none.
- Ruling T10-a: the verification is accepted with three single harness-flake failures, one each on PG 17, 15 and 19.
  - All three are `PortNotExposed` or SSLRequest connect errors from the Postgres testkit, in non-Kafka tests, and each passed on rerun.
  - The 10 s port-retry fix did not cure the flake, so it was reverted and recorded as open.
  - Cost if wrong: an intermittent red CI leg until a testkit port-allocator fix lands.
- Ruling F-a (fix design for the final review's Critical: a Kafka-fenced zombie worker's parking writes were trusted, and the pending row was settled by seq alone):
  - The pending row and `SinkCommit` carry the lease epoch. The Kafka metadata is `walle:2:<seq>:<epoch>`, and `walle:1:<seq>` is read as epoch 0.
  - Settle finishes a row only when both seq and epoch match. Otherwise it abandons the row: a fenced session's transaction never commits.
  - The open always commits W, which records the lease.
  - On `Fenced`, the session abandons its own row.
  - In the run phase, a lower-epoch foreign row is abandoned.
  - The lease is checked again before every exactly_once park.
  - The residual (a zombie that stalls between its lease check and its park) can cause at most one duplicate. It is documented in the README.
  - Cost if wrong: a rare duplicate under overlapping instances.
- Ruling F-b: a pending row with a higher epoch than this worker's stops the worker instead of being abandoned. Its owner is a newer worker that may still be live, and its transaction may still commit. — Cost if wrong: a stale worker stops when it did not need to, which is the right outcome anyway.
- Ruling F-c: a second residual of the same class is accepted. A lower-epoch worker opens the sink after the newer one, passes its lease check, then stalls before writing its record. That can duplicate at most one batch. It is documented with the overlapping-instances limitation. — Cost if wrong: a rare duplicate. Follow-up: a parking-store claim that fences writes by epoch.
- Ruling F-d: Important A (above) is real and matters for the no-silent-loss constraint. It was left out of the single final fix wave and surfaced to the owner, who asked for it to be fixed; it is now fixed (see "Fixed after the execution"). — Cost if wrong: none now.

## Other recorded decisions

- Task 2: Postgres `begin_redelivery` is `INSERT … ON CONFLICT DO UPDATE … RETURNING seq, (xmax = 0)`. The first version was `DO NOTHING` plus a snapshot SELECT, which could return `Ok` without writing under concurrent begins (fix round 1).
- Task 4: the session is kept in a never-locked `Mutex`, because `SinkSession` is `Send` but not `Sync`.
- Task 5: an `Eos::unresolved` gate means no transaction is written while an `Unknown` outcome is unresolved (fix round 1). Without it, a shutdown during the reopen could let the log path reuse the record's seq on the old session.
- Task 7: the LSO proof passed, so `open_transaction_records` uses the `read_committed` watermark. The crash test proves that a new open aborts a flushed open transaction.
- Task 8: the chaos test passed 5/5. Each round first waits for the killed run's transactions to be fenced, then for an open transaction of the new run. Eight staggered probes are used. 0 of 30 rounds missed an open transaction.
- Fix wave: error 53 (`TransactionalIdAuthorizationFailed`) is an authorization error, `Fatal` at open and `Unknown` during a write, not `Fenced`. The README now documents every `SinkDiverged` message, with SQL remedies against `walle.consumer_offsets` and `walle.parked_redelivery`.

## Test results (at the end of the branch, after the fix wave)

- `just ci`: green. `cargo check -p walle --no-default-features`: builds.
- `cargo test --workspace --no-fail-fast -- --ignored` on PG 17: 193/193 passed. This includes the Kafka suites (kafka.rs 14, exactly_once.rs 11) and the e2e binary (34, among them the 4 exactly_once e2e tests and the chaos test).
- The fix wave also ran:
  - worker exactly_once 46/46, three times in a row;
  - parking_postgres 37;
  - kafka 57 unit and 26 Docker tests;
  - the exactly_once e2e tests including chaos, twice.
- PG 15 and PG 19 ran at Task 10, before the fix wave.
  - PG 15: 191/192 (`zero_partitions_errors`, `PortNotExposed`; it passed alone).
  - PG 19: 191/192 on the first run, the flake hitting `whole_table_backfill_lands_once_in_order`; 192/192 on the second run.
  - They were not re-run after the fix wave. The fix wave touched the worker, parking, the Kafka sink and the README. None of that depends on the PG version, but it is unverified on 15 and 19.

## Deferred minors (the final review triaged each "fine to defer", except the Task 9 doc items, which the fix wave fixed)

- Task 1:
  - the `NullSession` `writes` recorder is never asserted;
  - `SinkRegistry::build_transactional` has no doc comment;
  - `Arc`/`Mutex` are fully qualified in the test module.
- Task 2:
  - no conformance check that finish ignores an id from another partition or pipeline;
  - the lock order between finish's and remove's multi-row DELETEs is not controlled (a 40P01 is possible in theory, and retried);
  - the race test's `join!` comment overclaims;
  - the log-sql module doc does not mention `walle.parked_redelivery`.
- Task 3:
  - `let hang` is always true and its `debug_assert` asserts nothing;
  - `UnknownCommitted` counts both "committed" and "unknown";
  - no test for fencing taking precedence over `reject_if`, nor for an open and write after a dropped hung write.
- Task 4:
  - no `Exclusive` newtype for the never-locked Mutex;
  - the transient-error `continue` branch is untested;
  - the Rejected loop has untested paths, and an empty `Rejected(vec![])` should be a contract break;
  - the rejected test should assert one retry;
  - `write_txn` is not raced against shutdown;
  - `recorder.transaction` drops unknown strings;
  - the walle-behind catch-up needs a comment.
- Task 5:
  - the failed-abandon test does not isolate the ordering;
  - the K-absent warning repeats;
  - a partial failure in `mark_rejected_dead` re-charges attempts;
  - "attempts never changed" is only checked indirectly;
  - the settle at open records `retry(Ok)` for removed ids;
  - the gate test uses real time, and log-path Unknown→shutdown has no test.
- Task 6:
  - the `topic.`-prefixed owned keys are not tested;
  - only the first validation fault is reported.
- Task 7:
  - an abort after a produce timeout gets about 1 ms, so outages become Unknown plus a reopen;
  - a zombie init can fence the next session (a spurious `SinkFenced`);
  - `parse_committed` accepts `+5` and `007`;
  - `metadata.recovery.strategy` is not in OWNED;
  - producer-only user properties reach the consumer and admin clients;
  - the offset-reading consumer has no watchdog;
  - `eos_conformance` `visible` ignores the partition;
  - 3+ OS threads are spawned per transaction;
  - detached threads leak, unbounded, if the hang recurs.
- Task 8:
  - the kill lands up to about 280 ms after an open transaction is seen;
  - the "from the new run" check is heuristic;
  - a poll label says K but polls W;
  - the DLQ test checks only `entries[0]`.
- Task 9:
  - a few long lines are not rewrapped;
  - the HANDOFF heading has a date range;
  - the `seq < r-1` guidance is too strict.
- Task 10:
  - the report's "the failing test ran 18.8 s" is the binary's total;
  - the flake-fix revert rests on one failing run;
  - the PG 15 timing is left out of a range.
- Final review (minor):
  - a deterministic `Retry` (offset overflow, commit-offset construction) would loop forever;
  - the README should say that a persistent retryable per-topic error blocks the whole partition;
  - the chaos e2e has no parked redelivery in flight;
  - throughput is capped at one transaction in flight per partition (inherent to the design; pipelining is a future option).
- Out of scope, recorded: lease epochs come from `unix_millis()`, so under clock skew two instances can both stop (an availability issue only, and it predates this branch).
