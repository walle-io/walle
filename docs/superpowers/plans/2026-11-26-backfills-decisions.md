# Plan 4a execution record: rulings and deferred minors

These are the decisions taken while executing [plan 4a](2026-11-26-backfills.md). They were copied from the execution ledger before it was deleted. Test results and the idle-source measurements are in HANDOFF.md, "Backfills (plan 4a)".

The owner approved the plan as written, including its five rulings:
- one backfill writer per source;
- the new `read` op;
- a vendored copy of etl's text parser;
- per-pipeline initial snapshots, targeted through `Origin`;
- one table per backfill, with a primary key required.

The coordinator added one condition: the vendored parser keeps etl's Apache-2.0 notice and an attribution comment naming the source file and the pinned rev, and the README mentions it.

## Rulings

Each ruling ends with its cost if wrong.

- Pre-flight, Ruling P1: `PostgresSource::with_backfills` and `BackfillConfig` move from Task 5 to Task 7. Task 5 builds only the Reconciler and StreamSchemas, plus the start fence. This avoids a forward type dependency. — Cost if wrong: none.
- Pre-flight, Ruling P2: Task 7 supplies the `seeded` schema for `read_chunk`, from the seed result kept by `PostgresSource`. — Cost if wrong: small plumbing.
- Pre-flight, Ruling P3: Task 8 may touch `source.rs` and the manager, so the reader can call `create_initial` before the pipeline starts. — Cost if wrong: none.
- Pre-flight, Ruling P4: per the coordinator's condition, the vendored codec carries etl's Apache-2.0 notice and an attribution naming the source paths and rev bb1eec6342d4a7437c74d5fe26c0f994b7ab6a0d. The README has a "Third-party code" note, since the repo has no NOTICE file. — Cost if wrong: none.
- Setup, models:
  - Implementers: sonnet for T1, T2, T3, T6 and T8; opus for T4, T5, T7 and T9.
  - Reviewers: sonnet for T1, T2, T3 and T8; opus for T4, T5, T6, T7 and T9.
  - Final review and fix wave: opus.
  - Cost if wrong: extra fix rounds.
- Task 4, Ruling: a primary-key-changing UPDATE must also evict the old key, because a chunk could re-emit a row that an invisible transaction moved to a new key. This was carried into Task 5: the destination passes the old group key from the update's old-key image as an extra touched key. Beyond that, PK-change semantics stay a documented limitation. — Cost if wrong: one extra field in `StreamBatch`.
- Task 4, Ruling: accepted the implementer's other deviations:
  - two stricter abandon rules: a lingering xip transaction split across batches, and buffering xids between `activate` and `set_floor`;
  - `Insert::NotYet(rows)` handing the rows back;
  - `advanced` notified only while a window is open;
  - a possible spurious HistoryGap.
  
  The reviewer accepted them on the merits; the two abandon rules close real gaps in the brief. — Cost if wrong: extra redos.
- Task 4, Ruling: folded reviewer Minor 3 into fix round 1. `try_insert` on a closed or unknown window returns `Insert::Closed`, because Task 7 races cancel and deactivate against it. — Cost if wrong: one variant.
- Task 5, Ruling: accepted these deviations:
  1. `StreamBatch` owns its changes.
  2. `pause()` rolls the in-process frontier back to 0. The reviewer judged this required: without it, a chunk could land ahead of etl's replay of a failed visible change.
  3. The replay test lives in `src/replay_test.rs`.
  4. The old key is computed on every conversion. Gating it could race a window opening.
  
  — Cost if wrong: an extra wait after a recover.
- Task 6, Ruling (plan defect): the plan's "identity mask = PK" for the fallback schema was wrong. It gives a different key and group key from the stream for REPLICA IDENTITY USING INDEX, NOTHING, and FULL with a column list that excludes a PK column. Amended: the identity is read at the chunk's snapshot from `relreplident` ('d' → PK, 'f' → all, 'i' → replica-identity index columns, 'n' → none). With NOTHING every row has the empty key, so any invisible change in the window evicts the whole chunk, which is conservative. — Cost if wrong: none.
- Task 6, Ruling: folded two reviewer Minors into fix round 1:
  - The equivalence test also runs with the stream's own schema and with the identity variants.
  - `backfill_testing` sits behind a `testing` cargo feature, the repo convention.
  
  — Cost if wrong: small diff.
- Task 7, Ruling: fixed the idle-stream stall now rather than deferring it, because Task 9 measures idle behaviour. A failed chunk emit poisons the emitter, and with no stream write nothing recovered it. Fix: a destination-side idle recover, serialised with `submit`. Also folded two Minors:
  - deterministic decode errors are capped like SchemaMismatch;
  - table starts are gated until the first seed, which matters for decoding text-fallback tables.
  
  — Cost if wrong: small diff.
- Task 9, Ruling: folded Minors 2 and 3 (table-filtered evidence) and Minors 5 and 6 (HANDOFF wording) into fix round 1. — Cost if wrong: none.
- Final review, Ruling: one fix wave.
  - Fixed:
    - C1: a slot-ready gate before any table starts, plus an e2e test with writers running before the first start.
    - I1: no history pruning while a window awaits its snapshot.
    - I2: a per-source `backfill.statement_timeout` (default 5 min), the last error surfaced with `note_error`, and a fail after 10 consecutive failures of one class.
    - I3 and I4: README and HANDOFF notes. Evicted keys get only what the stream carries. Upgrade workers before readers.
    - M1: E-string prefix lexing.
    - M3: backfill positions continue across runs.
    - M6: initial snapshots skip tables without a primary key, with a warning.
    - M7: README note on prepared and idle-in-transaction sessions.
  - Deferred: M2 (a 1 s idle list poll), M4 (a misleading `filter_error` message), M5 (no connect timeout, so a hung connect delays shutdown).
  - Cost if wrong: M5 means a slow shutdown on a hung source connect; M2 means one cheap system-DB query per second per source.
- Final, parked: `failure_class` counts server-side "source unavailable" errors (SQLSTATE 57P01–57P05, 53300, 08xxx) toward the 10 failures. So a source outage longer than about 2.5 minutes fails the backfill. That contradicts the README sentence "the source being unreachable never does". — Ruling: real and deferred, because there is one fix wave only. It is the first follow-up. A failed backfill must be restarted with `walle backfill start`; nothing is lost or reordered. — Cost if wrong: an operator re-runs a backfill.
- Final, parked: two cosmetic issues. The history over-cap warning blames a long-running transaction even when pruning was only skipped. A negative or non-integer `statement_timeout` gives a generic serde error. — Ruling: cosmetic, deferred. — Cost if wrong: a misleading log line or error message.

## Other recorded decisions

- Task 2: the reviewer's report left out the Assessment line. The spec verdict was ✅ with no Critical or Important findings, so I treated it as Approved. Task 8's review did the same.
- Task 7: the implementer's registration rule for chunk-row schema versions differs from Decision 7. It looks up the registry history first; if the version is unknown, it registers at max(last stream position, `Position::postgres(insert_lsn)`). The reviewer judged it safer than the plan's rule against `union::replayable`: the plan's position could understate the switch point and hide an older version from a replay.
- Task 9: the implementer relaxed three test assertions: the 3-chunk row count, evicted keys in the per-pipeline test, and a no-abandons assertion that became no-`lingering` abandons. The reviewer confirmed that none weakens a case-table guarantee.
- Final fix wave:
  - The C1 e2e test passes even with the fix reverted. On this machine the slot exists before the manager's first poll, so the unit test `no_table_starts_before_the_apply_slot_exists` is the real guard.
  - For I2, the implementer made three choices beyond the ruling:
    - transport-level connection errors are recorded but not counted;
    - `note_error` is allowed while Pending or Running;
    - `statement_timeout` is 0 or 1 ms to 24 h.

## Deferred minors (not fixed unless marked)

- Task 1:
  - The early poisoned return in `dispatch_as` names the reader's writer, not the part's writer. It affects only the error text.
  - The `fence` parts run serially on partition 0's chain and are not tested against an in-flight partition-0 append.
  - A doc line in position.rs is over 100 characters.
  - Whether a wildcard `Op` match mishandles `Op::Read`: checked in the final review, and nothing does. — **resolved**
- Task 2:
  - The memory store looks ids up with a linear scan.
  - Ids are not dense (nextval gaps), which is undocumented.
  - The `chunk_done` sum could overflow bigint, which is unreachable.
  - `create_initial` with an empty table list records the marker and returns `[]`. This is pinned as intended, and it is documented in the README.
- Task 3:
  - `raise_floor` uses `Vec::drain`, a memmove at saturation.
  - `widen` clamps silently at the top of the u64 range, which is unreachable.
  - Cosmetic ordering.
  - `xid + 1 - cap` overflows at u64::MAX, which is unreachable.
  - The history model test reads the floor from `h.floor()`.
- Task 4:
  - Pruning ignored windows still waiting for their snapshot. — **fixed in the final fix wave (I1)**
  - The in-flight emits list is pruned only when an emit is polled.
  - An unknown window id reports HistoryGap.
  - The buffer between `activate` and `set_floor` is unbounded.
- Task 5:
  - `old_key_if_moved` allocates per update for Partial rows and K images even when no backfill is active.
  - One Box is allocated per commit-only batch.
  - The start fence is not raced against shutdown, and the comment at source.rs:392 is garbled.
  - The frontier rollback is not isolable end to end; it rests on unit tests.
  - `shutdown_within` takes its snapshot of chunk emits without pausing.
- Task 6:
  - `search_path` is unpinned in chunk transactions, which changes how the fallback renders `default_expression`.
  - Union-fallback TEXT columns always mismatch, so they retry and then fail.
  - `filter_error` blames the filter for bound-cast data errors.
  - `prepare` per chunk fills the statement cache.
  - There is no test for FULL with a column list that excludes a PK column.
  - Identity-index validity is not checked.
  - The `statement_timeout` → Source error retried forever. — **fixed (I2)**
  - The E-string prefix check. — **fixed (M1)**
- Task 7:
  - `reltuples` 0 is recorded as an estimate, and a missing table is reported as "not published".
  - Per-chunk store and registry awaits block the table loop.
  - A small rate-limit burst across tables.
  - The idle recover fires about one `frontier_poll` late.
  - The gate is held across `stamp_versions`.
  - The decode-error metric records outcome `failed` with no reason.
  - A liveness-only extra Poisoned redo.
- Task 8:
  - The reader link is stored before `create_initial_snapshots` runs.
  - The error is logged twice in main.rs, following the existing pattern.
  - `--table` and `--pipeline` use `num_args = 1..`.
  - The README note on a source and its pipeline both taking an initial snapshot. — **done in Task 9**
- Task 9:
  - The footprint catalog diff leaves out slots, extensions and policies.
  - The pre-existing flaky worker test `failure_after_skipped_changes_resumes_at_the_failed_change`.
- Final review: M2, M4 and M5 (above); the `failure_class` SQLSTATE gap; prune-skip warning wording; `statement_timeout` error naming.
