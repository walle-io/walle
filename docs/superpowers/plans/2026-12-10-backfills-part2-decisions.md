# Plan 4b/4c (backfills part 2): decisions

Companion to `2026-12-10-backfills-part2.md`. Each entry gives the question, the options, the plan's choice and why. Entries marked **owner** need the owner's answer before Phase 2. The rest are calls within the brief and the standing priorities:
- reliability and consistency first;
- per-key order and the delivery guarantees hold;
- nothing added to the source DB, and read-only queries only;
- minimal load on the source;
- single-container mode keeps working;
- maintained libraries;
- no benchmarks on GitHub runners;
- no release until the owner says.

Status: **Revision 1 (owner approval, 2026-12-10): every recommendation approved as written, with two additions.**
- **D11:** standby replay lag (`pg_stat_replication.replay_lag`) is added as an optional throttle signal, off by default.
- **D15:** the FULL old-image fill is ON by default, with a source option to turn it off and an upgrade-notes entry for the behaviour change. Task B6 Step 1 still tests it first; if etl's old image lacks the value, the residual is documented instead.
- D4: the optional upstream etl issue is not filed.
- D2: a backfill with given-up keys stays `completed`.

Part A (4b) merges first. Part B (4c) runs on a fresh branch from `main` after that merge. During Phase 2 this file becomes the execution record (rulings, deferred minors), as in 12c.

Owner items, most important first:
- **D1**: the split into 4b and 4c;
- **D2**: the follow-up rule and its give-up residual;
- **D14**: `ctid` scans for FULL tables;
- **D15**: the FULL TOAST residual and the old-image fill;
- **D10**: default parallelism and the connection budget;
- **D11**: throttle signals and defaults;
- **D12**: cancelling walle's own chunk for waiting DDL;
- **D5**: what counts as a declared key;
- **D4**: no etl change for idle sources;
- **D8**: no `TABLESAMPLE`.

## Facts the answers rest on

- Plan 4a's ordering argument is per chunk. It uses only that a chunk's rows are the table's state at its snapshot for the keys it emits, never the shape of the chunk's `WHERE` and never other open chunks. So follow-ups (key lists), ranges (extra bounds) and parallel chunks need no change to the reconciler's rule. They need only the evicted-key report (A3).
- Eviction today records only xids per key, not what kind of change evicted it. A partial update is recognizable from `Change.op == Update && changed_cols.is_some()` (`convert.rs`), so the window can record it with the xid.
- On a cluster with no WAL traffic, Postgres sends a keepalive every `wal_sender_timeout / 2` (30 s by default). etl's own fallback status update comes at 60 % of `wal_sender_timeout`. The manager already polls the slot every 250 ms. So the in-process latency is not the bottleneck: the server's keepalive cadence is.
- `pg_current_wal_insert_lsn()` returns a record *start* pointer. Right after a page or segment boundary it points past the page header, where no record can end. `pg_switch_wal()` produces that case deterministically. Whether it stalls a chunk is tested first in Task A2, and the fix is dropped if it does not.
- Statistics views (`pg_stats`) show only tables the role can `SELECT`, which walle's role can already do. `pg_stat_activity` hides other roles' `state`, `query` and wait columns unless the role has `pg_read_all_stats` (in `pg_monitor`).
- A chunk's `ACCESS SHARE` lock conflicts only with `ACCESS EXCLUSIVE`, which most DDL, `VACUUM FULL`, `CLUSTER` and `TRUNCATE` take. A DDL waiting behind it makes every later query on that table queue behind the DDL. That is the one way a read-only backfill can stall an application.
- `VACUUM FULL`, `CLUSTER`, rewriting `ALTER TABLE` and repack-style swaps change a table's filenode and move every tuple without a logically decoded change.

## D1. Split the brief into 4b and 4c — **owner**

**Options.** (1) One plan and one branch for all seven items. (2) 4b for completeness (follow-ups, idle frontier, unique-key tables, byte sizing), then 4c for throughput and load (parallel ranges, throttling, `ctid`). (3) 4b for parallelism and throttling first, completeness after.

**Choice: (2).** The completeness items fix data the sink is missing today (unchanged TOAST of evicted keys) and a possible stall (A1/A2). They touch the reconciler and the chunk SQL, which are easier to review before concurrency multiplies the states. Parallelism raises source load, so it ships together with the controller that bounds it. `ctid` comes last and can be dropped on its own (D14). Each part has its own merge point and version matrix. One plan file holds both, so the owner approves the whole design once. The coordinator may re-check Part B's interfaces against Part A's merged code.

**Cost if wrong:** one extra merge cycle.

## D2. Which evicted keys are re-read, and when to give up — **owner**

**Options.**
1. Re-read every evicted key.
2. Re-read only keys whose recorded invisible changes include a partial update.
3. Re-read nothing and document the gap (today).

**Choice: (2), with at most 3 attempts per key, then give up (counted, logged per key, shown in status).**
- Full-image changes (insert, full update) and deletes already give the sink the key's whole newer state. So re-reading those keys adds source load and duplicates, and makes nothing more complete.
- Typical eviction counts are small (4a measured about 50 of 20k under four writers). Partial-update keys are a subset of those.
- The cap bounds work on a hot key that keeps getting partially updated. Giving up never loses or reorders a change. It leaves only that key's unchanged TOAST columns absent until its next full image. Today every evicted partial-update key ends like that.

**Owner question:** is "give up after 3, report the keys" acceptable, or should a backfill with given-up keys end `completed_with_gaps` (a new state) rather than `completed`? The plan keeps `completed` and a `gave_up` count, to avoid a new terminal state across the API, UI and the `BackfillState` serde contract.

## D3. Where follow-ups live

**Choice:** a jsonb list per range in `walle.backfill_ranges`, written in the same `chunk_done` transaction that moves the cursor past the evicting chunk. It is capped at 50,000 keys per range: overflow counts as given up. Follow-up chunks run before the range's next keyset chunk.
- Persisting the list with the cursor is what makes a crash between the eviction and the re-read safe. An in-memory list would be lost exactly when a reader fails over.
- The cap bounds the row size, at about 50,000 × key width.

**Cost if wrong:** jsonb rewrite cost on very hot tables. It is measured in the Part A e2e.

## D4. Idle sources: no upstream etl change — **owner** (confirm)

**Options.**
1. An upstream etl hook exposing "quiescent at `wal_end`" to the destination.
2. Walle-side: normalize L for the page-header case, and document `wal_sender_timeout`.
3. Generate WAL from walle, for example with `pg_logical_emit_message`.

**Choice: (2).**
- The hook (1) saves at most the 250 ms frontier poll per chunk. The wait on an idle cluster is the server's keepalive interval, which no client-side hook shortens.
- (3) writes to the source and is ruled out.
- What remains walle-side is a possible *stall*: when L sits just past a page header, the slot position can never reach it without new WAL. Task A2 tests that first with `pg_switch_wal()` and adds `record_end_bound` only if the test fails.
- The latency itself is an operator knob, a lower `wal_sender_timeout`, set per role or server-wide. walle documents it and does not set it.
- Optional and not blocking: an upstream etl issue asking for a `wal_sender_timeout` field in `PgConnectionOptions`, so walle could set it only on its own replication connection. The owner may want this filed; the plan does not depend on it.

**Cost if wrong:** idle-source backfills stay at about one chunk per 30 s until the operator lowers `wal_sender_timeout`. That is documented, and with `chunk_bytes` large chunks it is tolerable.

## D5. Keys for tables without a primary key — **owner**

**Options for a declared key:**
1. Any column list the operator names.
2. A list that must equal the key columns, in order, of a valid, non-partial, non-expression, immediate unique btree index over `NOT NULL` columns.
3. A list that must be a superset of such an index's columns.

**Choice: (2).**
- (1) cannot be made correct: keyset pagination over a non-unique or nullable key skips or repeats rows at chunk boundaries.
- (3) is correct but may have no index in that column order, which makes every chunk a sort over the table. That is the source load the owner wants to avoid.
- Resolution order without a declaration: the primary key, then the replica identity index (Postgres already guarantees it is unique, `NOT NULL`, non-partial and immediate). Otherwise refuse with a message naming `--key`.
- The resolved key is stored at start and re-resolved per chunk at its snapshot. A change (index dropped, PK changed) fails the backfill with the reason, instead of silently switching the cursor's meaning.
- The initial snapshot now includes replica-identity-index tables. Others are skipped with one WARN listing them (today they are skipped silently).

## D6. Byte-based chunk sizing

**Options:**
1. Estimate width from `pg_stats.avg_width`.
2. Estimate from `pg_relation_size / reltuples`.
3. Measure each chunk's received text bytes and adapt.

**Choice: (3).**
- `avg_width` counts a TOASTed value at its stored, compressed or pointer size, so (1) underestimates exactly the wide rows that matter.
- (2) excludes TOAST.
- Measuring is exact for what walle holds in memory. The first chunk of each range is small (100 rows), growth is at most ×4 per chunk, and shrinking happens at once.
- Defaults: `chunk_bytes: 8MiB`, and `chunk_size` (5,000) stays the row cap, so narrow tables behave as in 4a.
- Memory per source is about `max_tables × parallelism × max_pending_chunks × chunk_bytes`, which is 32 MiB with the defaults.

## D7. Range-shaped store in Part A (migration 0018)

**Choice:** Part A already moves the cursor from `walle.backfills.cursor` into `walle.backfill_ranges` (range 0, open bounds). 0018 copies the cursor of every pending or running backfill, so a 4a backfill in flight resumes where it was. `Backfill.cursor` stays in the API as range 0's cursor while there is one range.
- Follow-ups (D3) need per-cursor state anyway, and Part B's ranges are the same shape. One migration and one store contract change, instead of two.
- If Part B is never approved, the table holds one row per backfill, which is harmless.

The upgrade is tested on the 12c fixture, which has a backfill killed mid-way.

## D8. Range bounds from `pg_stats` only, no `TABLESAMPLE` — **owner**

**Options:**
1. `pg_stats.histogram_bounds` of the first key column.
2. `TABLESAMPLE SYSTEM` over a small page fraction.
3. Probing with keyset `OFFSET` queries.

**Choice: (1); without stats, one range (an INFO log says why).**
- (1) is a catalog read with no table I/O.
- (2) reads pages of a possibly cold table and is still a sort.
- (3) scans the index.

Bounds only balance the ranges. Coverage comes from sorting, deduplicating and checking the bounds in the source with the column's collation (plan, "Key ranges"), so stale or skewed statistics give unbalanced ranges and never gaps. An operator can `ANALYZE` the table to get a split. The plan does not do it for them, since that is a write to the source's catalogs.

## D9. Ranges on the first key column only

**Choice:** split on the first key column. Each range is internally a keyset scan over the full key.
- Bounds on a composite prefix would need row-comparison bounds and multi-column statistics, which Postgres does not keep as histograms.
- A first column with few distinct values (for example a tenant id with three values) gives at most that many ranges. That is the documented limit.

**Cost if wrong:** less parallelism on such tables, never a correctness issue.

## D10. Default parallelism and connection budget — **owner**

**Options:**
1. Parallel by default (for example 4 ranges).
2. Opt-in: `parallelism: 1` by default, raised per source or per backfill (`--parallelism`).

**Choice: (2), with a per-source `max_connections: 4` budget for chunk reads (a semaphore and a small connection pool), and `min_rows_per_range: 100_000`.**
- Minimal source load is a standing priority, and today's default load (2 tables × 1 read) is what operators have tested against.
- With the throttle on by default, raising `parallelism` is safe to recommend in the docs for large tables.
- A chunk releases its connection before the frontier wait, so connections are held only while a `SELECT` runs.
- The aux connection (floor snapshot, frontier, throttle signals) is separate, as today: total source connections are `max_connections + 1` per reader leader.

## D11. Throttle signals and defaults — **owner**

**Choice:** an AIMD controller on the number of concurrent chunk reads.
- Inputs: one read-only source query plus one system-DB `usage()` per `interval` (5 s).
- Defaults:

| signal | default limit | why |
|---|---|---|
| own slot lag (`pg_current_wal_lsn() − confirmed_flush_lsn`) | 1 GiB | the reader is behind; backfill appends compete with the stream on the same log |
| walle's backlog for the source's namespace | 0.5 of its `block` limit | slow down before `discard: block` stops the source |
| the source is blocked (`BlockMap`) | pause | an append cannot land; a snapshot taken now is wasted load |
| lock waiters (`wait_event_type = 'Lock'`) | 5 | contention on the source |
| active client backends | off | depends on the host's cores; operators set it |
| longest active query age | off | a long report is not necessarily load |

- Any signal over its limit halves the limit (0 pauses). All signals under 80 % of their limits for one interval add one, up to `max_connections`. `max_rows_per_second` stays a hard cap.
- Signals hidden by privileges count as unavailable, not as zero. The docs suggest granting `pg_monitor` to walle's role; walle never grants it.
- No crate: AIMD is a few lines with no maintained crate that fits better, and the existing token bucket stays.

**Owner question:** should physical replica lag (`pg_stat_replication.replay_lag`) be a signal, so a backfill does not make standbys fall behind? The plan leaves it out (it is not walle's slot). It is a small add if wanted.

## D12. Yield to DDL by cancelling walle's own chunk — **owner**

**Options:**
1. Do nothing. Rely on `statement_timeout` (5 min default).
2. Cancel walle's own chunk when a session waits on a lock it holds (`pg_blocking_pids`).
3. Set a short `lock_timeout` on chunks. This does not help: walle is the holder, not the waiter.

**Choice: (2), on by default (`yield_to_ddl: true`).**
- A chunk blocking an `ALTER TABLE` makes every application query on that table queue behind the DDL. That is the one way a read-only backfill can stall the application.
- Cancelling means dropping walle's own read (its transaction rolls back) and closing that connection. walle never signals another backend.
- The range redoes after backoff, and the throttle pauses for one interval.
- Worst-case delay for the DDL: one `interval` plus the cancel, about 5 s.

**Owner question:** is 5 s acceptable, or should chunk transactions themselves stay short (they already are, one `SELECT`)? A smaller `interval` costs one more catalog query per second.

## D13. Throttle state in the system DB (migration 0019)

**Choice:** `walle.backfill_throttle`, one row per source, upserted only when the state or its reasons change. The API process in distributed mode is not the reader leader and must show the state. That is the same reason backfill progress lives in the system DB. Metrics carry the live values.

## D14. `ctid` page ranges for `REPLICA IDENTITY FULL` tables without a unique key — **owner**

**Options:**
1. Refuse such tables (Part A's behaviour).
2. Order by every column (a sort of the whole table per chunk; types without btree ordering fail).
3. `ctid` page ranges with filenode-based rewrite detection (plan, "`ctid` ranges").

**Choice: (3), as the last Part B task, which the owner may drop.**
- It is read-only and index-free, and uses Postgres 14+ TID range scans (all supported versions).
- Its correctness argument has two residuals beyond 4a's:
  - A row moved by a *partial* update into an already-read page range never gets a full image. D15 covers it.
  - A rewrite restarts the backfill from page 0, which re-sends rows: at-least-once, still ordered.
- Without (3), a FULL table with no unique key cannot be backfilled at all. Its only path is the operator adding a key, which is a source change walle must not make.

## D15. TOAST under `REPLICA IDENTITY FULL` — **owner**

**Question:** under FULL, does etl's `old_table_row` for a partial update carry the unchanged TOASTed value? Postgres logs the old tuple of a FULL table with external values flattened. The plan's reading of the source says yes, but it is unverified.

**Choice:** Task B6 Step 1 tests it.
- If it does, `convert.rs` fills a FULL table's partial new image from its old image. That closes the TOAST gap for *every* streamed change of FULL tables, not only backfills, and makes D14's residual empty.
- If it does not, D14's residual (a moved row with a partial update keeps NULL TOAST columns) is documented.

**Owner question:** filling from the old image changes what sinks receive for FULL tables (values instead of NULL with `changed_cols`). It is more correct, but it is a behaviour change: approve, or keep it behind a source option?

## D16. Tests and measurement

**Choice.**
- New e2e files `backfills_part2.rs` and `backfill_chaos.rs`, plus a copy of `assert_backfill_order` in `tests/common/order.rs`. `e2e.rs` is edited by the parallel cleanup session, so this plan does not touch it; folding the copies together is a follow-up.
- Chaos: 2 readers, 2 workers, parallel ranges, kill, stall and worker SIGTERM events, with 12a's checkers plus range-cursor monotonicity and TOAST completeness.
- A mutation check (a `<=` upper bound) proves the chaos test sees range overlap.
- The measurement runs locally on a quiet host only, or is deferred and recorded as deferred.
- No new CI job: the new ignored tests join CI's existing `integration` matrix (PG 15 to 19) like every ignored suite. The chaos test runs locally, as `distributed_chaos` does.

## D17. Left out, with reasons

- **Dynamic range splitting (work stealing).** Splitting a running range needs a midpoint of an arbitrary type, which Postgres cannot compute without reading. Static ranges from statistics are good enough with D9's limit.
- **Per-table parallelism across sources.** The budget is per source (`max_connections`) because load is per source DB.
- **A separate backfiller deployment.** Still 12a D7: backfills follow the reader leader.
- **Point-in-time (whole-table) snapshots.** These would need one long transaction, which holds back `xmin` on the source. That is out of scope, as in 4a.

## Execution record (Part A)

Part A (4b) was executed as Tasks A1 to A6 on branch `claude/plan-4b-backfills-78bdb0`, task by task with a review after
each, then rebased onto `main` after the deferred cleanup (126ef43); Task A7 (ruling A7-R1) followed after a rebase onto
`main` 99a8ff2, then a whole-branch review and one fix wave. The ledger (`progress.md`), every task brief and
report are in `.superpowers/sdd/2026-12-10-backfills-part2/`. Nothing was pushed, tagged or released. HANDOFF.md,
"Backfills part 2: 4b (plan 4b, 2026-12-10)", has the design summary, suites, measurements and verification.

### Rulings

- **R1 (A1 → A4): A1 passes `StartPlan { key_source: PrimaryKey, key_columns: [] }`**, stored as NULL key columns
  ("resolve again at the next chunk"); A4 fills them through `BackfillStore::record_key`. A1 must not resolve keys. Cost
  if wrong: none.
- **R2 (A1): follow-ups are returned in insertion order**; requeueing an existing key keeps its place. Deterministic and
  cheap. Cost if wrong: test wording.
- **A2-R1 (amends D4's doc item): no `record_end_bound`.** The verify-first test passed without it: after
  `pg_switch_wal()` the background writer's standby snapshot (within about 15 s) moves the slot, so a chunk completes in
  7 to 13 s. Idle waits are about 0.2 s after a commit and 0.1 to 0.24 s after a `CHECKPOINT`, and are the same with
  `wal_sender_timeout` 60 s and 5 s. So the docs describe the measured behaviour, not D4's "about one chunk per
  `wal_sender_timeout / 2`", and do **not** recommend lowering `wal_sender_timeout`. The `archive_timeout` case is
  described as likely the same but not measured. Cost if wrong: a docs edit.
- **A4-R1: refuse every backfill of a table whose changes carry no key** (replica identity NOTHING, DEFAULT without a
  primary key, or USING INDEX on a dropped index), for every key source, with a message naming `ALTER TABLE ...
  REPLICA IDENTITY USING INDEX <index>` or `FULL`. Such changes share one empty group key, so a concurrent change evicts
  whole chunks and their rows are never re-sent. The same silent loss existed since 4a for primary-key tables with
  REPLICA IDENTITY NOTHING (4a called it conservative; it was not). Cost if wrong: such tables can no longer be backfilled
  (they cannot stream updates or deletes either).
- **CLI fold-back (after the rebase):** A4's stop-gap `BackfillCommand` wrapper (kept so `crates/bin/walle/tests/e2e.rs`
  compiled unedited) was folded back: `BackfillAction::Start` has `key: Option<Vec<String>>` and `e2e.rs` passes
  `key: None`, once the cleanup session's `e2e.rs` changes were on `main`.
- **A6 (byte stop):** the plan's `e2e_wide_rows_stay_within_chunk_bytes` bounds (largest chunk ≤ 4 × `chunk_bytes`,
  memory growth < 256 MiB) failed against D6 as built: the first chunk reads 100 rows before any row is measured, so
  2,000 rows of 1 MiB read a 100 MiB first chunk and the reader's memory grew 220 to 290 MiB. Fixed in the owning code
  (A5's chunk read), not the test: a keyset chunk stops after the row that reaches `chunk_bytes` and is then not the
  last; rows are decoded as they arrive. D6's 100-row start and ×4 growth are unchanged. Measured growth afterwards: 53 to
  67 MiB, every chunk about 8 MiB. Cost if wrong: one extra empty chunk when a cut falls on a range's last row.
- **A6-R1: the `gave_up` surface is Part A.** D2 says given-up keys are "shown in status"; leaving them out of
  `walle backfill status`, the API and the UI until Part B was a Part A gap, closed before merge. Cost if wrong: none
  (Part B's range table builds on it).
- **A7-R1: Task A7, amend the unmerged 0018, keep the last 100 keys.** `walle.backfills.gave_up_keys` (jsonb, the last
  100 given-up keys, newest last, cap-overflow keys included) is added to `0018_backfill_ranges` rather than a new 0019,
  since 0018 is not merged; the count stays exact. `Backfill.gave_up_keys`; API `gave_up {count, recent_keys}` with
  `recent_keys` behind `data:read` (`x-walle-redacted: filter,gave_up.recent_keys`, an upgrade note); CLI status; UI
  row. The give-up WARN and metric come only after a durable `chunk_done`; cap overflow is metered from the store's
  returned delta. Shipped in d2d625f. Cost if wrong: a column rename.
- **Final review fix wave.** The whole-branch review at d2d625f found one more case of the A4-R1 class: Postgres 15+
  accepts a publication column list without the replica identity's columns on an insert-only publication, so the
  changes key by the identity columns left (none, or not unique) and an insert evicts every chunk row sharing them,
  never re-sent. `check_identity_published` refuses such a table (a primary-key column under DEFAULT, an index column
  under USING INDEX, a backfill-key column under FULL left out) at the probe, at every chunk (direct `NoKey`) and in the
  initial-snapshot selection, naming the columns and the fix; walle never alters the source. The same wave logs the
  give-up WARN with the count only (keys are row data, hidden from the API without `data:read`), makes the PG
  `record_key` bump `updated_at` like the memory store, and documents three limitations: follow-ups keyed by the
  keyset key while eviction is by the change key (a partial update that also moves the keyset key settles `absent`), a
  key index whose collation differs from a nondeterministic column collation, and follow-up chunks bounded by the
  sizer's row limit rather than `chunk_bytes`. Verification is in HANDOFF.md.

### Deferred (Part A)

- The minors parked per task are in `progress.md`; still open after the fix wave: index collation and opclass are not
  checked against the column's (documented as a limitation), partitioned tables' `relreplident`, folding the e2e order
  checkers, and A7's remaining review minors. The `gave_up` surface, the WARN ordering, `record_key`'s `updated_at` and
  publication column lists without the identity are done (A7 and the fix wave).

## Execution record (Part B)

Part B (4c) runs on branch `claude/plan-4c-backfills`; the ledger (`progress.md`), briefs and reports are in
`.superpowers/sdd/2026-12-10-backfills-part2/`.

### Rulings

- **D14 dropped by the owner (2026-12-05): identical-row collapse and the stale-leader page skip; keyless FULL tables
  refused.** Task B6 built `ctid` page ranges (8d79914); the review and a coordinator check found two loss paths:
  identical rows of a keyless FULL table share one group key, so an invisible change of one copy evicts every copy from
  a chunk (across ranges too) and the survivors are never delivered; and a stale leader's unfenced `chunk_done` landing
  after another leader's `restart_ranges` could carry old-file page numbers, skipping pages or marking a range
  exhausted. Reverted: a FULL table without a primary key, replica identity index or declared key is refused as before
  B6 (manual start and initial snapshot end `failed` naming `--key` and `REPLICA IDENTITY USING INDEX`).
  `KeySource::Ctid`, `BackfillStore::restart_ranges`, `StartPlan.filenode` and `RangeState.filenode` were removed; the
  merged migration 0018's `walle.backfill_ranges.filenode` column stays, unused (always NULL).
- **R11 (D15): etl already delivers full images under FULL; pinned by a test.** B6 Step 1 found that Postgres logs the
  flattened old tuple under FULL and etl (bb1eec6, `parse_event_from_update_message`) fills the new tuple's unchanged
  TOAST fields from it: the update arrives with every column and `changed_cols` unset. walle adds no fill and no
  `fill_unchanged_toast` option (it cannot tell which values etl filled). `full_identity_update_delivers_unchanged_toast`
  (`crates/sources/postgres/tests/backfill_manager.rs`) pins it.
