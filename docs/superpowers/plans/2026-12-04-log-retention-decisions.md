# Plan 10 decisions: open questions and recommended answers

**Revision 2 (owner answers, 2026-11-30).** Approved as recommended: D1 (DELETE plus the janitor's `VACUUM`), D2, D3 (`keep: 0s`, configurable), D5, D6, D8 (a blocked instance stays ready and shows `blocked` in the `/readyz` body and in status), D9, D10, D11, D12, and D13 (a) and (c). D7 is approved *for now*: Task 1's probe runs first, and lost rows or a reader crash loop stop the plan so D7 can go back to the owner; HANDOFF records per-source logs as a later redesign. D13 (b): run the gate; if the host load is too high, record it as inconclusive with the numbers, as in plan 8a. **D4 changed** (see D4 below): orphaned groups are forgotten automatically after `log.orphan_grace`.

These questions are for the owner, about [plan 10](2026-12-04-log-retention.md). The plan's tasks follow the recommended answers. Each entry says what it would change and which tasks it touches. When execution starts, this file becomes the execution record (rulings and deferred minors), as for earlier plans.

## Facts the answers rest on

- **Partitions are shared by all sources.** Every reader appends to all `log.partitions`, and every pipeline's worker reads all of them, committing past other sources' changes (`crates/worker/src/lib.rs`). So one partition's retention waits for the slowest pipeline of *any* source. A pipeline's backlog also holds other sources' entries, which it still has to read past.
- **One row of `log_batches` is one append**, i.e. a batch of 1 to about 1,000 changes. At 50k changes/s with batches of 100, retention deletes about 500 rows/s, not 50k.
- **Nothing else needs a committed entry.** Replay dedupe lives in `writer_positions`. Parked changes are copies in `walle.parked`. Exactly-once reconciles *K* against *W* and never reads below *W*. The API tail reads from the end. So `min over groups of committed` is the true floor.
- **A new pipeline starts at offset 0 today.** It gets the whole log. With retention, "the whole log" is whatever is still retained.
- **The sink contract already allows an empty exactly-once transaction** (`SinkSession::write`: "`batch` may be empty (offset-only transaction)"). That is how an `exactly_once` worker skips a discarded range without breaking *K* and *W*.
- **etl keeps at most one batch in flight plus one queued** (`FlushState::InFlightWithQueuedBatch`). A held append therefore stops etl from taking more of the stream. Whether the walsender connection survives a long hold (`wal_sender_timeout`, 60 s by default) is not known yet; Task 1 probes it first.

## Measurements (D1)

Setup: Postgres 17.12 in Docker Desktop (Apple M2 Pro, 10 CPUs, 7.6 GB VM), `shared_buffers = 512MB`. Tables as in migration 0001; 16 partitions; appends of 100 offsets with a ~20 KB payload (hex text, so it is TOASTed and compresses about 2×) at a fixed 300 appends/s (30k changes/s, ~6 MB/s) from 16 clients; tail reads (the real `read` statement) at 1,000/s from 16 clients; retention keeps the last 20,000 offsets per partition and runs every second. Latencies are exact per-transaction samples from `pgbench -l`.

**The host was not quiet.** Unrelated work on the machine kept the 1-minute load between 33 and 73 (10 cores) through every run. Latency differences between variants are therefore inside the noise and are not evidence either way. WAL volume, table size and dead tuples do not depend much on load, and are the useful numbers.

Round 1, 90 s each:

| variant | append p50 / p99 / p99.9 ms | read p50 / p99 ms | WAL MB | size at end | load |
|---|---|---|---|---|---|
| no retention | 8.7 / 123 / 308 | 1.5 / 17 | 559 | 537 MB, 27k rows | 63 |
| batched DELETE, default autovacuum | 7.9 / 118 / 243 | 1.4 / 20 | 644 (+15 %) | 435 MB, 3.2k rows | 68 |
| batched DELETE, per-table autovacuum tuned | 3.2 / 48 / 203 | 0.9 / 7 | 641 (+15 %) | 328 MB, 3.2k rows | 47 |
| LIST × RANGE partitions, DROP | 5.4 / 70 / 114 | 1.4 / 14 | 558 (+0 %) | live segments only | 54 |

A retention pass over 16 partitions took 30–50 ms at p50 (max 92–237 ms) for DELETE and 30 ms (max 117 ms) for DROP, under that load. No errors and no deadlocks in either.

Long run, 240 s each, size sampled every 30 s:

| variant | append p50 / p99 / p99.9 ms | read p50 / p99 ms | WAL MB | table + TOAST size, sampled every 30 s (MB) | load at end |
|---|---|---|---|---|---|
| no retention | 1.3 / 272 / 512 | 0.5 / 19 | 1,486 | 179, 360, 539, 718, 894, 1,073, 1,249, 1,424 (grows) | 16 |
| DELETE, autovacuum tuned | 1.9 / 65 / 153 | 0.6 / 10 | 1,764 (+19 %) | 181, 273, 335, 427, 427, 367, 368, 430, 430 (plateau ≈ 430) | 7 |
| DELETE + `VACUUM (SKIP_LOCKED)` every 5 s | 1.5 / 52 / 139 | 0.5 / 8 | 1,769 (+19 %) | 96, 97, 97, 97, 97, 97, 97, 98, 98 (flat) | 47 |
| partitions + DROP (segments of 50k offsets) | 12.5 / **1,635** / 2,195 | 2.2 / 62 | 1,485 (+0 %) | 183, 206, 202, 108, 98, 118, 139, 156, 156 (sawtooth) | 62 |

The live data is about 65 MB (3,200 batches of ~20 KB). A trim pass took 28–38 ms at p50 (max 150–380 ms) in every variant. The no-retention baseline's own p99 (272 ms) is higher than both DELETE runs, which shows how much of the latency is host noise. The one latency figure that stands out from the noise is DROP's append p99 of 1.6 s: every drop takes `ACCESS EXCLUSIVE` on the partition's parent table, and appends queue behind it. Raw outputs: the plan-10-bench folder in the session notes.

Reading:
- **DELETE costs WAL**: 15–19 % more than the appends themselves here, mostly TOAST chunk deletes and full-page images. DROP costs none.
- **DELETE's bloat is bounded by the vacuum cycle, not by the retained window.** Autovacuum visits a table at most once per `autovacuum_naptime` (1 min by default), so the table holds about one cycle of ingest in dead space. Per-table thresholds do not change the cycle, only what triggers within it. An explicit `VACUUM (SKIP_LOCKED) walle.log_batches` every 5 s, run by the janitor, kept the table flat at 1.5× the live data (97 MB), against 430 MB with autovacuum alone, at no visible latency cost.
- **DROP needs DDL on the hot path.** It creates segments ahead of the appends (an append to a missing segment fails), takes an `ACCESS EXCLUSIVE` lock on the parent for each drop (it waits for every in-flight read of the partition and blocks new ones behind it), and needs 16 × N tables. A segment is only droppable when its last offset is below every group's floor, so a segment's size is a tradeoff between how much is kept and how often DDL runs.

## Needing the owner

**D1. Retention mechanism.**
- **Recommended: batched `DELETE`, bounded by the partition's low watermark, with janitor-driven `VACUUM`.** It is the only variant with a stable footprint and no latency tail of its own: 1.5× the live data with the janitor's `VACUUM`. Its cost is about 19 % more WAL on the system DB than the appends alone (measured), which matters mainly when the system DB shares a cluster with a source.
  - The janitor runs `VACUUM (SKIP_LOCKED) walle.log_batches` every `log.retention.vacuum_every` (default 5 s) when anything was trimmed since the last one, under a session advisory try-lock so one instance runs it at a time. `VACUUM` cannot run in a transaction, so this lock is held on one pooled connection for the duration of the command only. walle owns the table, so no extra privilege is needed.
  - Lock footprint: a trim locks only its partition's `log_starts` row and the deleted rows. It never touches `log_heads`, so appends never wait for it, and reads never block on it.
  - Each `DELETE` starts at the stored low watermark, so it never rescans index entries it already deleted.
  - It fits per-partition floors that differ, needs no DDL, keeps the schema (and the SQLite plan in HANDOFF) simple, and migrates existing data in place.
- **Alternative: native partitioning with `DROP`.** No WAL and no vacuum for retention, at the cost of DDL on the hot path, `ACCESS EXCLUSIVE` locks, pre-created segments, a schema rewrite of `log_batches` in the migration, and coarser retention (whole segments). Worth revisiting if the system DB shares a cluster with a source at very high throughput, where the extra WAL is decoded by that source's walsender too.
- **Touches:** Tasks 2, 3, 5, 10.

**D2. Who runs retention and limits: every instance, coordinated by advisory try-locks.**
- **Recommended:** every process with the `reader` or `worker` role runs one janitor. Trims take `pg_try_advisory_xact_lock(trim, partition)`; floor raises take `pg_try_advisory_xact_lock(limits, hashtext(group))`; whoever gets a lock this tick does that piece, the others skip it. Usage reads are read-only and run everywhere. No leader election, no session locks, nothing new to deploy, and a crashed instance just stops taking locks.
- **Cost:** each instance runs one usage query per tick (one round trip, about `groups × partitions` index probes). With 10 instances, 10 queries/s.
- **Alternative:** one leader via a session-level advisory lock on a dedicated connection. It saves the duplicate usage queries, but adds a failover path to test.
- **Touches:** Task 5.

**D3. Grace window for delivered entries.**
- **Recommended: `log.retention.keep: 0s` by default.** Delivered entries are deleted on the next tick. Nothing in walle replays from the log today (no rewind command), and the system DB size is a goal. Operators who want a window for debugging set `keep`.
- **Alternative:** a small default such as `5m`. At 30k changes/s of 300 B that is about 2.7 GB kept.
- **Deferred:** `walle pipeline rewind <id> --to <time>` (it would need `keep` to be useful).
- **Touches:** Tasks 3, 4.

**D4. Orphan consumer groups (a pipeline removed from the config). Owner ruling (revision 2).**
- **Ruling:** a group whose pipeline no running instance's config has is an *orphaned group*. walle reports it loudly: a WARN at startup and every 10 minutes, `/api/v1/log` and the UI overview, `walle log status`, `walle check --connect`, and the `walle.log.orphans` gauge. It is **forgotten automatically after `log.orphan_grace`** (default `24h`, `null` turns automatic forgetting off): its `consumer_offsets` and `log_floors` rows are deleted, with an audit record (actor `walle`, kind `system`, action `log.forget_group`) in the same transaction and the `walle.log.orphans.forgotten` counter. `walle log forget-group <id>` forgets one sooner (audited with actor kind `cli`).
- **Grace timer survives restarts:** the first time a group is seen orphaned is stored in `walle.log_orphans (grp, first_seen)` (the system DB's clock), and a group seen configured again loses its row. So re-adding the pipeline within the grace period resumes it from its committed offset, as if nothing happened; re-adding it after it was forgotten starts it at the log start (D5).
- **How orphans are judged:** from the non-stale instances' heartbeats, which now carry the pipeline ids of each instance's config, plus the janitor's own config. With no non-stale instance listed (a registry error) nothing is judged orphaned that tick. A group configured on any running instance is not an orphan, so a rolling deploy that removes a pipeline starts its grace only once the last instance with it is gone.
- **Under `block`:** an orphan keeps holding retention and comes under the default `log.backlog` limits until it is forgotten, so it can block every source for at most `orphan_grace` (and the block's WARN says the pipeline is orphaned and names `forget-group`). It never blocks forever unless `orphan_grace` is `null`, which README and `check` warn about.
- **Touches:** Tasks 2 (table), 3 (`forget_group` with audit), 5 (janitor), 7, 8, 9.
- **Execution ruling (controller, final review).** Orphaned groups never trigger `discard: block`: the janitor leaves them out of the block state whatever their backlog. Otherwise groups left in `consumer_offsets` by pipelines removed before plan 10 would, under the default `max_bytes: 10GiB` and `block`, stop every reader on the first tick after an upgrade for up to `orphan_grace`. An orphan still holds retention until it is forgotten (by the grace or `forget-group`), stays in reports, WARNs and metrics with its backlog, and its WARN says when it is over a limit that it does not block and the log grows until it is forgotten. `walle log status` and `walle check --connect` list every consumer group with its backlog and flag groups in no running instance's config, so groups of removed pipelines can be forgotten before the first start. This supersedes the "Under `block`" bullet above.

**D5. Where a new pipeline starts.**
- **Recommended: at the log start** (the oldest retained entry), registered atomically with `LogStore::join`. That is today's "from 0" minus what retention has deleted. Earlier history comes from `initial_snapshot` or a backfill, as now.
- **Alternative:** at the end of the log (only changes from now on). Less backlog for a new pipeline, but it differs from today's behaviour and loses what is still retained.
- **Touches:** Tasks 2, 6.

**D6. What the limits measure, and where they are set.**
- **Recommended: per pipeline (consumer group), on the pipeline's backlog**, summed over partitions:
  - `max_messages`: log entries from `max(committed, floor)` to the end;
  - `max_bytes`: the payload bytes of those batches (logical, uncompressed JSON; whole batches);
  - `max_age`: the append time of the oldest such batch, by the system DB's clock.
  A default `log.backlog` applies to every group, overridable per field in `pipelines[].backlog`.
- **Not per source.** Because partitions are shared, a source's entries are interleaved with every other source's, and the space a slow pipeline pins includes other sources' entries. A per-source limit would not bound anything. Per-source *visibility* is still useful; the status pages show each source's append rate and slot lag as now.
- **The backlog counts other sources' entries.** A pipeline filtered to source A still pins B's entries in its partitions until it commits past them, so they count. README says so.
- **The whole log is bounded** by the largest pipeline backlog limit plus `keep`.
- **Touches:** Tasks 4, 5, 7.

**D7. `discard: block` stops every reader, not only the pipeline's own source.**
- **Recommended: every reader and backfill of every source waits** while any pipeline is over a `block` limit. It is the only choice that bounds the log, again because partitions are shared: stopping only source A does not stop source B from filling A's pipeline's backlog. Status, `/readyz` body, metrics, the UI and the logs name the blocking pipeline and limit.
- **Consequence to accept:** one stuck or paused pipeline with `block` eventually stops all sources, and their WAL is then retained on each source. The way out is to resume or fix the pipeline, raise its limit, or set `discard: old` on pipelines whose data may be dropped.
- **Deferred:** per-source log namespaces (a source's own partition range), which would let a block stop only one source. That is a log-layout change for its own plan.
- **Depends on Task 1's probe.** If a reader held for minutes loses data or crash-loops, this needs another answer before Task 2.
- **Touches:** Tasks 1, 5, 6.

**D8. Is a blocked instance "not ready"?**
- **Recommended: no.** `/readyz` keeps its status code and adds a `blocked` field (pipelines, limits) to its body. A blocked instance's workers must keep running to drain the backlog, and a not-ready instance stalls rolling deploys, which is often how the fix arrives. "Loud" comes from the WARN log every 60 s, `walle.backlog.blocked`, the status pages and the UI banner.
- **Alternative:** turn `/readyz` 503 while blocked. That is honest for "is this instance doing its job", but orchestrators that restart on readiness would restart walle in a loop without helping.
- **Touches:** Tasks 5, 7.

**D9. How `discard: old` drops changes.**
- **Recommended: a floor, raised by the janitor and taken by the worker.** The janitor raises `log_floors(group, partition)` to the end of the oldest whole batches until the pipeline is under its limits, and records `floor_raised`. Retention then trims up to `max(committed, floor)`. The worker, finding its next offset trimmed (`LogError::Truncated`), reads its floor, skips to it, and records `skipped` with the exact range it skipped. Only the worker moves its committed offset, so leases and fencing are unchanged.
  - `at_most_once` and `at_least_once`: commit the floor.
  - `exactly_once`: an empty sink transaction carrying `SinkCommit { next: floor }`, then *W* = floor, so *K* = *W* and nothing in the range reaches the sink.
  - Parking: parked changes are copies and keep their own `on_failure.limits`. A key blocked by a dead change stays blocked; its changes inside the skipped range are skipped like the rest.
  - A `Truncated` read that no floor explains stops the partition with `WorkerError::LogTruncated` (a bug, never a silent skip).
- **Alternative:** the janitor moves `consumer_offsets` itself. It would fight the worker's lease (`CommitRegression`, fencing) and break exactly-once reconcile (*K* < *W* is `SinkDiverged`).
- **Touches:** Tasks 3, 5, 6.

**D10. What a discard records.**
- **Recommended: range records** in a new `walle.log_discards` table (pipeline, partition, `[from, to)`, entries, `floor_raised` or `skipped`, reason, time), the `walle.log.discarded{pipeline, reason}` counter, and a WARN log. The worker's `skipped` row is the exact loss. Entries are log entries of every source in those partitions, counted before the pipeline's table, op and CEL filters.
- **Alternative:** one tombstone per change in the existing `walle.discarded`, which needs each change's group key: the janitor would read and decode every discarded batch, which is heavy exactly when the system is already behind.
- **Touches:** Tasks 2, 3, 6, 7, 8.

**D11. Defaults.**
- **Recommended:** `log.backlog: { max_messages: null, max_bytes: 10GiB, max_age: null, discard: block }`; `log.retention: { keep: 0s, interval: 1s, batch: 5000, vacuum_every: 5s }`; `log.orphan_grace: 24h`.
  - `block` never loses data, which is the project's first rule; dropping data must be a choice.
  - Bytes are what fills the system DB's disk, so `max_bytes` is the one limit set by default. 10 GiB is about 30 minutes at 6 MB/s (30k changes/s), hours for most deployments, and fits a small system DB volume.
  - No default `max_messages`: entry sizes vary a lot, so a count says little about disk. No default `max_age`: a quiet pipeline's oldest entry can be old without anything being wrong.
  - `interval: 1s` is a whole tick of overshoot past a limit at most (≈ 6 MB at the rate above). `batch: 5000` batches per partition per tick bounds a trim transaction (≈ 100 MB at 20 KB per batch) and lets the first runs after the upgrade catch up in bounded steps.
- **Alternative:** a larger default `max_bytes` (for example 50 GiB) for more pause headroom, or `max_age: 7d` as a second safety net.
- **Touches:** Task 4, README.

**D12. Visibility surface.**
- **Recommended:**
  - Metrics: `walle.log.size`, `walle.log.entries`, `walle.log.age` (per partition); `walle.backlog.changes`, `walle.backlog.bytes`, `walle.backlog.age`, `walle.backlog.blocked` (per pipeline); `walle.log.trimmed.entries`, `walle.log.trimmed.bytes`, `walle.log.trim.duration`, `walle.log.floor.raised`, `walle.log.discarded`. Every janitor reports the same gauges; aggregate with `max`.
  - API: `PipelineStatus.backlog`, `SourceStatus.blocked`, `GET /api/v1/log`, `GET /api/v1/pipelines/{id}/discards`.
  - UI: a log card on the overview (size, entries, oldest, blocked banner), a backlog panel and a discards table on the pipeline page, and the pause warning built from the pipeline's limits.
  - CLI: `walle log status [--json]`, `walle log forget-group <id>`; `walle check --connect` warns at 80 % of a limit, fails while blocked, and lists orphans; `walle describe` prints the effective limits.
- **Touches:** Tasks 5, 7, 8, 9.

**D13. The smaller hardening items.**
- **(a) Test ports across processes: fold in (Task 11).** The allocator is per process; two test processes can hand out the same port. A `std::fs::File::try_lock` on a per-port lock file, held for the container's life, fixes that with no new crate. Docker's "port is already allocated" is also retried on a fresh port.
- **(b) The plan 8a 2 % gate: fold in as a measurement (Task 12), conditional fallback.** It needs a quiet machine. Today's host load (33–73 during this plan's measurements) would make it inconclusive again; if Phase 2 cannot get load under 6, the task records that and the gate stays open. Alternative: a dedicated bench job on a CI runner (its own plan).
- **(c) Secret masking: fold in (Task 11).** Lowercase percent-encodings (`%2f`); every log line masked by a masking writer under the fmt layer, which covers errors logged inside long-running tasks; a redacting `Debug` for the OTLP config. Spans exported over OTLP are not covered by the writer; Task 11 audits them and documents what remains.
  - The brief says these gaps are "listed in HANDOFF". I did not find that list in `HANDOFF.md`, README or the plan files; the three items above are taken from the brief and checked against the code (`Interpolated::patterns` emits uppercase hex only; `init_logging` writes unmasked; `OtlpConfig` derives `Debug`). If there is a fuller list elsewhere, Task 11 should take it.
- **Touches:** Tasks 11, 12.

## Decided without the owner (say if you disagree)

- **Byte accounting by a running byte offset** (`log_heads.next_byte`, `log_batches.start_byte`), written by the append that already holds the head row. It makes backlog bytes one index probe per (group, partition), instead of a sum over the backlog every second. Migration 0015 backfills `start_byte` for existing rows (O(rows); the heap is small because payloads are TOASTed).
- **`Truncated` is detected in Rust** from the rows the existing `read` statement returns (a gap before the first batch), so reads run no extra statement.
- **The log start lives in `log_starts`, not `log_heads`**, so trims and joins never take the head row lock that every append holds.
- **Autovacuum settings on `log_batches`** (kept as a backstop next to the janitor's `VACUUM`) (scale factor 0, threshold 1,000, no cost delay, same for TOAST) in migration 0015. They need no server setting and only affect walle's own table.
- **Block resumes as soon as usage is under the limit** at the next tick (no hysteresis). The janitor's 1 s tick already damps flapping, and the readers resume immediately.
- **A failed usage read keeps the last block state** (fails closed).
