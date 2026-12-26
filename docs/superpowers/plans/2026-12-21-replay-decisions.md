# Plan 17 decisions: open questions and recommended answers

**Revision 1 (owner answers, 2026-12-21).** Approved as recommended: R1 to R16, including R4 (reserve `~` in pipeline ids) and R14 (`governor`; any `about.toml` or `deny.toml` change it needs is asked first).

These questions are for the owner, about [plan 17](2026-12-21-replay.md). The plan's tasks follow the recommended answers. Each entry says what a different answer would change and which tasks it touches. When execution starts, this file becomes the execution record (rulings and deferred minors), as for earlier plans.

## Facts the answers rest on

- **Any row in `walle.consumer_offsets` holds retention** for its partition of its namespace. A consumer group is otherwise just a name: join, claim, commit, fencing and `Truncated` all work for any group.
- **`log_batches.created_at` is the only time the log stores**, per batch (append time on the system DB's clock). Source commit time is inside the payload (`txn.commit_ts`), absent on backfill rows.
- **Pipeline ids accept any non-control character.** No prefix or character is reserved today.
- **The live idempotency key is the same for every delivery of a change.** Brokers that dedupe on it (NATS `Nats-Msg-Id` in a duplicate window, 2 min by default; SQS/SNS FIFO, 5 min) drop a repeat silently after accepting it.
- **Fenced receivers keep the highest `walle-epoch` per (pipeline, partition).** Epochs of different lease names are not comparable.
- **SQS and SNS carry at most eight walle attributes**, to leave two for `route.attributes`.
- **Exactly-once positions are named from the pipeline id** in Kafka (transactional id, group) and NATS (marker subject); `build_transactional` takes the name.
- **Backfills already set the job pattern**: a table with states `pending → running → completed | cancelled | failed`, one runner per job under a lease, epoch-fenced store writes, CLI/API/UI start, list, status and cancel.

## Needing the owner

**R1. What a replay is: a side consumer beside live delivery.**
- **Recommended: a side consumer.** A replay is its own consumer group reading a fixed set of offset ranges, delivering beside live delivery, which keeps going. Per-key order holds within the replay and within live, not between them. It can be narrowed to tables and keys, it can go to another target, and it can't hold up live delivery or touch live's offsets, parked rows or sink position.
- **Alternative: rewind.** Move the pipeline's own committed offsets back to `from`. Everything after `from` is delivered again in order, so a consumer that applies state ends up correct without ordering by position. But it cannot be narrowed (every later change comes again), it holds live delivery behind the replay, and under `exactly_once` it has to move the sink's *K* backwards, which the reconciliation treats as divergence today. It could come later as `walle pipeline rewind`, a separate feature.
- **Alternative: replay in front of live.** One worker drains the replay before it continues live. That gives a total order per partition, but live stops for the length of the replay.
- **Touches:** every task.

**R2. Selection: time range or offset ranges, then tables and keys.**
- **Recommended:** exactly one of `since`/`until` or per-partition `ranges`. Then optional `tables` (`schema.table`) and `keys` (one table; each key a JSON object of every key column). Key matching uses the payload-v1 value, so `{"id": 42}` matches what consumers see in `key`. Keys don't prune partitions: every selected partition is read and the non-matching changes are counted `filtered`. That's simple and correct; pruning can come later.
- **Alternative: a CEL `where` expression**, using the transforms' CEL environment. It's more general (`key.id in [1,2]`, `op == "delete"`), but it's another thing to validate and document. Recommended as a follow-up.
- **Touches:** Tasks 1, 3, 5, 8, 9, 10.

**R3. Which time `since`/`until` mean: append time.**
- **Recommended: when walle appended the change** (`created_at`, the system DB's clock), resolved once at creation to batch-granular offsets. It needs no new index, it's exact against the log and it's cheap. It is close to commit time when walle keeps up. Under reader lag it's later. Two appends that overlap can put a batch at the edge of the window within milliseconds of it. The docs say all of this, and `--dry-run` shows the resolved ranges and entry count before anything runs. Resolution scans each partition's retained rows once (not the payloads). That is a one-time cost per replay, measured in Task 3 on a large local log; no index is added on the append path.
- **Alternative: source commit time** (`txn.commit_ts`). It's closer to what "changes made between 14:00 and 15:00" means. But it needs a skew margin between the source's and the system DB's clocks to find the offset window, an exact filter per change, and a rule for backfill rows, which have no commit time. It could be added later as `--commit-time`.
- **Touches:** Tasks 2, 3.

**R4. Naming and the reserved character.**
- **Recommended:** the replay group and its sink-position scope are `<pipeline>~<replay id>` (`orders~rp-7`), and `~` becomes reserved in pipeline ids. A config whose pipeline id contains `~` is rejected with a message, and migration 0021 refuses a system DB that already has such a group. This reuses every consumer-group mechanism (join, claim, fencing, `Truncated`, retention holds) and sink-position naming as they are.
- **Alternative: a separate `walle.replay_offsets` table.** Nothing gets reserved, but retention's trim query, the conformance suites and the `exactly_once` reconciliation would each need a second kind of consumer. That means more code on the trim path, which is the riskiest place to add it.
- **Owner question:** is reserving `~` acceptable? The release is still `0.1.0-alpha`.
- **Touches:** Tasks 1, 2, 4, 6.

**R5. Where replayed changes go.**
- **Recommended:** to the pipeline's own sink, or to a named target in the pipeline's config: `pipelines[].replay.targets.<name>` is a sink block (`kind`, `config`, optional `delivery`), checked like any sink. The API and CLI pick a target by name only. The changes go through the pipeline's own selection, filters, enrichment, transforms and routes. Routes that name fields the target kind does not take are rejected at config load.
- **Not recommended:** a sink config in the API request. It would let an API token send row data to any URL or broker it names (SSRF, data exfiltration), with credentials in request bodies and audit records.
- **Touches:** Tasks 7, 8, 9, 10, 11.

**R6. A range that has already been trimmed.**
- **Recommended:** refuse it with `409 replay_range_trimmed`, naming each partition's `from` and log start, and the oldest retained append time for a time range. Nothing is held. `from_log_start` / `--from-log-start` replays what is left, explicitly. The check and the hold are one atomic step (`join_at`), so a trim can't slip in between.
- **Touches:** Tasks 2, 3, 8, 9.

**R7. A running replay holds what it needs, within a bound.**
- **Recommended:** a replay holds retention from its cursor up. It never blocks a source, never gets a `discard: old` floor and is never treated as an orphan. If its held backlog goes past `log.replay.max_backlog` (default `max_bytes: 10GiB`, the same as the default `log.backlog`), the janitor fails the replay (`replay_hold_exceeded`) and releases its hold. That fails closed: it never skips silently, and the log can't grow without bound behind a stuck replay. A finished, cancelled or failed replay releases its hold at once. Its last cursor stays in its status, so a new replay can pick up from there if the entries are still kept.
- **Alternative:** no bound, so a replay holds until it ends or is cancelled. A stuck replay whose sink is down would then grow the log until the system DB fills.
- **Alternative:** counting replays towards `block`. A slow replay would then stop the source. Not recommended.
- **Touches:** Task 4.

**R8. How many replays at once.**
- **Recommended:** one running replay per pipeline, set by `log.replay.max_running`. Others wait as `pending`, oldest first. Each replay reads at most `log.replay.parallelism` partitions at once (default 4). This bounds the extra load on the sink and on the system DB, and under `exactly_once` the number of extra transactional producers.
- **Touches:** Task 7.

**R9. Failures during a replay.**
- **Recommended:** sink outages are retried with the pipeline's backoff for as long as the replay runs. A change the sink rejects permanently, or a transform failure under `on_transform_error: dead`, **fails the replay** at that offset, with the error and the cursor of each partition. Under `skip` the change is counted `skipped`. **Nothing of a replay is parked.** Parking is per live group and key, so a parked replay change would block live delivery of its key. Live's blocked keys don't hold a replay either.
- **Alternative:** record rejected changes in a per-replay error table and continue. That is more machinery, and it skips data unless the operator reads the table.
- **Touches:** Task 5.

**R10. The idempotency key of a replayed change.**
- **Recommended:** a per-replay key, the live key's hash plus the replay id. It stays stable across redeliveries within one replay and is distinct from live and from other replays. The live key is sent as `walle-replay-of` and as `replay.of` in the payload. This is what stops NATS and SQS/SNS FIFO from dropping a replay silently inside their dedupe windows. It also lets a consumer that dedupes on `walle-idempotency-key` accept a replay it asked for, and still find the original through `replay.of`.
- **Alternative:** keep the live key. That is right for consumers who want replays deduplicated against what they already have, but the broker drops are silent and depend on timing. Those consumers can dedupe on `replay.of` themselves.
- **Touches:** Tasks 1, 5, 6, 11.

**R11. Fencing headers on replayed messages.**
- **Recommended:** a replay message keeps `walle-pipeline` and `walle-partition`, drops `walle-epoch` and adds `walle-replay-id`, `walle-replay-epoch` and `walle-replay-of`. On SQS and SNS only `walle-replay-id` is sent, in `walle-epoch`'s place, so the count stays at eight; the epoch and `of` are in the payload. A receiver that fences by (`walle-pipeline`, `walle-partition`) on `walle-epoch` is then never confused by a replay. To fence replays, it keys on (`walle-pipeline`, `walle-replay-id`, `walle-partition`) with `walle-replay-epoch`.
- **Touches:** Tasks 1, 5, 11.

**R12. Who runs a replay in distributed mode.**
- **Recommended:** one member per replay, under the lease `replay:<id>`. Any worker-role member whose config has the pipeline (and the target) may take it. That member runs all the replay's partitions. The lease epoch fences its group commits (`claim`) and its store writes. On loss, the next holder claims the group and resumes from the committed cursors. This copies how backfills run, and replays are short, operator-started jobs.
- **Alternative:** spread a replay's partitions over members through the coordinator's per-partition leases. That gives more throughput on huge replays, but it means coordinator changes for a rare operation.
- **Touches:** Task 7.

**R13. Pause and cancel.**
- **Recommended:** pausing a pipeline also pauses its running replays: the operator's intent is to stop deliveries for that pipeline. Replays have no pause of their own, only cancel. A cancelled replay's delivered changes stay delivered, and its hold is released.
- **Touches:** Tasks 5, 7.

**R14. Rate limit.**
- **Recommended:** `rate` (changes per second per replay, optional, default unlimited), implemented with the maintained `governor` crate. It keeps a large replay from starving live deliveries to the same sink.
- **Owner question:** `governor` is a new dependency. Its licence (MIT) is in the allowed set, but it may need an `about.toml` or `deny.toml` review, which the owner rules on. If not approved, `rate` is dropped from this plan, and the docs recommend a target with its own capacity, or pausing the pipeline.
- **Touches:** Tasks 5, 7, 8, 9, 10.

**R15. What an `exactly_once` replay leaves on the broker.**
- **Recommended:** its Kafka consumer group (`{group_prefix}<pipeline>~<id>-<p>`) and its NATS markers stay where they are. The Kafka group expires after `offsets.retention.minutes`, and the NATS markers go with stream limits. walle doesn't delete broker state, and the docs say so. walle never reuses a replay id, so a leftover position is never read again.
- **Alternative:** delete them when the replay finishes. That means admin rights on the broker, which walle doesn't ask for today.
- **Touches:** Tasks 6, 11.

**R16. Dry run.**
- **Recommended:** `dry_run` / `--dry-run` resolves the selection and returns the per-partition ranges and the number of log entries in them. That count is before the table, key and pipeline filters, so it is an upper bound and is labelled that way. It holds nothing.
- **Touches:** Tasks 3, 8, 9.

## Deferred, not in this plan

- `walle pipeline rewind` (R1's alternative), commit-time selection (R3), CEL `where` (R2), key-based partition pruning (R2), parallel replays across members (R12).
- Replaying parked or dead changes: these are already redelivered through the DLQ commands (`concepts/dlq.md`), and they are copies outside the log.

## Execution record

Rulings made while building, by the implementing session. The owner has not explicitly approved them unless an entry says so, and each is open to change.

- **`at_most_once` replays stop at the first failed delivery (R9).** This mode commits a batch before sending it, so sending again could deliver twice. Any change the sink does not take, in an outage or by rejection, fails the replay at that offset, and nothing is retried. R9's "outages are retried" applies to `at_least_once`. The cost: a short sink outage ends an `at_most_once` replay, and its status shows where. Shown to the owner on 2026-12-22, who neither objected nor explicitly approved it.
- **A time range that was or may be partly trimmed is refused (R3, R6).** A trim records in the partition's `log_starts` row, in its own transaction, the newest append time it ever deleted and the log start it left. A time range is refused if that time is at or after `since`. It is the maximum, because append times can be slightly out of offset order: it can refuse a `since` within moments of a deleted entry, and never misses one. The first version of this rule looked only at the oldest retained entry, and so refused quiet partitions of which nothing was deleted. That older rule still decides for times at which a trim may have left no record: before migration 0021, or when an older walle trims the same database. A third column has the time up to which that is so. Migration 0021 sets it to its own time for the partitions trimmed before it, so every later time is certain from then on, also in a partition that is never trimmed again, such as the emptied shared range from before migration 0017. After an older process has trimmed, nothing is certain in that partition until a trim by the new version finds it, whether or not it deletes anything; that trim sets the column to its own time. The column never moves back. The refusal then says "may have been deleted". `from_log_start` accepts what is left. With the default `log.retention.keep: 0s`, delivered entries are deleted within moments, so replay needs `keep` set beforehand.
- **`log.replay.max_backlog` measures only what a replay alone holds (R7).** Batches that a live pipeline or `keep` holds anyway do not count: otherwise a replay under a large `keep` would fail at once. It has no `max_age`, because replays read old entries by design. In a source with no pipelines, everything past `keep` from the replay's cursor counts.
- **Forgetting a pipeline fails its open replays (R7).** Otherwise a replay that nothing can run would hold the log up to its limit.
- **Keys are checked and rewritten at creation (R2).** They must name exactly the table's key columns, in the form payload v1 writes. Types walle cannot match for certain are refused: floats, JSON, arrays, numeric without a scale, `char` without a length, and others such as `inet`. Domains and extension types are registered as plain `text`, so their keys are taken as typed. A replay by key that delivers nothing says so in its status.
- **`replays.keys` is `json`, not `jsonb`.** `jsonb` rewrites number text, and keys are compared by it.
- **The webhook sink sends no `walle-replay-of` header (R11).** Its `idempotency-key` covers the whole request. The payload has `replay.of` for each change.
- **A backfill's progress is fenced by the leader's epoch (not part of replay).** `backfill_chaos` failed in 4 of 83 CI jobs that ran the test on this branch, against 0 of 140 on other branches: a range's cursor moved back after a takeover. The logs are consistent with an old reader leader that stalled between its lease check and `chunk_done` and wrote after the new leader; they do not show that write itself. Plan 12a (R7) had accepted that write as harmless. By the code it loses no rows, but it can also open a settled range again, and then the backfill never completes until the next restart or takeover. Now every write of the backfill manager (`start`, `chunk_done`, `record_key`, `note_error`, `fail`, `record_throttle`) locks its row and then checks the epoch in a second statement. `fail` had checked it in the statement that waits for the row, which can miss a takeover that commits during the wait. The server ends such a transaction after 2 s without a statement, so a frozen process cannot keep the row from a new leader for longer. The cost: one more small read per chunk, and a transaction for writes that were single statements.
- **A target does not keep replayed changes off the live destination when `route` sets the address (R5).** The pipeline's `route` applies to a replay and wins over the target's own topic, subject, stream, queue or topic ARN. The preview, `walle check`, the status, the list and the web UI say so. A route set by a Python function cannot be seen by any check.
- **Consumers order by `(offset, output_index)`, not by `position`, and pausing does not protect order.** The approved contract said both. `position` is base64 text, and the positions of backfilled rows do not compare with those of streamed changes. Pausing a pipeline pauses its replays too (R13), so it cannot let a replay go first. A consumer that keeps the latest value per key has to skip older offsets, have the stored offsets of the affected keys reset, and get a replay up to now.
- **Replay ids are `rp-<n>-<random>`, not `rp-<n>` (R4, R10).** A system DB restored from a backup hands out the same numbers again. The random part keeps consumer groups, sink positions and idempotency keys of different replays apart.
- **A target that no running instance has fails the replay after 5 minutes.** Until then a rolling deploy can bring it. In single mode it fails at once. Otherwise the replay could only hold the log.
- **`undelivered` and `waiting` were added.** `undelivered` counts and locates what an `at_most_once` replay committed and may not have delivered. It is never too low, except for a killed process: the batches it was sending, and its last second, are not counted, and then only counts below the number of entries show it. At most 8 ranges are kept per partition, and older ones are joined. `waiting` says why a replay does not move. It never quotes a sink's message, and an old reason can show for about 30 seconds after its process died.
- **Python timeouts and failed lookups (R9).** A failed enrichment lookup is retried like a sink outage. A Python call that keeps running into its time limit fails the replay after `on_failure.retry.max_attempts`. A call that never returns makes it wait, as live delivery does. Under `at_most_once` the first of any of these fails it.
- **A shutdown can wait for one `at_most_once` call.** A batch that is committed is sent before the process stops, because no later run would send it. The process's shutdown deadline bounds the wait. A cancel does not wait.
- **A failed or cancelled replay may have delivered up to one batch per partition past its cursor.** That is not in the count. A crash under `exactly_once` can leave one transaction out of the counts.
- **After a cancel the last counts come from the run that was cut short.** The store takes them once, from the run it had at that moment and no older one. Until then the count is shown as "at least". If that run's process died, it stays so.
- **The Kafka abort on drop is for replays only.** A replay that ends with a transaction open aborts it, so that `read_committed` consumers go on. Live delivery keeps its behaviour.
- **Mixed versions can end a replay.** An older process does not know what a replay holds. Such a replay fails and skips nothing.
- **Operators without `data:read` can start replays by key.** They see how many keys a replay has, not which. A failure's message is shown to everybody. Why a change failed is walle's own text. A run that cannot start can quote what a Python function's import or the sink's setup said; it has read no change by then, also when it takes over a replay that an earlier run had begun.
- **Dry runs are audited and count towards the mutation rate limit (R16),** because finding a time in the log scans it. A start whose request has ended by the time its ranges are found creates nothing.
- **32 characters of an unknown pipeline or replay id stay in the audit log.** The record has to say what a refused call went at. Nothing else that was typed into the wrong field is kept.
- **Ended replays are kept for ever,** and the lists are not paged.
- **The 2 s bound covers replay writes.** The server ends the transaction of a replay's create, claim, progress or end after 2 s without a statement, so a frozen process keeps neither the replay nor the log from others.
