---
title: Known limitations
description: What walle does not do yet, and the edge cases to know before running it.
---

walle is an early prerelease. These are the limitations known today, grouped by area.

## Running walle

- **Run walle under a restart policy** (systemd, Kubernetes, ...). A fatal sink error does not
  stop the process: the change is parked as dead (see
  [Delivery](/walle/concepts/delivery/#dead-changes)). walle still exits non-zero on log or
  fencing errors rather than limping on, and etl's retry budget for a failing table does not
  reset within a process.
- **Upgrading across the log's fencing change needs every walle process that writes to the
  system DB stopped first.** Older binaries fence appends with a row lock that newer ones no
  longer take, so a failover between an old and a new binary could let a stale append commit
  after the new epoch was recorded. Stop all of them, then start the new version.
- **Wakeups across processes are best effort.** An append's wakeup `NOTIFY` is sent after its
  commit, by a separate connection, and coalesces several partitions into one payload
  (`"3,7,12"`). The batch is already durable at that point, but a `NOTIFY` can be lost: if walle
  crashes between the commit and the `NOTIFY`, if the append is cancelled after its commit, on a
  clean shutdown with notifications still queued, or if that connection fails. Workers in other
  processes then see the batch at their next fallback poll, up to 1 s later. Workers of older
  binaries understand only single-partition payloads and fall back to that poll for lists, so
  mixed versions work but wake more slowly.
- **`max_in_flight_batches` above 1 delays acknowledgements.** The slot advances only past a
  batch once it and every earlier batch are durable, so with N in flight up to N batches are
  read but not yet acknowledged, and the slot's confirmed position (and `walle.source.slot.lag`)
  trails further behind the stream. After a crash or a failed append those batches are re-read
  from the slot and replayed (the log drops the ones it already holds). The default `1` has no
  such staleness.
- **Exported traces are not masked.** Every log line walle writes is masked (an interpolated
  `${NAME}` value, or a literal `api.session.key`, shows as its reference), but spans leave over
  OTLP without passing through that writer. The span fields walle sets (`pipeline`, `changes`,
  `source`, `events`, `partition`, and the API's `http.*`, `url.path` without its query,
  `request_id`) hold no error text. A `tracing` event logged inside a span, though, is exported
  as a span event with its fields, and walle's own crates log sink and source errors that way
  (`error = %e` inside `walle.deliver`, `walle.source.batch`, `http.request`). Those texts can
  quote an interpolated value that the log line would have masked. Send traces only to a
  collector you trust with that, or keep `telemetry.traces.sample_ratio` at 0.

## Distributed mode

See [Scaling out](/walle/concepts/scaling/).

- **One source is one walsender.** More processes do not make one source's ingest faster, and
  every change is still written to the one system DB: its write rate is the ceiling.
- **Parallelism per pipeline is `log.partitions`.** Workers beyond it stand by. The partition
  count cannot be changed once the log exists, so choose it with headroom.
- **A stale duplicate can arrive under `at_least_once` in distributed mode.** If a
  worker freezes or is cut off for longer than `lease_ttl - safety_margin` while it is writing a
  delivery, another worker takes over its partitions and redelivers from the last committed
  offset. When the frozen worker resumes, it can finish the delivery it had started. The receiver
  then gets a stale copy of changes it has already received, after newer changes of the same keys.
  walle commits and parks nothing after losing a partition, so the late copy is always a
  duplicate: no change is lost or invented. But a receiver that applies deliveries in arrival
  order can be left holding the older version of a key until that key changes again, or for good
  if it never does. walle aborts a webhook request when it notices the loss before the request
  is complete, and checks the lease before each Kafka or NATS produce and each SQS, SNS or Redis request; it cannot recall bytes
  already handed to the HTTP stack or the client's buffers. A receiver that must keep exact
  per-key order rejects stale deliveries by `walle-epoch` per (`walle-pipeline`,
  `walle-partition`), or applies a change only if its `(offset, output_index)` is greater than
  the last one applied for its (`walle-pipeline`, source, namespace, table, key), compared
  lexicographically, an absent `output_index` being 0 (see
  [Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries)).
  Single mode and `exactly_once` are not affected by this case.
- **Failover costs up to a `lease_ttl` after a crash** (`lease_ttl + renew_interval`, 12 s with the
  defaults). A stalled or cut-off reader leader whose walsender still holds the slot is waited out
  for `wal_sender_timeout` (60 s by default) with `sources[].takeover_terminate: false`.
- **`takeover_terminate` (on by default) ends a backend on the source.** It is the only action walle
  takes on a source besides reading it: `pg_terminate_backend` on the walsender that holds the
  slot, after the new leader has held the lease for `lease_ttl` and found the same backend still
  there.
- **Backfills have no process of their own.** They run in the process that leads their source; a
  `--roles=backfiller` process adds nothing. A failover resumes them from their stored progress,
  and chunks in flight are redone.
- **Fatal errors and panics halt a partition or a source** instead of ending the process (retry
  after 30 s, backing off to 5 minutes). It stays held and reported in metrics, the API and the web UI, so
  alert on `walle.cluster.partition.halted`; a process restart policy does not see it.
- **Readers do not rebalance.** A live leader keeps its sources; sources are divided only when
  first acquired, so after a rolling update one process may lead every source.
- **`/readyz` is not leadership.** A standby reader is ready. Use `role_state`,
  `walle cluster status` or `GET /api/v1/cluster` to see who leads.
- **The system DB must run at READ COMMITTED**, its default. Under a stricter level a race between
  an old and a new holder surfaces as a serialization error: safe, but noisy.
- **Connections add up.** Each process opens its pools plus 3 in distributed mode; see
  [Tuning](/walle/operations/tuning/#system-db-connections).
- **The config is per process, and drift is reported, not blocked.** Processes of one pipeline
  with different configs run side by side.
- **A crashed single-mode process delays a distributed start** until its heartbeat is stale
  (about 30 s). Every process on one system DB must use the same mode.
- **Not tested:** network partitions made by a proxy between a member and the system DB (a stalled
  process, `SIGSTOP`, is tested), a source primary failover (failover slots), and scale-out
  throughput on a quiet host: a measurement was started and deferred.

## Single-container mode

See [Single-container mode](/walle/deployment/single-container/).

- **One process per SQLite file.** Distributed mode, `walle cluster` and roles split across
  processes need a Postgres system DB. A second `walle run` on the same file is refused.
- **Local or block storage only.** SQLite's WAL mode is not safe on network filesystems (NFS, SMB,
  CSI drivers that are network filesystems underneath).
- **No data migration between backends.** Moving to Postgres means a new, empty system DB; the
  source's slot carries over when you keep it and the source `id`.
- **Online backups trail the slot.** A copy taken while walle runs can miss changes the slot has
  already released; stop walle for a backup you intend to restore.
- **A backup is restorable only until walle runs again.** Once any walle has run on the source
  after the backup, the slot has moved past it: restoring loses or skips the changes since. Roll
  forward instead (see
  [Restoring](/walle/deployment/single-container/#restoring)).
- **A new system DB takes `initial_snapshot` again.** Moving to Postgres starts an empty system
  DB, so a source or pipeline with `initial_snapshot: true` copies every published table again.
- **The durability settings are fixed.** There is no option to trade `synchronous = FULL` for
  speed.

## The internal log

See [Internal log](/walle/concepts/internal-log/).

- **The partition count is fixed per log; there is no repartitioning.** Every source's namespace
  has `log.partitions` partitions, the count the log was created with; a start with another count
  fails. Changing it would move keys between partitions and break per-key order, so it is not
  supported, for an existing namespace or a new source's.
- **No downgrade across migration `0017`** (log namespaces). An older binary refuses to start on
  the migrated system DB, and one that is somehow still running cannot append (a trigger refuses
  writes to the frozen shared range). The way back is restoring the system DB backup taken before
  the upgrade; see [Upgrades](/walle/operations/upgrades/#log-namespaces-migration-0017).
- **The shared range is read by every pipeline once.** After the upgrade a pipeline reads what it
  had not delivered of the entries written before `0017`, other sources' included, as before the
  upgrade. The read amplification ends when it reaches its namespace.
- **Namespaces are never dropped.** A removed source's namespace keeps its slot and rows. Once
  its groups are forgotten it is a namespace no pipeline reads: under `discard: old` the janitor
  trims it to `log.backlog`, under `block` what it holds (at most `log.backlog`) stays until the
  source comes back with a pipeline. Its `walle.log.blocked` series stays at 0.

## Log retention and backlog limits

See [Retention and backlog limits](/walle/concepts/retention/).

- **A discard counts entries before the pipeline's filters**, and in the shared range every
  source's entries, so a limit and a `skipped` range overstate what the pipeline would have
  delivered.
- **The shared remainder never triggers `block`** but counts towards the other limits: a pipeline
  far behind at the upgrade drains it without holding its source, and under `discard: old` it can
  be cut and recorded like any backlog.
- **Retention waits for the slowest group of each source.** `keep` trims only the leading run of batches older
  than it, so one young batch early in a partition holds back the older ones behind it. A paused
  pipeline, and an orphan until `log.orphan_grace` passes, hold retention; an orphan never blocks,
  so under `block` the log grows past the limits until it is forgotten.
- **`walle.log_discards` is never pruned.** Under sustained `discard: old` it grows by about one
  row per partition per janitor tick (the `floor_raised` ranges) plus the workers' `skipped`
  rows, and a pipeline's `discarded` total in the status is summed from its `skipped` rows on
  every read.
- **Retention costs WAL**: about 15 to 19 % more than the appends alone on the system DB in a
  measurement. It matters most when the system DB shares a cluster with a source.
- **The 2 % telemetry gate and the retention benchmark are inconclusive** on a loaded host; a
  quiet machine or CI runner is needed to settle them.

## Replays

See [Replay](/walle/operations/replay/).

- **Only what is still in the log can be replayed**, and with the default `log.retention.keep: 0s` that
  is almost nothing. A partition that a version without migration `0021` (SQLite: `0009`) had trimmed can
  refuse a time range from before the upgrade of which nothing was deleted, because that version kept no
  record ([details](/walle/operations/replay/#when-part-of-it-is-already-deleted)).
- **There is no order between a replay and live delivery.** A consumer can get an old change of a key
  after a newer one. Pausing the pipeline does not help, because it pauses its replays too.
- **The pipeline's `route` wins over a replay target's address.** A route that sets the topic, subject,
  stream, queue or topic ARN sends replayed changes there, not to the target's own. walle warns, but
  cannot see a route that a Python function sets.
- **A consumer that applies state must be prepared**: it has to skip older offsets, have the offsets of
  the affected keys reset, and get a replay up to now.
- **A replay uses the current config**, and enrichment reads the database as it is now. The original
  output of a change is not stored.
- **Not every key type can be selected**: floats, JSON, arrays, `numeric` without a scale, `char` without
  a length and others are refused. Keys of enums, domains and extension types must be spelled as
  Postgres prints them, and another spelling matches nothing.
- **Changes logged before a key column changed its type or scale** do not match a key.
- **A failed or cancelled replay can have delivered up to one batch per partition past its cursor.** It
  is not in the count.
- **An `at_most_once` replay ends at the first failed delivery**, even in a short outage. Its status
  counts the changes it lost on every partition as `undelivered`, except those of a process that was
  killed: then only counts that add up to less than the entries of the ranges show it.
- **After cancelling an `exactly_once` replay to Kafka**, `read_committed` consumers of the topic usually
  go on within seconds. If the broker throttles walle's producer it can take up to
  `transactions.timeout_ms`.
- **With a SQLite system DB, a second walle process that is stopped or frozen while it writes**, such as a
  `walle replay start` suspended with Ctrl-Z, holds the only writer. Live delivery waits until that
  process goes on or is killed.
- **A Python call that never returns** makes a replay wait instead of failing it.
- **The sink position of an ended `exactly_once` replay stays at the broker** until the broker's own
  retention removes it.
- **Ended replays are never deleted** from `walle.replays`, and the lists are not paged.

## Postgres sources

See [Postgres](/walle/sources/postgres/).

- **Adding a table to the publication needs a restart.** Changes to a table added while walle runs
  are lost until walle restarts; restart walle before writing to the new table.
- **A publication must not include walle's own tables** (schemas `walle` and `etl`); walle refuses
  to start if it does, e.g. `FOR ALL TABLES` when the system DB is the source DB.
- **Identical rows of a table without a unique key are one key.** Under `REPLICA IDENTITY FULL`
  without a primary key, a change keys by the whole row, so a delete (or update) of one of several
  identical rows reaches a sink keyed by the row as a change of that whole key: the sink cannot
  tell the copies apart. This predates backfills (which refuse such tables); give the table a
  unique key if the copies matter.
- **TRUNCATE is not ordered with row changes on other partitions.** Order holds per primary key;
  a TRUNCATE has no key, lands in one partition for its table, and may arrive before or after
  earlier row changes of that table that live in other partitions.
- **A primary-key-changing UPDATE loses the old key.** The change carries the new key only (the
  old row is in `before` only under `REPLICA IDENTITY FULL`) and is ordered with the new key's
  changes, so a receiver keyed on the primary key does not see the old key go away.
- **A source whose positions go backwards loses changes silently.** The log drops replayed
  changes by source position: per reader and partition it remembers the last position appended
  and skips any change at or below it. After a point-in-time restore or a standby promotion of
  the source, or with the source id repointed at another cluster, new changes can sit below that
  position and are all skipped. walle logs a warning (`append skipped changes ... as replayed`, at
  most once a minute per reader and partition) with the stored position and the first skipped
  one; a few skips right after a restart are normal, a steady stream is not. To start over from
  the source's new positions, stop walle and run
  `DELETE FROM walle.writer_positions WHERE writer = 'reader:<source_id>';` in the system DB.

### DDL on a published table

At every start the reader decodes each table with the union of its current columns and every
schema version that changes still unacknowledged on the slot were written with, so changes from
before a `DROP COLUMN` or `RENAME COLUMN` keep their old columns. When the slot has nothing
pending (its `confirmed_flush_lsn` has reached the current WAL position) the union is the current
columns alone. "Pending" counts any WAL after the slot's confirmed position, including the DDL's
own, so DDL run while walle is stopped always leaves something pending.

- Adding or renaming a column while walle runs restarts the reader inside the process (a few
  seconds of added latency); a second such restart within 60 s exits walle instead, for its
  restart policy. Nothing is lost when one DDL statement separates the pending changes from the
  current catalog; several can stop the reader (next item).
- **Several DDL statements on one table inside one unacknowledged window can stop the reader
  permanently.** The union knows only the column sets the reader has decoded (registered) and
  the current catalog. When pending changes carry a column name in neither, the reader stops
  with an error naming the unknown columns. Examples: a column added, written to and dropped
  again before the reader decodes those writes; a rename chain `a` → `b` → `c` with writes in
  between; the swap `ADD a_new; RENAME a TO a_old; RENAME a_new TO a; DROP a_old`. Neither a
  restart nor `walle schemas forget` helps. The only remedy is to drop the replication slot
  named in the error and start over, which loses the changes still in the slot. To avoid it,
  run multi-statement DDL with walle caught up and writes to the table stopped, or let the
  reader catch up between statements. (A schema change and its revert, A → B → A, is handled:
  the registry records the latest sighting of each column set.)
- After a column's type changes, its values decode as `text` (pre-change and new ones alike)
  for as long as a schema version with the old type can still replay at a reader start; the
  first start after that uses the new type again. Changing a type while walle runs does not
  restart the reader: values decode with the type seeded at its start until the next start.
- A type change and its revert (e.g. `int4` → `int8` → `int4`) while older changes are still
  pending can crash-loop the reader: the version seen while the column was `int8` is
  registered as `text` by the fallback, which records no type, so the reader seeds the column
  as `int4` again and pending values written as `int8` that overflow `int4` fail to decode at
  every start. The remedy is again to drop the slot and start over.
- A column dropped and re-added under the same name is refused at a reader start while
  anything is pending: the reader stops with an error naming the table and column. Make such
  DDL with the procedure under
  [Forgetting a table's schema history](/walle/sources/postgres/#forgetting-a-tables-schema-history).
  Done while walle runs (also a rename swap inside one transaction) it is **not detected**: etl
  matches columns by name, so values decode in the column order seeded at the reader's start,
  possibly into the wrong columns, until the next start. etl logs the WARN "relation message does
  not match the stored table schema" when that happens; watch for it.

## Backfills

- _A unique key is required._ A backfill reads in the table's primary key, its replica identity
  index, or a key declared with `--key`. A declared key must be the columns, in order, of a unique
  btree index that is valid, not partial, not on expressions and not deferrable, over `NOT NULL`
  columns (a `UNIQUE` constraint's index qualifies); a nullable column, a partial index or a
  column list in another order is refused. A table with none of these cannot be backfilled; its backfill fails, naming `--key`
  and `REPLICA IDENTITY USING INDEX`. That includes a `REPLICA IDENTITY FULL` table without a unique key: its rows have
  no key but the whole row, so identical rows would share one and a change to one copy would drop the others from a
  chunk. The initial snapshot ends such a table's backfill `failed` the same way.
  See [Tables without a primary key](/walle/operations/backfills/#tables-without-a-primary-key).
- _Tables whose changes carry no key cannot be backfilled._ With `REPLICA IDENTITY NOTHING`,
  `REPLICA IDENTITY DEFAULT` without a primary key, or `REPLICA IDENTITY USING INDEX` on a dropped
  index, the backfill fails at once, even with a primary key or a declared key, and the message
  names `ALTER TABLE ... REPLICA IDENTITY USING INDEX <index>` or `REPLICA IDENTITY FULL`. Their
  changes would share one empty key, so concurrent changes would evict whole chunks. Before this
  check, a primary-key table with `REPLICA IDENTITY NOTHING` could lose backfilled rows that way.
- _A publication column list must keep the replica identity._ Postgres 15+ accepts a column list
  without the replica identity's columns on a publication that publishes only inserts. A backfill
  of such a table fails at once (so does its `initial_snapshot` backfill), naming the columns left out: its
  changes would key by the identity columns that remain (none, or not unique), and one insert
  would evict every chunk row sharing them. Under `REPLICA IDENTITY FULL` the list must keep the
  backfill's key. Add the columns to the column list or change `REPLICA IDENTITY`; walle never
  alters the source.
- _`read` is a state, not an event._ A backfilled row has `op: read` and `origin.kind:
backfill`: the row as the chunk's snapshot saw it, with no `before` and no `txn`. It may
  repeat a state the stream already delivered, so a sink should upsert it rather than treat
  it as an insert.
- _Duplicates after a redo._ Delivery is at-least-once: when a chunk is redone (the reader
  restarted, the chunk was abandoned or its append failed) its rows are sent again from the
  last durable cursor, carrying the same state or a newer one.
- _Unchanged TOAST values._ As for streaming, an update that leaves a TOASTed column unchanged
  carries NULL for it (and leaves it out of `changed`), except under `REPLICA IDENTITY FULL`, where
  etl fills it from the old row. A sink that replaces whole rows
  overwrites the value a backfill copied; merge by `changed` instead.
- _A given-up key lacks its unchanged TOAST columns._ A row whose key changed in the stream
  while its chunk waited is dropped from the chunk (`evicted`). If the change was an update that
  left a TOASTed column unchanged (so it carried NULL for it), the backfill reads the key again in
  a follow-up chunk, up to three attempts in all (see
  [follow-ups](/walle/operations/backfills/#unchanged-toast-columns-and-follow-ups)). A key that
  such updates keep evicting is then given up, as are keys over 50,000 waiting at once: the sink
  never receives that column's value from the backfill, only from a later update that changes it.
  The backfill still ends `completed`. Watch `walle.backfill.followups{outcome="gave_up"}`, the
  WARN log (the backfill and how many keys, not the keys) and `walle backfill status` (the count
  and the last 100 keys), and start another backfill of those keys (a `--filter` on the key) when
  the sink needs them whole.
- _A follow-up can miss a key whose keyset key changed._ Follow-ups are keyed by the key the
  backfill reads in, while eviction is by the change key (the replica identity). With a declared
  `--key`, or a `REPLICA IDENTITY USING INDEX` other than the key the backfill reads in, a partial
  update that also changes the keyset key's columns makes the follow-up find no row at the old
  keyset key: the key is settled as `absent`, and its unchanged TOAST columns are not read again.
- _A key index with another collation can skip rows._ Keyset paging compares key values in the
  key index's collation. A replica identity or declared index whose collation differs from a
  nondeterministic collation of its column (an operator's choice, and rare) can make the backfill
  skip rows. Use an index in the column's own collation.
- _Idle sources._ A chunk waits until the stream has passed its snapshot. On a source without
  traffic that takes about 0.2 s per chunk, but a chunk read right after a WAL segment switch
  (`pg_switch_wal()`) waits for the background writer's next record, up to about 15 s (see
  [Idle sources](/walle/operations/backfills/#idle-sources)). Lowering `wal_sender_timeout` does
  not shorten it.
- _Long-running transactions stall backfills._ A transaction that was already running when
  the reader's backfills became active makes every chunk whose snapshot it is still in abandon
  itself (`walle.backfill.chunks{outcome="abandoned",reason="history_gap"}`) and retry, with a
  backoff doubling to 30 s, until it ends. Transaction ids are cluster-wide, so this includes
  transactions in other databases of the source's cluster (and walle's own, normally short,
  when the system DB shares it). The same holds for prepared (two-phase) transactions and for
  sessions left idle in a transaction that holds an xid, anywhere in the cluster: until they are
  committed, rolled back or ended, chunks keep abandoning. Watch
  `walle.backfill.chunks{outcome="abandoned",reason="history_gap"}` growing while
  `walle.backfill.rows` stands still, and look for them in `pg_prepared_xacts` and in
  `pg_stat_activity` (`state = 'idle in transaction'`, `backend_xid` set).
- _Key ranges come from statistics._ `parallelism` above 1 splits a table by the histogram in
  `pg_stats`; a table never analyzed is read in one range, and stale statistics give unbalanced
  ranges (never a missed or repeated row). The ranges of a table decode in one task, so the speedup
  is bounded by the source and the reader's CPU, not only by `parallelism`. A partitioned table
  published through its root is read in one range. See
  [Key ranges](/walle/operations/backfills/#key-ranges).
- _Throttling needs `pg_monitor` for some signals._ `active_backends`, `query_age` and
  `replay_lag` read other roles' sessions and the standbys, so without `pg_monitor` they are
  unavailable (a WARN names them once). Slot lag, lock waiters and the log backlog work with the
  replication role alone. The throttle reduces load; it cannot guarantee a latency. See
  [Throttling](/walle/operations/backfills/#throttling).
- _Yielding to DDL cancels only walle's own read._ A session waiting on a lock held by something
  else, such as a long application transaction, is not helped. Where the server rejects
  `client_connection_check_interval`, a yielded read ends only at its next write or at its
  `statement_timeout`.
- _Chunk reads that wait pin the history._ While parallel chunk reads wait for the stream, walle
  keeps the xids it needs to place them. A WARN (once a minute) names the holder when that history
  reaches its cap: a long-running source transaction, or chunk reads in flight.
- _Only the source's reader copies._ Backfills run in the process that has the `reader` role
  for their source; `walle backfill start` only records the request. Without a running reader
  a backfill stays pending.
- _Upgrade workers first._ Workers older than backfills cannot decode the `op: read` rows a
  backfill writes into the log. When readers and workers run as separate processes, upgrade
  every worker before any reader, or at least before starting a backfill or enabling
  `initial_snapshot`.
- _The initial snapshot fails tables without a primary key or replica identity index._ It
  cannot know which unique key to declare, so their backfills (and those of tables whose changes
  carry no key, or whose publication column list leaves out their replica identity) end `failed`
  with the reason, and copy nothing. Copy them with `walle backfill start --key`.
- _One row is read whole._ A chunk stops after the row that reaches `backfill.chunk_bytes`, so a
  single row larger than that (a value of hundreds of megabytes) is still held in memory whole,
  several times while it is encoded for the log.
- _Initial snapshot twice._ `initial_snapshot: true` on a source and on one of its pipelines
  copies every table twice to that pipeline (two backfills).
- _The initial snapshot is taken once, even if empty._ Starting with the flag while the
  publication holds no table records the flag as done: tables published later are not copied.
  Use `walle backfill start` for them.

## Filtering and routing

See [Filtering and routing](/walle/concepts/routing/).

- Table names containing a `.` cannot be matched by `tables` globs (the `.` separates schema
  and table).
- Expressions are not type-checked at startup (a wrong result type or a missing column is found
  when a change reaches it, and goes through `on_transform_error`).
- A route that depends on row values can send one key's changes to different targets, and their
  order across targets is not kept.
- A webhook batch that routes to several paths is posted as several requests; if one fails, the
  batch is retried and the requests before it can be delivered again.

## Transforms and enrichment

See [Transforms](/walle/concepts/transforms/), [Enrichment](/walle/concepts/enrichment/) and
[Python transforms](/walle/concepts/python/).

- A misspelled name in a column rule's `exclude` delivers the column it was meant to hide.
- Enrichment reads the row at delivery time, so a redelivery can carry newer data (see
  [Point in time](/walle/concepts/enrichment/#point-in-time)).

## Kafka sink

See [Kafka](/walle/sinks/kafka/).

- Under `exactly_once`, sink outages block a partition instead of being parked per key (see
  [Exactly once](/walle/sinks/kafka/#exactly-once)).
- _A hot key costs round trips:_ one key's changes in a call are sent one at a time, each
  waiting up to `linger_ms` (not under `exactly_once`).
- No AWS MSK IAM and no GSSAPI (Kerberos) authentication.
- A change whose rendered topic name breaks Kafka's rule goes to the dead-letter queue.
- Values are JSON only (no Avro, Protobuf or schema registry), and keys are walle's opaque
  binary encoding.

## NATS sink

See [NATS](/walle/sinks/nats/).

- _walle never creates a stream._ Create it first (the compose demo does, with the `nats` CLI).
  Until a stream binds the subject, publishes fail as retryable and are parked.
- _Under `exactly_once`, losing the marker to stream retention_ (`max_age`, `max_msgs`,
  `max_bytes` with `discard: old`, or a purge) makes the next open report no commit, and the
  changes of at most one batch can be stored twice.
- _A publish permission violation is retryable_, not fatal: the server's reply cannot be tied to
  one change, so walle retries the batch and logs the server's error.
- _A hot key costs round trips:_ one key's changes in a batch are published one at a time.
- _`at_most_once` can still reorder._ A publish whose ack timed out may be sent by the client
  after a reconnect and land behind a later change of its key.
- _No core-NATS fire-and-forget mode_, no `ws://` or `wss://` servers, and no escaping of
  illegal names in subjects (a CEL `route.subject` can encode them).

## SQS and SNS sinks

See [SQS](/walle/sinks/sqs/) and [SNS](/walle/sinks/sns/).

- _No `exactly_once`._ SQS and SNS have no transactions; a FIFO queue or topic drops a repeated
  `MessageDeduplicationId` for 5 minutes (a fixed window), and past it a redelivered change is
  stored again.
- _Standard queues and topics do not keep order_, not even for one key, and can deliver a message
  twice. Use a FIFO queue or topic for per-key order.
- _No S3 offload for large messages._ A change over `max_message_bytes` (at most 1 MiB for SQS and
  256 KiB for SNS) goes to the dead-letter queue. A topic whose maximum was raised above 256 KiB is
  still capped at 256 KiB.
- _A hot key costs round trips:_ one key's changes in a batch are sent one request at a time, one round trip per change.
- _walle never creates a queue, a topic or a subscription._ A missing queue or topic is a
  retryable failure that parks changes until it exists.
- _The attribute set is capped at 10_, of which walle uses up to eight; a route that adds more than
  the rest is a fatal delivery error for that change.
- _One sink sends to one region._ A routed queue URL or topic ARN in another region is a fatal
  error for that change, and a configured `region` that differs from the target's refuses to start.
- _Emulators and STS._ `endpoint_url` never applies to STS or the credential providers: with an
  emulator and `assume_role`, set `AWS_ENDPOINT_URL_STS`. walle's tests use moto, which never
  returns a per-entry failure; the per-entry mapping is tested against scripted responses, and
  no test calls AWS.

## Redis sink

See [Redis Streams](/walle/sinks/redis/).

- _No `exactly_once`_, and no idempotent `XADD`: any redelivery of an entry already written
  (an unknown outcome, a short `WAITAOF`, a lease loss) is a second entry. Dedup on `walle-idempotency-key`.
- _Durability needs `wait_aof`._ Without it, an acknowledged entry can be lost when the primary
  crashes or fails over, and `wait_aof` is off by default (it fails without AOF). A
  `maxmemory-policy` that evicts keys drops streams silently.
- _`max_len` trims data consumers have not read_; with none set, streams grow without a bound.
- _No Sentinel._ Standalone and Cluster only. Only a single-node cluster is part of walle's tests.
- _Cluster slot migration is noisy._ Client retries and redirects are off, so `MOVED`, `ASK` and
  `TRYAGAIN` surface as retryable and the changes are redelivered; expect some retry noise during
  a reshard or failover.
- _A hot key costs round trips:_ one key's changes in a batch go in one pipeline each.
- _`tls.ca_file` replaces the system root store_ (it is not added to it).

## Management API

- _The config is per instance._ Each process serves the API from its own YAML: tokens, roles
  and limits can differ between instances, and nothing reconciles them.
  [`GET /api/v1/instances`](/walle/reference/api/#tag/status/GET/api/v1/instances) shows each instance's
  config digest and whether it matches, so drift is visible, not prevented. Config changes need a
  restart (no config CRUD yet).
- _Rate limits and tail limits are per process_, so N instances allow N times the rate and N
  times `max_streams`.
- _No tail resume._ A live tail starts at the log's end and ignores `Last-Event-ID`; a client that
  reconnects misses what was written meanwhile, and `dropped` in `event: lagged` is an upper
  bound, not an exact count.
- _Pause needs every worker upgraded._ Workers older than the API ignore pauses and keep
  delivering; upgrade all of them before relying on pause.
- _A long pause grows the system DB_ up to the pipeline's `backlog` limits; with every limit `null`
  nothing bounds it.

## Web UI and OIDC sign-in

- _No back-channel logout._ Signing out at the identity provider does not end walle's session;
  it ends at the idle timeout (1 h), the maximum age (12 h) or on sign-out in walle.
- _No refresh tokens._ A session is never extended past `api.session.max_age`, and walle does
  not ask the provider again whether the user is still allowed: a group change at the provider
  applies at the next sign-in.
- _Root only._ The UI must be served at the root of a host, not under a sub-path.
- _One session key, no key ring._ Changing `api.session.key` signs everyone out, and every
  instance behind one URL must share the key.
- _A replayed sign-in flow cookie is stopped only by the provider's single-use authorization
  code._ walle keeps no memory of used flows.
- _The ID token sits in the session row_ (`walle.sessions`, for the logout hint) _and in the
  provider's logout URL_ as `id_token_hint`, which can reach the provider's access logs. Treat
  the system DB and those logs as holding session-grade secrets.
