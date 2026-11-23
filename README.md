# walle

Open-source, horizontally scalable change data capture: Postgres → durable internal log → workers → sinks.
Built in Rust on top of [supabase/etl](https://github.com/supabase/etl).

Status: early scaffold. Design record: [HANDOFF.md](HANDOFF.md).

## Running

`walle --roles=all --config walle.yaml` runs reader, log, worker and sink in one process; see
`examples/walle.yaml`. String values in the config may use `${ENV_VAR}`.

Source and system DB URLs accept only the `sslmode` (`disable`, `prefer`, `require`, `verify-ca`,
`verify-full`) and `sslrootcert` query parameters. With `require` or a `verify-*` mode,
`sslrootcert` (a PEM file) is mandatory: the replication connection verifies the server against
those roots, hostname included. `prefer` streams without TLS.

### Delivery and failure handling

Per pipeline, `sink.delivery` and an optional `on_failure` block:

```yaml
pipelines:
  - id: users-to-hook
    source: main
    sink: { kind: webhook, delivery: at_least_once, config: { url: http://localhost:9000/hook } }
    on_failure:                       # all optional; the values shown are the defaults
      retry: { initial: 1s, max: 10m, max_attempts: null }
      exhausted: block
      limits: { max_messages: 100000, max_bytes: 256MiB, max_age: null }
      discard: block
```

- `sink.delivery`: `at_least_once` (default) or `at_most_once`. `exactly_once` is rejected: no
  sink supports it yet. Under `at_most_once` a failed change is dropped (tombstoned), never
  retried; with a sink that takes a batch all or nothing (the webhook sink), any failure drops the
  whole batch.
- `retry`: a failed change is parked and retried with exponential backoff from `initial` up to
  `max` (about 15 % jitter). After `max_attempts` delivery attempts it goes dead; `null` or
  omitted retries forever. Later changes of the same key wait behind a parked change, so order
  per key holds.
- `exhausted`: `block` (default) keeps a dead change blocking its key until an operator retries
  or removes it; `skip` lets later changes of the key flow past it.
- `limits`: bounds on the pipeline's parked changes. `max_age` applies to dead changes only and
  deletes them once they have been dead that long (counted from when they went dead, not from
  when they were parked); omitted or `null` means they never expire.
- `discard`: what happens when a limit is reached. `block` (default) stops advancing the
  partition until there is room (backpressure); `old` deletes the pipeline's oldest parked
  changes to make room. Every deleted change leaves a tombstone (no payload) in `walle.discarded`.
  Under `block`, one batch whose failures alone exceed a limit is parked only once the
  pipeline's parked store is empty; until then its partition waits.
- A dead change under `exhausted: block` keeps collecting its key's later changes behind it. A
  busy key can so fill the limits by itself and, under `discard: block`, hold back the whole
  pipeline: watch `walle dlq list --status dead`.
- Durations take `500ms`, `1s`, `10m`, `7d`; sizes take plain bytes or `64KiB`, `256MiB`.
  `max >= initial > 0`, `max_attempts >= 1`, `max_messages >= 1` and `max_bytes >= 1KiB` are
  checked at startup.

### Operating the dead-letter queue

`walle dlq` inspects and acts on a pipeline's parked changes (`retrying` and `dead`) straight in
the system DB, so it works whether or not walle is running. Every command takes the pipeline id and
the config file (default `walle.yaml`, for `system_db` and the pipeline's settings):

```sh
# Show parked changes, oldest first (50 by default; --limit for more): id, partition, offset,
# key (hex), status, attempts, next attempt, last error.
walle dlq list --pipeline users-to-hook --config walle.yaml
walle dlq list --pipeline users-to-hook --status dead --partition 3 --limit 20
walle dlq list --pipeline users-to-hook --json        # one JSON array, with each full change

# Retry now: attempts reset, due immediately.
walle dlq retry --pipeline users-to-hook --id 12 --id 15
walle dlq retry --pipeline users-to-hook --all-dead

# Give up on changes; each leaves a tombstone (no payload) in walle.discarded.
walle dlq skip --pipeline users-to-hook --id 12                 # reason skipped_by_operator
walle dlq discard --pipeline users-to-hook --id 12 --id 15      # reason discarded_by_operator
walle dlq discard --pipeline users-to-hook --all-dead
walle dlq discard --pipeline users-to-hook --all --yes          # retrying entries too; needs --yes

# What left the pipeline undelivered, most recent first (50 by default).
walle dlq tombstones --pipeline users-to-hook --limit 20 --json
```

Each tombstone records why its change left the pipeline undelivered:

| reason | meaning |
|---|---|
| `discarded_old` | purged to make room under `discard: old` |
| `expired` | dead for longer than `limits.max_age` |
| `at_most_once_failed` | delivery failed under `sink.delivery: at_most_once` (never retried) |
| `skipped_by_operator` | removed with `walle dlq skip` |
| `discarded_by_operator` | removed with `walle dlq discard` |

`walle dlq retry` makes changes due at the CLI host's clock; if that host's clock runs ahead of
the walle host's, the retry starts that much later.

With `exhausted: block`, a dead change keeps blocking its key until it is retried or removed. With
`exhausted: skip`, retrying a dead change delivers it after later changes of the same key, and
`walle dlq retry` prints a warning saying so. Commands exit non-zero on any error (unknown
pipeline, unreachable system DB); with `--json`, only the JSON goes to stdout, logs go to stderr.

### Forgetting a table's schema history

`walle schemas forget` drops one table's registered schema versions from the history the reader
seeds from, so its next start decodes the table with its current columns only (the versions still
resolve for changes already in walle's log, and their numbers are never reused). It is the escape
for one case: a column dropped and re-added under the same name, which the reader refuses while
changes from before the drop are unacknowledged. To make such DDL without decoding anything into
the wrong columns:

1. With walle running and caught up, stop writes to the table.
2. Stop walle.
3. Run the DDL.
4. Run `walle schemas forget --source pg --table public.items --config walle.yaml`.
5. Start walle.

If the reader already refused to start, forgetting lets it start, but the table's changes written
before the DDL and still unacknowledged on the slot then decode with the current columns, possibly
into the wrong ones.

`forget` is **not** an escape when the reader stops because it cannot reconstruct a column set
(several DDL statements in one unacknowledged window, see
[Known limitations](#known-limitations-spike)): it only removes column sets the reader still needs.

## Observability

Telemetry is off unless the config has a `telemetry:` section: no exporter, no listener, no
traces. It never blocks or fails delivery; exporter errors are logged, never propagated, and an
unreachable collector does not delay startup.

```yaml
telemetry:
  service_name: walle                     # resource attribute; default "walle"
  otlp:                                   # omitted: no OTLP export
    endpoint: http://localhost:4317       # http:// or https://; with protocol http, the collector base URL
    protocol: grpc                        # grpc (default) | http (protobuf)
    export_interval: 10s                  # metrics push period
  traces:
    sample_ratio: 0.0                     # fraction of source batches traced, 0..1; above 0 needs otlp
  prometheus:
    listen: 127.0.0.1:9464                # GET /metrics; omitted: no endpoint
  sample_interval: 5s                     # period of the gauge sampler
```

The gauge sampler reads log lag, parked usage and replication slot statistics every
`sample_interval`. It opens its own read-only connection to each source (queries on `pg_catalog`
only; nothing is created in the source) and reconnects on error; a failing sample is logged at
most once a minute per subject and never stops walle.

### Metrics

Durations are in seconds (`s`), sizes in bytes (`By`). Latency histograms use the boundaries
0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.06, 0.075, 0.09, 0.1,
0.125, 0.15, 0.175, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1, 2.5, 5, 10, 30. These boundaries changed
from earlier releases (they are finer between 5 ms and 300 ms), so bucket series recorded before
the change do not line up with the new ones.
The Prometheus names replace dots with underscores and add `_total` to counters and the unit to
the name (`walle_deliveries_total`, `walle_delivery_latency_seconds_bucket`).

| Metric | Type, unit | Attributes |
|---|---|---|
| `walle.source.changes` | counter | `source` |
| `walle.source.batch.events` | histogram (events per etl batch; boundaries 1, 10, 100, 1k, 10k, 100k) | `source` |
| `walle.source.batch.duration` | histogram, `s` (receipt until the batch is durable in the log: convert, register schemas, emit, including any wait behind earlier in-flight batches) | `source` |
| `walle.source.batch.fill` | histogram, `s` (per destination batch: newest minus oldest `txn.commit_ts`) | `source` |
| `walle.source.receive.latency` | histogram, `s` (source commit time to the reader receiving it) | `source` |
| `walle.source.slot.lag` | gauge, `By` (current WAL position minus the slot's confirmed flush) | `source` |
| `walle.source.slot.lag.time` | gauge, `s` (`pg_stat_replication.flush_lag`) | `source` |
| `walle.source.slot.safe_wal_size` | gauge, `By` | `source` |
| `walle.source.slot.wal_status` | gauge (1 for the slot's current status, 0 for the others) | `source`, `status` (`reserved`, `extended`, `unreserved`, `lost`) |
| `walle.source.restarts` | counter (in-process reader restarts) | `source`, `reason` (`schema_change`) |
| `walle.schema.registrations` | counter (table schema versions registered) | `source`, `table` |
| `walle.log.append.duration` | histogram, `s` | `outcome` (`ok`, `error`) |
| `walle.log.append.phase.duration` | histogram, `s` (time inside one Postgres log append; `acquire` is the pool wait, `fence` the epoch statement including any lock wait, `head` the head lock and dedupe read, `encode` replay filtering and payload encoding, `write` the head update, batch insert and positions upsert, `commit` the commit including the WAL flush; the wakeup NOTIFY is sent after the commit by a separate connection and is not part of the append) | `phase` (`acquire`, `fence`, `head`, `encode`, `write`, `commit`) |
| `walle.log.visible.latency` | histogram, `s` (from an append returning `Ok` to the first `read` in this process that returns its last offset; recorded only when the reader and worker share a process. Appends wake same-process workers directly at commit, just before they return, so a read that wins that race is recorded at the next read past it instead, which overstates that sample) | none |
| `walle.log.append.changes` | counter | none |
| `walle.log.commit.duration` | histogram, `s` | `outcome` (`ok`, `error`) |
| `walle.log.lag` | gauge (changes: log end minus committed offset; a group that never committed lags by the whole partition) | `group` (the pipeline id), `partition` |
| `walle.worker.read.latency` | histogram, `s` (source commit time to read from the log) | `pipeline` |
| `walle.worker.phase.duration` | histogram, `s` (time per worker tick phase; `wait` is the idle `wait_for`; while a worker knows its partition has nothing parked it skips the `due` and `blocked_keys` probes and records no `retry` or `blocked` sample for that tick; `retry` then covers the once-per-second `any_parked` check and the due query) | `pipeline`, `phase` (`expire`, `retry`, `read`, `blocked`, `resolve`, `deliver`, `park`, `commit`, `wait`) |
| `walle.delivery.latency` | histogram, `s` (source commit time to sink acknowledgement) | `pipeline`, `sink` |
| `walle.delivery.duration` | histogram, `s` (one sink call) | `pipeline`, `sink` |
| `walle.deliveries` | counter (changes) | `pipeline`, `sink`, `outcome` (`ok`, `retryable`, `fatal`) |
| `walle.retries` | counter (retry-path attempts) | `pipeline`, `outcome` |
| `walle.parked` | counter (changes parked) | `pipeline`, `status` (`retrying`, `dead`) |
| `walle.parked.messages` | gauge | `pipeline`, `status` |
| `walle.parked.bytes` | gauge, `By` | `pipeline`, `status` |
| `walle.tombstones` | counter | `pipeline`, `reason` (`discarded_old`, `expired`, `at_most_once_failed`) |
| `walle.discard.block.stalls` | counter (stall episodes of a discard-blocked partition) | `pipeline` |
| `walle.partitions.stalled` | up-down counter (partitions currently stalled) | `pipeline` |

Notes:

- `walle.deliveries{outcome="retryable"}` counts every change the sink failed, including later
  changes of the same key that the worker refused to send after the first one failed.
  `walle.retries` counts retry-path attempts instead, so the two differ.
- The latency metrics (`walle.source.receive.latency`, `walle.worker.read.latency`,
  `walle.delivery.latency`) measure from the source's commit timestamp, so clock skew between the
  source database and the walle host shifts them (a skewed clock can even push them below zero,
  which is recorded as 0).
- `walle.source.slot.lag.time` needs a role that can read the walsender's row in
  `pg_stat_replication` (the replication role itself or `pg_read_all_stats`); without it, or
  while the reader is not connected, the metric is not updated. The other slot gauges and
  `walle.log.lag` are likewise not updated on a tick where the slot, the row or the query is
  missing; exporters keep reporting the last recorded value (cumulative export), so a stale
  value can outlive the condition.
- `partition` appears only on `walle.log.lag` and `table` only on `walle.schema.registrations`.

### Traces

With `traces.sample_ratio` above 0 (and `otlp` set), that fraction of source batches is traced.
A sampled batch is the root span `walle.source.batch` (`source`, `events`), with `log.append`
(`partition`, `changes`) as a child. Each change of the batch carries the batch's W3C
`traceparent` through the log, and the worker continues it: one sink call is a `walle.deliver`
span (`pipeline`, `changes`) whose parent is the first traced change of the call and which links
the other traces it carries. The webhook sink forwards the `traceparent` header to the receiver.
Unsampled batches cost one check each.

### Prometheus

```yaml
telemetry:
  prometheus: { listen: 0.0.0.0:9464 }
```

```yaml
# prometheus.yml
scrape_configs:
  - job_name: walle
    static_configs:
      - targets: ["walle-host:9464"]
```

Example queries:

```promql
sum by (pipeline) (rate(walle_deliveries_total{outcome="ok"}[1m]))
histogram_quantile(0.99, sum by (le, pipeline) (rate(walle_delivery_latency_seconds_bucket[5m])))
max by (source) (walle_source_slot_lag_bytes)
sum by (pipeline) (walle_log_lag)
```

## Tuning

These knobs trade latency against load. All are optional; a config without them uses the
defaults, which are the best values measured with `walle-bench` (16 partitions, 50k changes/s in
1000-row transactions, 8 writers; see `HANDOFF.md`, Bench v2). Measured on a laptop with Postgres in
Docker: absolute numbers will differ on your hardware, so treat the effects as directions and try
your own load with `walle-bench`.

- `sources[].batch_max_fill` (default `50ms`, range `1ms` to `10s`): the longest a partially filled
  etl batch waits for more changes before it is appended to the log. At low load it is added to
  every change's latency; at high load batches fill first and it does not matter. Measured: 10,
  20 and 50 ms gave the same throughput; 10 and 20 ms had a lower p50 (43-54 vs 62 ms) but not a lower
  p99 beyond the run-to-run spread, and 50 ms had the lowest median p99. At 5 ms the reader could
  not keep up with 50k changes/s in an early measurement (before the pipelined emit; not re-run since).
- `sources[].max_in_flight_batches` (default `1`, range `1` to `16`): how many batches the reader
  may have appending to the log at once. The reader dispatches a batch's append and goes on reading
  while it runs; appends to one partition still run one at a time, in order. The slot only advances
  past a batch once it and every earlier batch are durable, so at most this many batches are read
  but not yet acknowledged. After a failed append, no append that has not started yet runs
  (appends already running on other partitions may still commit, so each partition holds a prefix
  of the batches in dispatch order); the reader waits for those in flight and replays from its
  last acknowledged position. `1` makes each batch durable before the next one is dispatched.
  Measured: 1 and 2 were within each other's spread, 4 was worse in the tail. 1 (the default)
  favours tail latency under steady load; for bursty or unpaced input 4 drained faster in one
  measurement (~93k vs ~63k rows/s into the log) at the cost of tail latency on paced load. Values
  above 1 also delay acknowledgements (see Known limitations).
- `system_db_pool.reader` and `system_db_pool.worker` (1 to 1024; defaults `log.partitions + 4`
  and `log.partitions + 8`): connections per walle process to the system DB. Readers use theirs
  for appends and schema registration; workers use theirs for reads, commits, parking, schema
  lookups and the gauge sampler. Pools connect lazily, so a process running one role opens no
  connections for the other. Too small a pool serialises appends or worker ticks; every walle
  process counts against the system DB's `max_connections`. A process also opens connections
  outside these two pools: a `LISTEN` connection and a notifier connection per log (the notifier
  connects even in a worker-only process), plus a transient migration connection at startup. Add
  about 2 per process when sizing `max_connections`. Measured at 16 partitions: in one window 10 and 10
  was slower than 20 and 24 (median p99 241 vs 139 ms), while an earlier measurement (Bench v2) found the pool sizes indistinguishable; 32 and 40 was not faster.

`walle-bench` takes `--fill-ms`, `--in-flight`, `--reader-pool` and `--worker-pool` to try values.

## Known limitations (spike)

- **Run walle under a restart policy** (systemd, Kubernetes, ...). A fatal sink error no longer
  stops the process: the change is parked as dead (see `on_failure`). walle still exits non-zero
  on log or fencing errors rather than limping on, and etl's retry budget for a failing table
  does not reset within a process.
- **DDL on a published table.** At every start the reader decodes each table with the union of
  its current columns and every schema version that changes still unacknowledged on the slot
  were written with, so changes from before a `DROP COLUMN` or `RENAME COLUMN` keep their old
  columns. When the slot has nothing pending (its `confirmed_flush_lsn` has reached the current
  WAL position) the union is the current columns alone. "Pending" counts any WAL after the
  slot's confirmed position, including the DDL's own, so DDL run while walle is stopped always
  leaves something pending.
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
    DDL with the procedure under [Forgetting a table's schema
    history](#forgetting-a-tables-schema-history). Done while walle runs (also a rename swap
    inside one transaction) it is **not detected**: etl matches columns by name, so values decode
    in the column order seeded at the reader's start, possibly into the wrong columns, until the
    next start. etl logs the WARN "relation message does not match the stored table schema" when
    that happens; watch for it.
- **No initial snapshot.** Only changes made after walle first starts on a publication are
  streamed; existing rows are not copied.
- **Adding a table to the publication needs a restart.** Changes to a table added while walle runs
  are lost until walle restarts; restart walle before writing to the new table.
- **TRUNCATE is not ordered with row changes on other partitions.** Order holds per primary key;
  a TRUNCATE has no key, lands in one partition for its table, and may arrive before or after
  earlier row changes of that table that live in other partitions.
- **A primary-key-changing UPDATE loses the old key.** The change carries the new key only (the old
  row is in `before` only under `REPLICA IDENTITY FULL`) and is ordered with the new key's changes,
  so a receiver keyed on the primary key does not see the old key go away.
- **Every pipeline of a source receives all of that source's tables.** Table filters arrive with
  CEL.
- **A publication must not include walle's own tables** (schemas `walle` and `etl`); walle refuses
  to start if it does, e.g. `FOR ALL TABLES` when the system DB is the source DB.
- **A source whose positions go backwards loses changes silently.** The log drops replayed
  changes by source position: per reader and partition it remembers the last position appended
  and skips any change at or below it. After a point-in-time restore or a standby promotion of
  the source, or with the source id repointed at another cluster, new changes can sit below that
  position and are all skipped. walle logs a warning (`append skipped changes ... as replayed`, at
  most once a minute per reader and partition) with the stored position and the first skipped
  one; a few skips right after a restart are normal, a steady stream is not. To start over from
  the source's new positions, stop walle and run
  `DELETE FROM walle.writer_positions WHERE writer = 'reader:<source_id>';` in the system DB.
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

## Webhook sink

Each delivered batch is one `POST` with a JSON body (payload v1):

```json
{"version": 1,
 "changes": [{"idempotency_key": "3be738d67db0037a66d822c3ef322f4e", "source_id": "main",
              "namespace": "public", "table": "users", "op": "update", "schema_version": 2,
              "key": {"id": {"t": "int", "v": 1}}, "before": null,
              "after": {"id": {"t": "int", "v": 1}, "name": {"t": "text", "v": "new"}},
              "changed": ["name"], "position": "...", "txn": {"...": "..."},
              "origin": {"kind": "stream"}, "message": null}]}
```

Each element is one change. `idempotency_key` is 32 lowercase hex characters that are identical on
every redelivery of that change, so receivers can drop duplicates (delivery is at-least-once). The
`idempotency-key` header identifies the whole batch the same way.

Rows (`key`, `before`, `after`) are objects keyed by column name, in column order, whose values
are tagged `{"t", "v"}` values. `key` holds the primary-key columns in key order. `changed` lists
the names of the columns an update changed, or is `null` when the source does not know. Names come
from the table's schema at `schema_version`, as recorded by the reader (see `walle schemas`). A
change written before schemas were recorded (`schema_version` 0) is still delivered, with
positional names `"1"`, `"2"`, ... and a warning logged once per table.

The stdout sink prints one such change object per line (without the `version`/`changes` wrapper).

## Development

```bash
just ci   # fmt + clippy + tests
```

Licensed under Apache-2.0.
