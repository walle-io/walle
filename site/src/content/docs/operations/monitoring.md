---
title: Monitoring
description: Health probes, Prometheus metrics, OpenTelemetry export and traces, and how to watch the log and backlogs.
sidebar:
  order: 1
---

walle reports its health on an internal admin listener (`/livez`, `/readyz`), exports metrics
through Prometheus or OTLP, and can trace a sample of source batches end to end. The management
API and the web UI show the same state per pipeline, source and partition.

## Telemetry

Telemetry is off unless the config has a [`telemetry:`](/walle/reference/configuration/#telemetry)
section: no exporter and no traces (the admin listener below is separate and on by default). It
never blocks or fails delivery; exporter errors are logged, never propagated, and an unreachable
collector does not delay startup.

```yaml
telemetry:
  service_name: walle # resource attribute; default "walle"
  otlp: # omitted: no OTLP export
    endpoint: http://localhost:4317 # http:// or https://; with protocol http, the collector base URL
    protocol: grpc # grpc (default) | http (protobuf)
    export_interval: 10s # metrics push period
  traces:
    sample_ratio: 0.0 # fraction of source batches traced, 0..1; above 0 needs otlp
  prometheus: true # serve GET /metrics on the admin listener; default false
  sample_interval: 5s # period of the gauge sampler
```

The gauge sampler reads log lag and parked usage every `sample_interval`. Replication slot
statistics are sampled every `sample_interval` (5 s without a `telemetry` section) whenever the
process runs readers, with or without telemetry: they feed the slot gauges and the process's
instance heartbeat. The slot sampler opens its own read-only connection to each source (queries
on `pg_catalog` only; nothing is created in the source) and reconnects on error; a failing sample
is logged at most once a minute per subject and never stops walle.

Every process also keeps a heartbeat row in the system DB's `walle.instances` (every 5 s, deleted
on a clean stop and by any instance once stale for an hour), with its roles, readiness, config
digest, slot statistics, the totals of its own counters and whether its workers observe each
pipeline as paused. The totals come from the same SDK meter provider the exporters read, which is
built even without a `telemetry` section.

## Admin listener and Prometheus

walle serves an internal admin listener on [`admin.listen`](/walle/reference/configuration/#admin)
(default `0.0.0.0:9464`, on unless `admin.enabled: false`). Only the long-running process binds
it; operator commands never do. Two walle processes on one host need distinct ports. Keep the
admin port internal: it is not authenticated. The authenticated listener is the
[management API](/walle/operations/api-and-tokens/).

```yaml
admin:
  enabled: true # default
  listen: 0.0.0.0:9464 # default
telemetry:
  prometheus: true # adds GET /metrics; needs admin.enabled
```

| Route          | Answer                                                                                                                      |
| -------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `GET /livez`   | `200` with `ok` while the process runs                                                                                      |
| `GET /readyz`  | `200` when every reader and worker is ready, `503` before that and once shutdown begins; the JSON body lists the components |
| `GET /metrics` | Prometheus text (format 0.0.4); `404` unless `telemetry.prometheus: true`                                                   |

`/readyz` is also `503` while the process is starting, before every reader and worker has
registered (`"starting": true`). A reader is ready while its replication slot exists with a
consistent point and is streaming; a worker once every partition's committed offset is readable.

In `cluster.mode: distributed`, a standby reader is ready too, so a rolling update does not wait
on it, and each reader component adds a `role_state` field (`leader` or `standby`); worker
components have none.
`ready: true` does not imply leadership or that the slot exists yet. To see who leads, read
`role_state`, run `walle cluster status`, or call `GET /api/v1/cluster`. In single mode there is
no `role_state` field.

```json
{
  "ready": false,
  "starting": false,
  "shutting_down": false,
  "components": [
    { "name": "reader:main", "ready": true },
    { "name": "worker:orders", "ready": false }
  ]
}
```

```yaml
# prometheus.yml
scrape_configs:
  - job_name: walle
    static_configs:
      - targets: [ "walle-host:9464" ]
```

Example queries:

```promql
sum by (pipeline) (rate(walle_deliveries_total{outcome="ok"}[1m]))
histogram_quantile(0.99, sum by (le, pipeline) (rate(walle_delivery_latency_seconds_bucket[5m])))
max by (source) (walle_source_slot_lag_bytes)
sum by (pipeline) (walle_log_lag)
```

On Kubernetes, the probes use the admin port: see [Kubernetes](/walle/deployment/kubernetes/#the-deployment).

### Monitors on Kubernetes

With the Prometheus Operator, the [Helm chart](/walle/deployment/helm/#monitoring) creates the
scrape config. `metrics.podMonitor.enabled` (preferred) scrapes the pods' admin port directly.
`metrics.serviceMonitor.enabled` adds a headless `<fullname>-metrics` Service (the chart's [full name](/walle/deployment/helm/), `<release>-walle` unless the release name contains `walle`) for a ServiceMonitor,
because no other Service exposes the unauthenticated admin port. Either one turns on
`telemetry.prometheus`. Restrict who can reach the port with `networkPolicy.metricsFrom`.

## Metrics

Durations are in seconds (`s`), sizes in bytes (`By`). Latency histograms use the boundaries
0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.06, 0.075, 0.09, 0.1,
0.125, 0.15, 0.175, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1, 2.5, 5, 10, 30. These boundaries changed
from earlier releases (they are finer between 5 ms and 300 ms), so bucket series recorded before
the change do not line up with the new ones.
The Prometheus names replace dots with underscores and add `_total` to counters and the unit to
the name (`walle_deliveries_total`, `walle_delivery_latency_seconds_bucket`).

| Metric                            | Type, unit                                                                                                                                                                                                                                                                                                                                                                                                                              | Attributes                                                                                                                                              |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `walle.source.changes`            | counter                                                                                                                                                                                                                                                                                                                                                                                                                                 | `source`                                                                                                                                                |
| `walle.source.batch.events`       | histogram (events per etl batch; boundaries 1, 10, 100, 1k, 10k, 100k)                                                                                                                                                                                                                                                                                                                                                                  | `source`                                                                                                                                                |
| `walle.source.batch.duration`     | histogram, `s` (receipt until the batch is durable in the log: convert, register schemas, emit, including any wait behind earlier in-flight batches)                                                                                                                                                                                                                                                                                    | `source`                                                                                                                                                |
| `walle.source.batch.fill`         | histogram, `s` (per destination batch: newest minus oldest `txn.commit_ts`)                                                                                                                                                                                                                                                                                                                                                             | `source`                                                                                                                                                |
| `walle.source.receive.latency`    | histogram, `s` (source commit time to the reader receiving it)                                                                                                                                                                                                                                                                                                                                                                          | `source`                                                                                                                                                |
| `walle.source.slot.lag`           | gauge, `By` (current WAL position minus the slot's confirmed flush)                                                                                                                                                                                                                                                                                                                                                                     | `source`                                                                                                                                                |
| `walle.source.slot.lag.time`      | gauge, `s` (`pg_stat_replication.flush_lag`)                                                                                                                                                                                                                                                                                                                                                                                            | `source`                                                                                                                                                |
| `walle.source.slot.safe_wal_size` | gauge, `By`                                                                                                                                                                                                                                                                                                                                                                                                                             | `source`                                                                                                                                                |
| `walle.source.slot.wal_status`    | gauge (1 for the slot's current status, 0 for the others)                                                                                                                                                                                                                                                                                                                                                                               | `source`, `status` (`reserved`, `extended`, `unreserved`, `lost`)                                                                                       |
| `walle.source.restarts`           | counter (in-process reader restarts)                                                                                                                                                                                                                                                                                                                                                                                                    | `source`, `reason` (`schema_change`)                                                                                                                    |
| `walle.schema.registrations`      | counter (table schema versions registered)                                                                                                                                                                                                                                                                                                                                                                                              | `source`, `table`                                                                                                                                       |
| `walle.backfill.rows`             | counter, `{row}` (backfilled rows dispatched after eviction and durable in the log)                                                                                                                                                                                                                                                                                                                                                     | `source`, `table`                                                                                                                                       |
| `walle.backfill.chunks`           | counter, `{chunk}` (chunk outcomes; `abandoned` chunks are redone with a new snapshot, `failed` covers failed reads, failed emits and failed validation)                                                                                                                                                                                                                                                                                | `source`, `table`, `outcome` (`emitted`, `abandoned`, `failed`); `reason` (`lingering`, `history_gap`, `schema_mismatch`, `key_changed`) on `abandoned` |
| `walle.backfill.evicted`          | counter, `{row}` (chunk rows dropped because the stream had a newer change of the key)                                                                                                                                                                                                                                                                                                                                                  | `source`, `table`                                                                                                                                       |
| `walle.backfill.followups`        | counter, `{row}` (keys read again because an invisible partial update, which omits unchanged TOAST columns, evicted them: `queued` when a chunk evicts one, then per follow-up chunk `emitted` (re-read, or superseded by a newer full change), `absent` (deleted or no longer matching the filters), `requeued` (evicted by a partial update again) or `gave_up` (after three attempts; the stream still delivers every change)        | `source`, `table`, `outcome` (`queued`, `emitted`, `absent`, `requeued`, `gave_up`)                                                                     |
| `walle.backfill.chunk.duration`   | histogram, `s` (time per chunk phase: `select` the chunk query, `wait` the wait for the stream to pass the chunk's snapshot, `emit` the log append)                                                                                                                                                                                                                                                                                     | `source`, `phase` (`select`, `wait`, `emit`)                                                                                                            |
| `walle.backfill.chunk.bytes`      | histogram, `By` (bytes read per backfill chunk: the received text of its replicated columns)                                                                                                                                                                                                                                                                                                                                            | `source`                                                                                                                                                |
| `walle.backfill.active`           | gauge, `{backfill}` (backfills running in this reader)                                                                                                                                                                                                                                                                                                                                                                                  | `source`                                                                                                                                                |
| `walle.backfill.estimated_rows`   | gauge, `{row}` (`pg_class.reltuples` of the table when its backfill started; absent before the table's first analyze)                                                                                                                                                                                                                                                                                                                   | `source`, `table`                                                                                                                                       |
| `walle.log.append.duration`       | histogram, `s`                                                                                                                                                                                                                                                                                                                                                                                                                          | `outcome` (`ok`, `error`), `namespace`                                                                                                                  |
| `walle.log.append.phase.duration` | histogram, `s` (time inside one Postgres log append; `acquire` is the pool wait, `fence` the epoch statement including any lock wait, `head` the head lock and dedupe read, `encode` replay filtering and payload encoding, `write` the head update, batch insert and positions upsert, `commit` the commit including the WAL flush; the wakeup NOTIFY is sent after the commit by a separate connection and is not part of the append) | `phase` (`acquire`, `fence`, `head`, `encode`, `write`, `commit`)                                                                                       |
| `walle.log.visible.latency`       | histogram, `s` (from an append returning `Ok` to the first `read` in this process that returns its last offset; recorded only when the reader and worker share a process. Appends wake same-process workers directly at commit, just before they return, so a read that wins that race is recorded at the next read past it instead, which overstates that sample)                                                                      | `namespace`                                                                                                                                             |
| `walle.log.append.changes`        | counter                                                                                                                                                                                                                                                                                                                                                                                                                                 | `namespace`                                                                                                                                             |
| `walle.log.commit.duration`       | histogram, `s`                                                                                                                                                                                                                                                                                                                                                                                                                          | `outcome` (`ok`, `error`), `namespace`                                                                                                                  |
| `walle.log.lag`                   | gauge (changes: log end minus committed offset; a group that never committed lags by the whole partition)                                                                                                                                                                                                                                                                                                                               | `group` (the pipeline id), `partition`                                                                                                                  |
| `walle.log.size`                  | gauge, `By` (payload bytes retained)                                                                                                                                                                                                                                                                                                                                                                                                    | `namespace` (the source id, `shared` for the shared range), `partition` (logical)                                                                       |
| `walle.log.entries`               | gauge, `{entry}` (entries retained: head minus log start)                                                                                                                                                                                                                                                                                                                                                                               | `namespace`, `partition`                                                                                                                                |
| `walle.log.age`                   | gauge, `s` (age of the oldest retained batch, by the system DB's clock; 0 when empty)                                                                                                                                                                                                                                                                                                                                                   | `namespace`, `partition`                                                                                                                                |
| `walle.backlog.changes`           | gauge, `{change}` (log entries from the pipeline's `max(committed, floor)` to the end of its source's namespace, the shared remainder included, summed over partitions)                                                                                                                                                                                                                                                                 | `pipeline`                                                                                                                                              |
| `walle.backlog.bytes`             | gauge, `By` (payload bytes of those whole batches)                                                                                                                                                                                                                                                                                                                                                                                      | `pipeline`                                                                                                                                              |
| `walle.backlog.age`               | gauge, `s` (age of the oldest batch of the backlog; 0 when empty)                                                                                                                                                                                                                                                                                                                                                                       | `pipeline`                                                                                                                                              |
| `walle.backlog.blocked`           | gauge (1 while the pipeline is over a `discard: block` limit and its source's reader waits, else 0)                                                                                                                                                                                                                                                                                                                                     | `pipeline`                                                                                                                                              |
| `walle.backlog.shared.changes`    | gauge, `{change}` (the shared remainder: entries of the range written before migration 0017 the pipeline has not read yet; 0 once drained, and on a fresh install)                                                                                                                                                                                                                                                                      | `pipeline`                                                                                                                                              |
| `walle.log.blocked`               | gauge (1 while the source's appends are held by a `discard: block` limit, of one of its pipelines or of its namespace when no pipeline reads it, else 0)                                                                                                                                                                                                                                                                                | `source`                                                                                                                                                |
| `walle.log.trimmed.entries`       | counter, `{entry}` (entries retention deleted)                                                                                                                                                                                                                                                                                                                                                                                          | none                                                                                                                                                    |
| `walle.log.trimmed.bytes`         | counter, `By` (payload bytes retention deleted)                                                                                                                                                                                                                                                                                                                                                                                         | none                                                                                                                                                    |
| `walle.log.trim.duration`         | histogram, `s` (one trim of one partition)                                                                                                                                                                                                                                                                                                                                                                                              | none                                                                                                                                                    |
| `walle.log.vacuum.duration`       | histogram, `s` (one `VACUUM` of `walle.log_batches`)                                                                                                                                                                                                                                                                                                                                                                                    | none                                                                                                                                                    |
| `walle.log.floor.raised`          | counter, `{entry}` (entries a `discard: old` floor raise gave up)                                                                                                                                                                                                                                                                                                                                                                       | `pipeline`, `reason` (`max_bytes`, `max_messages`, `max_age`)                                                                                           |
| `walle.log.orphans`               | gauge, `{group}` (consumer groups in no running instance's config)                                                                                                                                                                                                                                                                                                                                                                      | none                                                                                                                                                    |
| `walle.log.orphans.forgotten`     | counter, `{group}` (orphaned groups forgotten after `log.orphan_grace`)                                                                                                                                                                                                                                                                                                                                                                 | none                                                                                                                                                    |
| `walle.log.discarded`             | counter, `{entry}` (entries a worker skipped to its `discard: old` floor)                                                                                                                                                                                                                                                                                                                                                               | `pipeline`, `reason` (`max_bytes`, `max_messages`, `max_age`)                                                                                           |
| `walle.worker.read.latency`       | histogram, `s` (source commit time to read from the log)                                                                                                                                                                                                                                                                                                                                                                                | `pipeline`                                                                                                                                              |
| `walle.worker.phase.duration`     | histogram, `s` (time per worker tick phase; `wait` is the idle `wait_for`; while a worker knows its partition has nothing parked it skips the `due` and `blocked_keys` probes and records no `retry` or `blocked` sample for that tick; `retry` then covers the once-per-second `any_parked` check and the due query)                                                                                                                   | `pipeline`, `phase` (`expire`, `retry`, `read`, `blocked`, `transform`, `resolve`, `deliver`, `park`, `commit`, `wait`)                                 |
| `walle.delivery.latency`          | histogram, `s` (source commit time to sink acknowledgement)                                                                                                                                                                                                                                                                                                                                                                             | `pipeline`, `sink`                                                                                                                                      |
| `walle.delivery.duration`         | histogram, `s` (one sink call)                                                                                                                                                                                                                                                                                                                                                                                                          | `pipeline`, `sink`                                                                                                                                      |
| `walle.deliveries`                | counter (changes)                                                                                                                                                                                                                                                                                                                                                                                                                       | `pipeline`, `sink`, `outcome` (`ok`, `retryable`, `fatal`)                                                                                              |
| `walle.transactions`              | counter (`exactly_once` sink transactions; `path` `log` is a batch from the log, `retry` a redelivery of parked changes)                                                                                                                                                                                                                                                                                                                | `pipeline`, `sink`, `path` (`log`, `retry`), `outcome` (`committed`, `retry`, `rejected`, `fenced`, `unknown`)                                          |
| `walle.retries`                   | counter (retry-path attempts)                                                                                                                                                                                                                                                                                                                                                                                                           | `pipeline`, `outcome`                                                                                                                                   |
| `walle.parked`                    | counter (changes parked)                                                                                                                                                                                                                                                                                                                                                                                                                | `pipeline`, `status` (`retrying`, `dead`)                                                                                                               |
| `walle.parked.messages`           | gauge                                                                                                                                                                                                                                                                                                                                                                                                                                   | `pipeline`, `status`                                                                                                                                    |
| `walle.parked.bytes`              | gauge, `By`                                                                                                                                                                                                                                                                                                                                                                                                                             | `pipeline`, `status`                                                                                                                                    |
| `walle.tombstones`                | counter                                                                                                                                                                                                                                                                                                                                                                                                                                 | `pipeline`, `reason` (`discarded_old`, `expired`, `at_most_once_failed`, `transform_failed`, `transform_skipped`)                                       |
| `walle.filtered`                  | counter (changes the pipeline's `tables`, `ops` or `filter` kept from the sink, on the log path and on retry; they are not parked or tombstoned)                                                                                                                                                                                                                                                                                        | `pipeline`, `reason` (`table`, `op`, `filter`)                                                                                                          |
| `walle.transform.errors`          | counter (changes whose filter, route or column rule failed; handled per `on_transform_error`)                                                                                                                                                                                                                                                                                                                                           | `pipeline`, `stage` (`filter`, `route`, `columns`), `action` (`dead`, `skip`)                                                                           |
| `walle.nats.duplicates`           | counter (publish acks the server flagged as duplicates of a message inside the stream's `duplicate_window`; the change is delivered, not stored twice)                                                                                                                                                                                                                                                                                  | `stream`                                                                                                                                                |
| `walle.nats.connection.events`    | counter (NATS client connection events)                                                                                                                                                                                                                                                                                                                                                                                                 | `event` (`connected`, `disconnected`, `server_error`, `slow_consumer`, `lame_duck`, `client_error`)                                                     |
| `walle.discard.block.stalls`      | counter (stall episodes of a discard-blocked partition)                                                                                                                                                                                                                                                                                                                                                                                 | `pipeline`                                                                                                                                              |
| `walle.partitions.stalled`        | up-down counter (partitions currently stalled)                                                                                                                                                                                                                                                                                                                                                                                          | `pipeline`                                                                                                                                              |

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
- `partition` appears only on `walle.log.lag` and the `walle.log.size`, `walle.log.entries` and
  `walle.log.age` gauges, and `table` only on `walle.schema.registrations`. `partition` is the
  logical index (`0` to `log.partitions - 1`), the same in every namespace, so the log gauges are
  keyed by (`namespace`, `partition`); the `namespace` of the
  [shared range](/walle/concepts/internal-log/#the-shared-range) is `shared`, and its series fall to
  0 once every pipeline has drained it.
- Every process with the `reader` or `worker` role runs a log janitor, and every janitor reports
  the same `walle.log.size`, `walle.log.entries`, `walle.log.age`, `walle.log.blocked`,
  `walle.backlog.*` and `walle.log.orphans` gauges, read from the system DB: aggregate them across instances with
  `max`, never `sum`. The trim, vacuum, floor and forget counters count what each instance did,
  so those are summed.

## Cluster metrics

Only in `cluster.mode: distributed`; in single mode these series are never emitted. `scope` is
`readers` or `workers:<pipeline>` (one scope per pipeline, plus `readers`).

| Metric                             | Type, unit                                                                                                                                            | Attributes                                                                       |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `walle.cluster.members`            | gauge (live members: their membership has not expired)                                                                                                | `scope`                                                                          |
| `walle.cluster.leases.held`        | gauge (leases this process holds)                                                                                                                     | `scope`                                                                          |
| `walle.cluster.lease.events`       | counter (`event`: `acquired`, `released`, `lost`, `expired_taken`; `walsender_terminated` counts the stale walsenders a new reader leader terminated) | `scope`, `event`; `walsender_terminated` also has `source` and `scope="readers"` |
| `walle.cluster.rebalance.duration` | histogram, `s` (from the first round where this process holds something other than its target until it holds exactly its target)                      | `pipeline`                                                                       |
| `walle.cluster.renew.duration`     | histogram, `s` (one renewal round trip, successful or failed)                                                                                         | none                                                                             |
| `walle.reader.leader`              | gauge (1 on the process leading the source, also while that leader is halted; else 0)                                                                 | `source`                                                                         |
| `walle.cluster.config_drift`       | gauge (1 when live members of the pipeline run different configs, else 0; workers scopes only)                                                        | `pipeline`                                                                       |
| `walle.cluster.partition.halted`   | gauge, `{partition}` (partitions this process holds but has halted after a fatal error)                                                               | `pipeline`                                                                       |

The gauges are sampled every `telemetry.sample_interval` (5 s by default), not on each event.
Every process reports its own view, so aggregate: `sum by (source) (walle_reader_leader)` should
be 1 for every source, and `sum by (scope) (walle_cluster_leases_held)` the number of leases.
`expired_taken` means a lease was taken after its holder's expiry, so a burst of them marks a
crash or a stall. Alert on `walle.cluster.partition.halted` above 0 and on a source whose
`walle.reader.leader` sums to 0 for longer than two `lease_ttl`.

In distributed mode every process also sets the resource attribute `service.instance.id` to its
instance id (the one in `walle.instances` and in `walle cluster status`), so metrics and traces
from different processes are told apart. Single mode does not set it, so a restart does not
create new series.

Traces add short `cluster.acquire` and `cluster.release` spans (`lease`, `epoch`; `cluster.acquire`
also carries `event`, so a takeover of an expired lease shows as `expired_taken`) and a
`walle.partition` span per held partition (`pipeline`, `partition`, `epoch`) with
`partition.handover` events (`action`: `started` with reason `lease acquired`, `stopped` with
`revoked`, `shutdown` or the reason it was lost). The span lives for the whole time the partition
is held, so with sampling it is exported when the partition stops, and its `started` event goes out
with it.

## Traces

With `traces.sample_ratio` above 0 (and `otlp` set), that fraction of source batches is traced.
A sampled batch is the root span `walle.source.batch` (`source`, `events`), with `log.append`
(`partition`, `changes`) as a child. Each change of the batch carries the batch's W3C
`traceparent` through the log, and the worker continues it: one sink call is a `walle.deliver`
span (`pipeline`, `changes`) whose parent is the first traced change of the call and which links
the other traces it carries. The webhook sink forwards the `traceparent` header to the receiver;
the Kafka sink sets it as a record header. Unsampled batches cost one check each.

Exported spans are not masked the way log lines are; see
[Known limitations](/walle/limitations/#running-walle) before sending traces to a shared collector.

## The log and backlogs

The log's size and every pipeline's backlog are in the metrics above (see
[Retention and backlog limits](/walle/concepts/retention/) for what they mean). Every janitor
reports the same gauges (`walle.log.size`, `walle.log.entries`, `walle.log.age`,
`walle.log.blocked`, `walle.backlog.*`, `walle.log.orphans`), read from the system DB: **aggregate them across instances with `max`**,
never `sum`. The counters count what each instance did, so those are summed. While the janitor
cannot read the system DB it logs a WARN (at most once a minute) and the last block state stays in
force: a blocked reader stays blocked (fail closed).

Alert on `walle.log.blocked` (by `source`): a held source's WAL is retained on it until the block
clears. After an upgrade across migration `0017`, `walle.backlog.shared.changes` shows each
pipeline's progress through the [shared range](/walle/concepts/internal-log/#the-shared-range).

In the API:

- [`GET /api/v1/log`](/walle/reference/api/operations/get_log/) shows the namespaces (each with
  its partitions, size, entries, oldest age, block and, for a namespace no pipeline reads, its
  limits and state), the totals, size on disk, who blocks and orphans.
- [`GET /api/v1/pipelines`](/walle/reference/api/operations/list_pipelines/) and
  [`/{pipeline}`](/walle/reference/api/operations/get_pipeline/) carry `backlog` (changes, bytes,
  oldest age, effective limits, `state` of `ok`, `blocking` or `discarding`, entries discarded,
  `shared_changes`), and a source carries `blocked`, its own block only.
- [`GET /api/v1/pipelines/{pipeline}/discards`](/walle/reference/api/operations/list_discards/)
  lists the ranges given up under `discard: old` (`limit` default 100, at most 500; `after` is the
  last `seq`).

In the [web UI](/walle/operations/web-ui/): a log card on the overview listing the namespaces, with
a blocked banner, a backlog panel (with the shared remainder while it drains) and a discards table
on the pipeline page.
