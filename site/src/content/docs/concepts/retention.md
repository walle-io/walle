---
title: Retention and backlog limits
description: How walle keeps its internal log bounded, and what happens when a pipeline falls too far behind.
sidebar:
  order: 6
---

Without a bound, walle's internal log would grow with every change for as long as one pipeline
lags. **Retention** deletes what every pipeline has delivered, and **backlog limits** cap how far
behind one pipeline may fall. At a limit, a pipeline either holds every reader until it catches up
(`block`, the default) or skips its oldest entries and records the loss (`old`).

The log lives in the system DB (`walle.log_batches`, see [Internal log](/walle/concepts/internal-log/)).
The settings are in the configuration reference under [`log`](/walle/reference/configuration/#log),
[`log.retention`](/walle/reference/configuration/#logretention),
[`log.backlog`](/walle/reference/configuration/#logbacklog) and
[`pipelines[].backlog`](/walle/reference/configuration/#pipelinesbacklog).

## What is kept

A log _entry_ is one change; a _batch_ is one append (1 to about 1,000 entries), and a batch is
the unit of storage, trimming and byte counts. Every source's readers append to the same
partitions, and every pipeline's workers read all of them, so the log is shared by all sources.

- A **consumer group** is a pipeline (its id is the group id). Each group has a committed offset
  per partition. A delivered entry is one the group has committed past.
- Retention deletes a batch once it lies below every group's position in its partition, and is
  older than `log.retention.keep`. The slowest pipeline of any source decides.
- Nothing else reads a committed entry: replay dedupe lives in `writer_positions`, parked changes
  are copies in `walle.parked`, `exactly_once` never reads below its sink's offset, and the live
  tail reads from the end. Parked changes are not part of the log and keep their own limits
  (`on_failure.limits`, see [Delivery](/walle/concepts/delivery/#limits-on-parked-changes)).
- A pipeline added later starts at the log start, the oldest retained entry. Earlier history
  comes from `initial_snapshot` or a backfill.

With the defaults (`keep: 0s`) a delivered entry is deleted on the next tick, so a log whose
pipelines keep up stays a few MiB. Set `keep` for a debugging window; it is a minimum, and it
counts from when the batch was appended.

## Backlog limits

A pipeline's **backlog** is every entry from its position to the end of the log, summed over
partitions. It includes other sources' entries in the shared partitions, because the pipeline has
to read past them (a pipeline filtered to one source still pins every source's entries).

| Limit          | Measures                                                               |
| -------------- | ---------------------------------------------------------------------- |
| `max_messages` | entries in the backlog                                                 |
| `max_bytes`    | the batches' payload bytes (logical, uncompressed JSON, whole batches) |
| `max_age`      | age of the oldest batch in the backlog, by the system DB's clock       |

`log.backlog` sets the default for every group; `pipelines[].backlog` overrides it field by
field. An omitted field inherits, and an explicit `null` removes the inherited limit. Two
policies say what happens at a limit (`discard`):

| `discard`         | At a limit                                                                                                                         |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `block` (default) | every reader and backfill of **every source** waits; nothing is lost                                                               |
| `old`             | the janitor raises the group's floor past the oldest whole batches until the backlog is under its limits; the worker skips the gap |

```yaml
log:
  backlog: # the default of every group
    max_bytes: 10GiB
    discard: block # block | old
pipelines:
  - id: orders
    backlog: { max_bytes: 1GiB, discard: old } # field by field over log.backlog
```

### What `block` stops

Partitions are shared, so stopping only the pipeline's own source would not bound anything:
another source would keep filling the backlog. While any pipeline is over a `block` limit, every
reader of every source holds its next append (and every backfill its next chunk) and resumes at
the first tick that finds all pipelines under their limits. The held sources' WAL is retained on
each source meanwhile, so watch `walle.source.slot.lag` and the sources' disks. The way out is to
fix or resume the pipeline, raise its limit, or set `discard: old` on pipelines whose data may be
dropped.

A blocked instance stays ready: `/readyz` keeps its status code and gains a `blocked` field in its
body (pipelines and limits), because its workers must keep running to drain the backlog and a
not-ready instance would stall a rolling deploy. walle logs a WARN naming the pipeline and the
limit every 60 s while blocked.

Probed on PG 17 with `wal_sender_timeout = 10s`: a reader held for 3 minutes was neither
disconnected nor restarted, lost nothing, and delivered all of its rows once, in order, after
release.

Per-source log namespaces, which would let a block stop only one source, are not built.

![A paused pipeline at its backlog limit: the backlog panel says it is blocking every source](../../../assets/screenshots/pipeline-blocked-light.png)

### What `old` records

A discard is never silent:

- the janitor records a `floor_raised` range (the intent) and the worker, when it finds its next
  offset trimmed, records a `skipped` range (the exact loss): pipeline, partition, `[from, to)`,
  entries, the limit reached and the time, in `walle.log_discards`;
- `walle.log.discarded{pipeline, reason}` counts skipped entries and `walle.log.floor.raised`
  counts raised ones; a WARN is logged at most once a minute per partition;
- [`GET /api/v1/pipelines/{pipeline}/discards`](/walle/reference/api/operations/list_discards/),
  the pipeline's `backlog.discarded` and the web UI's discards table show them.

![The backlog panel and the discards table of a pipeline with discard: old](../../../assets/screenshots/pipeline-discards-light.png)

Entries are log entries of every source in those partitions, counted before the pipeline's table,
op and CEL filters, so the count can exceed what the pipeline would have delivered. Under
`exactly_once` the skip is an empty sink transaction that advances the sink's offset to the floor,
so the sink's offset and walle's never diverge.

## Orphaned groups

A group whose pipeline no running instance's config has (a pipeline removed from the YAML) is
_orphaned_. It still holds retention back and is measured against the default `log.backlog`
limits, but it **never blocks**: an orphan over a `block` limit stops no reader, its WARN says so,
and the log grows until it is forgotten.

walle reports it: a WARN at start and every 10 minutes, `walle.log.orphans`, `GET /api/v1/log`,
the web UI overview, `walle log status` and `walle check --connect`. It then **forgets it
automatically** after `log.orphan_grace` (default `24h`; `null` never forgets, and `walle check`
warns): the group's offsets and floors are deleted, with an audit record (actor `walle`, kind
`system`, action `log.forget_group`) and `walle.log.orphans.forgotten`.

The grace timer is stored in the system DB, so it survives restarts. A pipeline configured again
within the grace period resumes from its committed offset; after it was forgotten it starts at the
log start. Orphans are judged from the running instances' heartbeats, which carry each instance's
pipeline ids; with no instance listed, nothing is judged that tick (and until a process has
judged once, a group not in its own config never blocks it). A group configured on any running
instance is not an orphan, so a deploy that removes a pipeline starts its grace once the last
instance that has it is gone.

When upgrading from a version without log retention, readers must restart; only an older process
with the `worker` role alone can keep running for a while. It reports no configured pipelines, so
a group configured only on it can start its orphan grace. Restart it within `log.orphan_grace`
(24 h by default) and nothing is forgotten; a group that was forgotten by mistake restarts at the
log start.

```sh
walle log status --config walle.yaml           # size, who blocks, every group's backlog, orphans
walle log status --json --config walle.yaml    # the shape of GET /api/v1/log
walle log forget-group old-pipeline --config walle.yaml   # now, instead of waiting (asks; --yes skips)
```

[`walle log status`](/walle/reference/cli/#walle-log-status) lists every consumer group with its
backlog (entries, bytes, oldest age) and flags the ones in no running instance's config nor the
YAML given, whether or not they were judged orphans yet (`groups` in the JSON).
[`forget-group`](/walle/reference/cli/#walle-log-forget-group) refuses a pipeline that is
configured in the YAML given or on any running instance (it names them), and writes an audit
record with actor kind `cli`. `walle log status --json` prints `{"started":false}` when the log has
not started yet (a migrated system DB no walle process has run against); `status` and
`forget-group` never create the log. `walle describe` prints each pipeline's effective limits, and
`walle check --connect` lists every group's backlog, warns at 80 % of a limit, fails while a
pipeline is blocked, and warns about each group in no running instance's config and each orphan.

## Sizing

Every setting and its default is in the [configuration reference](/walle/reference/configuration/#log).

`max_bytes` is the limit that bounds the system DB's disk, so it is the one set by default. 10 GiB
is about 30 minutes at 6 MB/s (30k changes/s of about 200 bytes) and hours for most deployments.
With limits set on every pipeline, the log never holds more than the largest limit plus `keep`
plus about one tick of ingest; a pipeline with every limit `null`, and an orphaned group (which
never blocks), bound nothing. `max_messages` says little about disk, since entry sizes vary, and a
quiet pipeline can have an old oldest entry without anything being wrong, which is why neither
`max_messages` nor `max_age` is set by default. Pick `max_age` for a "never fall behind more than
this" alarm, and `discard: old` only where dropping data is acceptable. Both policies act on whole
batches and at the next tick, so a limit can be overshot by about one tick of ingest (6 MB at the
rate above).

## What the janitor costs

Every process with the `reader` or `worker` role runs one janitor. Each tick
([`log.retention.interval`](/walle/reference/configuration/#logretention), default `1s`) it reads
usage in one query (about `groups x partitions` index probes), publishes the block state to its
readers, and trims. Per-partition trims and floor raises take advisory try-locks, so one instance
does each piece and the others skip it. Nothing is leader-elected, and an instance that dies just
stops taking locks.

- A trim is a `DELETE` of up to `batch` batches per partition, starting at the stored log start.
  It locks the partition's start row and the deleted rows only, never the head row every append
  holds, so appends do not wait for it. In a measurement it added about 15 to 19 % WAL (TOAST
  chunk deletes and full-page images): the system DB's WAL volume matters most when it shares a
  cluster with a source.
- Bloat is bounded by the janitor's `VACUUM (SKIP_LOCKED) walle.log_batches`, run by one instance
  at a time every `vacuum_every` when something was trimmed. A `VACUUM` holds one connection of
  the worker pool (`system_db_pool.worker`) for its run. Autovacuum is also tuned for the table
  (scale factor 0, threshold 1,000, no cost delay) as a backstop. In a measurement that kept a
  retained window of the last 20,000 offsets per partition (about 65 MB live), the table held at
  about 1.5x its live data (97 MB) against 430 MB with autovacuum alone.
- Byte counts need no scan: each batch stores its starting byte position, so the backlog's bytes
  are one index probe per group and partition.
- Measured with `walle-bench`: a paced 20k rows/s run held the table at 1.6 to 3.3 MiB with
  retention on against 108 MiB growing with it off, with no worse append or read latency. The
  unpaced 2 % gate was inconclusive on a loaded host.

## Observing it

Every janitor reports the same gauges (`walle.log.size`, `walle.log.entries`, `walle.log.age`,
`walle.backlog.*`, `walle.log.orphans`), read from the system DB: **aggregate them across
instances with `max`**, never `sum`. The API's [`GET /api/v1/log`](/walle/reference/api/operations/get_log/)
shows partitions, size on disk, who blocks and orphans, and the web UI has a log card on the
overview with a blocked banner.
