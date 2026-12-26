---
title: Retention and backlog limits
description: How walle keeps its internal log bounded, and what happens when a pipeline falls too far behind.
sidebar:
  order: 6
---

Without a bound, walle's internal log would grow with every change for as long as one pipeline
lags. **Retention** deletes what every pipeline has delivered, and **backlog limits** cap how far
behind one pipeline may fall. At a limit, a pipeline either holds its source's reader until it
catches up (`block`, the default) or skips its oldest entries and records the loss (`old`).

The log lives in the system DB (`walle.log_batches`, see [Internal log](/walle/concepts/internal-log/)).
The settings are in the configuration reference under [`log`](/walle/reference/configuration/#log),
[`log.retention`](/walle/reference/configuration/#logretention),
[`log.backlog`](/walle/reference/configuration/#logbacklog) and
[`pipelines[].backlog`](/walle/reference/configuration/#pipelinesbacklog).

## What is kept

A log _entry_ is one change; a _batch_ is one append (1 to about 1,000 entries), and a batch is
the unit of storage, trimming and byte counts. Each source appends to its own
[namespace](/walle/concepts/internal-log/#namespaces), and a pipeline reads only its source's.

- A **consumer group** is a pipeline (its id is the group id). Each group has a committed offset
  per partition. A delivered entry is one the group has committed past.
- Retention deletes a batch once it lies below the position of every group that reads its
  namespace, and is older than `log.retention.keep`. The slowest pipeline **of that source**
  decides; another source's pipelines never hold it back.
- The [shared range](/walle/concepts/internal-log/#the-shared-range) (entries written before
  migration `0017`) is trimmed once every group is past it, or as far as the slowest group has
  read.
- A group whose rows were written before `0017` and whose pipeline has not run since has no
  namespace yet: it holds back its partitions in every namespace until its pipeline's first
  start records its source, or until it is [forgotten](#orphaned-groups).
- A [replay](#replays-hold-the-log) holds the entries it still has to deliver.
- Nothing else reads a committed entry: the dedupe of re-read batches lives in `writer_positions`,
  parked changes are copies in `walle.parked`, `exactly_once` never reads below its sink's offset, and the live
  tail reads from the end. Parked changes are not part of the log and keep their own limits
  (`on_failure.limits`, see [Delivery](/walle/concepts/delivery/#limits-on-parked-changes)).
- A pipeline added later starts at the log start, the oldest retained entry. Earlier history
  comes from `initial_snapshot` or a backfill.

With the defaults (`keep: 0s`) a delivered entry is deleted on the next tick, so a log whose
pipelines keep up stays a few MiB, and there is nothing to [replay](/walle/operations/replay/). Set
`keep` to the period you may want to replay, before you need it. It is a minimum, and it counts from
when the batch was appended.

## Replays hold the log

A replay reads the log as a consumer group of its own, `<pipeline>~<replay id>`. From its creation
until it ends, retention keeps every entry it has not passed yet, whatever `keep` says. When it
completes, is cancelled or fails, it holds nothing any more.

A replay never blocks a source, whatever `discard` says; it is never skipped forward, and it is not
an orphan. `log.backlog` does not apply to it. Its bound is `log.replay.max_backlog` (`max_bytes`
10 GiB by default), measured on what the replay **alone** holds: entries that every pipeline of the
source is past and that are older than `keep`. Above the limit the replay fails with
`replay_hold_exceeded` and lets go of them. See
[Limits of a replay](/walle/operations/replay/#limits).

A trim records the newest append time it ever deleted from a partition. A replay of a time range is
refused if that is in the range, so a gap is never silent. See
[When part of it is already deleted](/walle/operations/replay/#when-part-of-it-is-already-deleted).

## Backlog limits

A pipeline's **backlog** is every entry from its position to the end of its source's namespace,
summed over partitions. After an upgrade across migration `0017` it also includes the **shared
remainder**: what the pipeline has not read yet of the shared range, other sources' entries in it
included, because the pipeline reads past them. The remainder only shrinks, and is reported
separately (`shared_changes`, `walle.backlog.shared.changes`).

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
| `block` (default) | the reader and backfills of the pipeline's **own source** wait; nothing is lost                                                    |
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

A namespace is filled only by its own source, so holding that source bounds the backlog. While a
pipeline is over a `block` limit, its source's reader holds its next append (and each of that
source's backfills its next chunk) and resumes at the first tick that finds every pipeline of the
source under its limits. Other sources keep reading and their pipelines keep delivering. The held
source's WAL is retained on it meanwhile, so watch `walle.source.slot.lag`, `walle.log.blocked`
and the source's disk. The way out is to fix or resume the pipeline, raise its limit, or set
`discard: old` on pipelines whose data may be dropped.

`block` is judged on the namespace part of the backlog only: the shared remainder never blocks,
since holding the source cannot shrink it. It still counts towards `discard: old` and in every
report.

Each process's janitor publishes the block to its own readers at its tick, so in a distributed
deployment a reader in another process may append for up to about one tick more before its own
janitor holds it. The limit is a soft bound either way (see [Sizing](#sizing)).

A group whose source walle cannot tell (one in no configured pipeline of this process, with no
namespace recorded yet, and not yet judged an orphan) that is over a `block` limit holds every
reader of its process, and walle logs a WARN naming it: it fails closed.

A blocked instance stays ready: `/readyz` keeps its status code and gains a `blocked` field in its
body (each held source, with the pipelines and limits holding it), because its workers must keep
running to drain the backlog and a not-ready instance would stall a rolling deploy. walle logs a WARN naming the pipeline and the
limit every 60 s while blocked.

Probed on PG 17 with `wal_sender_timeout = 10s`: a reader held for 3 minutes was neither
disconnected nor restarted, lost nothing, and delivered all of its rows once, in order, after
release.

![A paused pipeline at its backlog limit: the backlog panel says it is blocking its source](../../../assets/screenshots/pipeline-blocked-light.png)

### What `old` records

A discard is never silent:

- the janitor records a `floor_raised` range (the intent) and the worker, when it finds its next
  offset trimmed, records a `skipped` range (the exact loss): pipeline, partition, `[from, to)`,
  entries, the limit reached and the time, in `walle.log_discards`;
- `walle.log.discarded{pipeline, reason}` counts skipped entries and `walle.log.floor.raised`
  counts raised ones; a WARN is logged at most once a minute per partition;
- [`GET /api/v1/pipelines/{pipeline}/discards`](/walle/reference/api/#tag/status/GET/api/v1/pipelines/{pipeline}/discards),
  the pipeline's `backlog.discarded` and the web UI's discards table show them.

![The backlog panel and the discards table of a pipeline with discard: old](../../../assets/screenshots/pipeline-discards-light.png)

Entries are log entries of the pipeline's namespace (and, in the shared range, of every source),
counted before the pipeline's table, op and CEL filters, so the count can exceed what the pipeline
would have delivered. Under
`exactly_once` the skip is an empty sink transaction that advances the sink's offset to the floor,
so the sink's offset and walle's never diverge.

## Namespaces no pipeline reads

A source with no pipeline (allowed, and `walle check` warns about it), or whose pipelines were all
removed and forgotten, has a namespace no group reads. Its reader keeps appending, so walle bounds
it with the default `log.backlog`, measured from the namespace's log start:

- under `discard: block` its reader waits at the limit (10 GiB by default), and the status pages,
  `walle log status` and `walle check --connect` name the source;
- under `discard: old` the janitor trims it from the front to the limit and records a discard with
  an empty pipeline and the namespace, in the same transaction as the trim.

A pipeline added for the source later starts at the namespace's log start. While any group has no
namespace recorded yet (just after an upgrade, see above), no namespace counts as unconsumed.

## Orphaned groups

A group whose pipeline no running instance's config has (a pipeline removed from the YAML) is
_orphaned_. It still holds retention back and is measured against the default `log.backlog`
limits, but it **never blocks**: an orphan over a `block` limit stops no reader, its WARN says so,
and the log grows until it is forgotten.

walle reports it: a WARN at start and every 10 minutes, `walle.log.orphans`, `GET /api/v1/log`,
the web UI overview, `walle log status` and `walle check --connect`. It then **forgets it
automatically** after `log.orphan_grace` (default `24h`; `null` never forgets, and `walle check`
warns): the group's offsets and floors are deleted, its open replays fail, with an audit record (actor `walle`, kind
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
configured in the YAML given or on any running instance (it names them), fails the open replays of
the pipeline it forgets, and writes an audit record with actor kind `cli`. It refuses the group of a
replay: cancel the replay instead. `status` lists each open replay with what it alone holds. `walle log status --json` prints `{"started":false}` when the log has
not started yet (a migrated system DB no walle process has run against); `status` and
`forget-group` never create the log. `walle describe` prints each pipeline's effective limits, and
`walle check --connect` lists every group's backlog, warns at 80 % of a limit, fails while a
pipeline is blocked, and warns about each group in no running instance's config and each orphan.
It also fails on a pipeline whose recorded namespace is another source's (its `source` changed)
and on a namespace no pipeline reads that holds its reader under `block` (a warning otherwise),
and warns about a source with no pipeline, offline too.

## Sizing

Every setting and its default is in the [configuration reference](/walle/reference/configuration/#log).

`max_bytes` is the limit that bounds the system DB's disk, so it is the one set by default. 10 GiB
is about 30 minutes at 6 MB/s (30k changes/s of about 200 bytes) and hours for most deployments.
With limits set on every pipeline, each source's namespace never holds more than the largest limit
of its pipelines (or `log.backlog`, for a source no pipeline reads) plus `keep` plus about one tick
of ingest, and the log the sum of those over sources, plus the shared remainder while it drains; a
pipeline with every limit `null`, and an orphaned group (which never blocks), bound nothing.
`max_messages` says little about disk, since entry sizes vary, and a quiet pipeline can have an
old oldest entry without anything being wrong, which is why neither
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
each by `namespace`, `walle.log.blocked` by `source`, `walle.log.replay.held.*`, `walle.backlog.*`, `walle.log.orphans`),
read from the system DB: **aggregate them across instances with `max`**, never `sum`. The API's
[`GET /api/v1/log`](/walle/reference/api/#tag/status/GET/api/v1/log) shows each namespace with its
partitions, size on disk and block, who blocks and orphans, and the web UI has a log card on the
overview listing the namespaces, with a blocked banner.
