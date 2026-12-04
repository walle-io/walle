---
title: Internal log
description: The partitioned, durable log in the system DB that sits between walle's readers and its workers.
sidebar:
  order: 2
---

walle's internal log is a partitioned, append-only log stored in the system DB, in the table
`walle.log_batches`. Each source has its own **namespace** in it: a source's readers append to
its namespace only, and every pipeline reads its source's namespace as its own consumer group with
a committed offset per partition. It needs no broker next to walle, and the
[janitor](/walle/concepts/retention/) deletes what every pipeline of a source has delivered.

## Entries, batches and partitions

- A log **entry** is one change; a **batch** is one append (1 to about 1,000 entries), and a batch
  is the unit of storage, trimming and byte counts.
- The log has [`log.partitions`](/walle/reference/configuration/#log) partitions (default `16`).
  Every change of one primary key lands in the same partition, which is what keeps order per key.
  A `TRUNCATE` has no key: it lands in one partition for its table.
- Partitions belong to a [namespace](#namespaces): every source has `log.partitions` partitions
  of its own, and a pipeline's workers read only its source's.

## Namespaces

A **namespace** is one source's part of the log, named by the source id. walle creates it the first
time the source's reader, or a pipeline of that source, opens it, and records it in
`walle.log_namespaces`. Each namespace has the log's partition count, fixed when the log was
created (see [Known limitations](/walle/limitations/#the-internal-log)).

- **Logical partitions.** A change's partition is computed from its key and `log.partitions`, the
  same for every source. That **logical** index (`0` to `log.partitions - 1`) is what pipelines,
  leases, committed offsets, parked changes, `walle-partition` headers and metrics use.
- **Physical partitions.** In the table, a namespace is a block of partition numbers: namespace
  slot `s` holds the physical partitions `s * log.partitions` to `(s + 1) * log.partitions - 1`.
  Slots are given out in order and never reused. Only `GET /api/v1/log`, `walle log status
  --json`, `walle describe --connect` and the tables themselves show physical numbers.
- **Isolation.** A pipeline never reads another source's entries, so a busy source does not slow
  the pipelines of another, and a backlog counts only the pipeline's own source's entries (plus
  the shared range below).

### The shared range

Before migration `0017` (walle releases without namespaces), every source appended to the same
partitions `0` to `log.partitions - 1`. The migration keeps those partitions as the **shared
range** (namespace slot 0, shown as `shared`) and freezes them: it records each partition's end in
`walle.log_legacy`, and nothing appends to them again.

Each logical partition of a source is one stream: the shared partition up to its frozen end, then
the source's own partition from there on, with offsets continuing where the shared ones stopped.
So a pipeline first drains what it had not read of the shared range (skipping other sources'
entries, as before), then moves on to its namespace. Offsets never go down for a key, a key's
shared entries come before its namespace entries, and a committed offset is one row per (group,
logical partition) that spans both. Once every pipeline has read past the frozen end, the janitor
trims the shared range to empty. A fresh install's shared range is empty from the start. See
[Upgrades](/walle/operations/upgrades/#log-namespaces-migration-0017) for the upgrade itself.

A pipeline whose `source` changed reads another namespace than the one its committed offsets
belong to: its workers refuse to start the partition (`consumer group ... reads namespace "a", not
"b"`), and `walle check --connect` reports it. `walle log forget-group <id>` (the pipeline then
starts at its new source's log start) or a new pipeline id resolves it.

## Consumer groups

A **consumer group** is a pipeline: its id is the group id. It reads its source's namespace, which
walle records on the group's rows. Each group has a committed offset per logical partition, and a
delivered entry is one the group has committed past. A pipeline added later starts at the log
start, the oldest retained entry; earlier history comes from `initial_snapshot` or a backfill.

A group whose pipeline no running instance has any more is _orphaned_; walle forgets it after
`log.orphan_grace` (see [Orphaned groups](/walle/concepts/retention/#orphaned-groups)).
`walle log status` lists every group with its backlog (see the
[CLI reference](/walle/reference/cli/#walle-log-status)).

## Durability and replays

The reader lets its replication slot advance past a batch only once that batch and every earlier
one are durable in the log. With
[`sources[].max_in_flight_batches`](/walle/reference/configuration/#sources) at its default `1`,
each batch is durable before the next is dispatched; above 1, up to that many batches are read but
not yet acknowledged, and the slot's confirmed position trails further behind the stream.

After a crash or a failed append, batches are re-read from the slot and replayed. The log drops
replayed changes by source position: per reader and partition it remembers the last position
appended (in `walle.writer_positions`) and skips any change at or below it. A source whose
positions go backwards, after a point-in-time restore or a standby promotion, therefore needs
care; see [Known limitations](/walle/limitations/).

## Waking workers

An append wakes workers in other processes with a Postgres `NOTIFY` on one channel (`walle_log`,
whose payload lists physical partitions), sent after its commit. A `NOTIFY` can be lost (a crash
between the commit and the notification, for example); the batch is durable regardless, and
workers then see it at their next fallback poll, up to 1 s later.

## What reads the log

Only workers read committed entries for delivery. Replay dedupe lives in `writer_positions`,
parked changes are copies in `walle.parked`, `exactly_once` never reads below its sink's offset,
and the live tail reads from the end. So once every group has committed past an entry, nothing
needs it, and [retention](/walle/concepts/retention/) can delete it.
