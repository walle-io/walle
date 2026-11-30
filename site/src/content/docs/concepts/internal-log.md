---
title: Internal log
description: The partitioned, durable log in the system DB that sits between walle's readers and its workers.
sidebar:
  order: 2
---

walle's internal log is a partitioned, append-only log stored in the system DB, in the table
`walle.log_batches`. Readers append every change of every source to it, and every pipeline reads
it as its own consumer group with a committed offset per partition. It needs no broker next to
walle, and the [janitor](/walle/concepts/retention/) deletes what every pipeline has delivered.

## Entries, batches and partitions

- A log **entry** is one change; a **batch** is one append (1 to about 1,000 entries), and a batch
  is the unit of storage, trimming and byte counts.
- The log has [`log.partitions`](/walle/reference/configuration/#log) partitions (default `16`).
  Every change of one primary key lands in the same partition, which is what keeps order per key.
  A `TRUNCATE` has no key: it lands in one partition for its table.
- Every source's readers append to the same partitions, and every pipeline's workers read all of
  them, so the log is shared by all sources.

## Consumer groups

A **consumer group** is a pipeline: its id is the group id. Each group has a committed offset per
partition, and a delivered entry is one the group has committed past. A pipeline added later
starts at the log start, the oldest retained entry; earlier history comes from
`initial_snapshot` or a backfill.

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

An append wakes workers in other processes with a Postgres `NOTIFY`, sent after its commit. A
`NOTIFY` can be lost (a crash between the commit and the notification, for example); the batch is
durable regardless, and workers then see it at their next fallback poll, up to 1 s later.

## What reads the log

Only workers read committed entries for delivery. Replay dedupe lives in `writer_positions`,
parked changes are copies in `walle.parked`, `exactly_once` never reads below its sink's offset,
and the live tail reads from the end. So once every group has committed past an entry, nothing
needs it, and [retention](/walle/concepts/retention/) can delete it.
