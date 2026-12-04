---
title: Scaling out
description: What running several walle processes buys, what it cannot, and how leases keep one owner per source and per partition.
sidebar:
  order: 8
---

By default walle runs as one process (`cluster.mode: single`). With `cluster.mode: distributed`,
several processes share one system DB and divide the work between them. A process that dies is
replaced in seconds by another that is already running, instead of when someone or something
restarts it.

```yaml
cluster:
  mode: distributed # default: single
  lease_ttl: 10s
  renew_interval: 2s
  safety_margin: 2s
```

Every process on one system DB must use the same mode. A process refuses to start beside a live
one in the other mode (exit code 1, with a message). The settings are in the
[configuration reference](/walle/reference/configuration/#cluster).

## What scales and what does not

- **One source is one reader.** A replication slot is decoded serially on the source and only one
  connection can stream it. More walle processes never make one source's ingest faster. In
  distributed mode one process (the leader) reads each source and the others of the `reader`
  role stand by for it.
- **Delivery scales.** A pipeline's work is split by the log's partitions, and each partition has
  one worker at a time. More worker processes spread the partitions over more CPUs and more
  concurrent sink calls. That helps when a slow sink, not the reader, is the limit.
- **Many sources spread, once.** Each source is led by one reader process. Readers are sticky: a
  live leader keeps its sources, because moving a source restarts its replication. Sources are
  divided over the reader processes only when they are first acquired, so a reader that starts
  later takes none until a leader stops. After a rolling update, one surviving process may lead
  every source. A source that only some processes configure goes to one of those, even if that
  gives it more than its share.
- **The API scales on its own.** `--roles=api` processes need no lease and serve the same state.
- **The ceiling is the system DB.** Every change is written to the internal log in it. One
  Postgres primary's write rate is the limit that more walle processes cannot lift.

## Partitions are the parallelism limit

A pipeline can use at most `log.partitions` workers (default 16). A worker process beyond that
stands by: it is ready, holds nothing and takes a partition when one is freed. The partition
count is fixed when the log is created (changing it would move keys between partitions), so pick
it with headroom: 16 is the default, and 64 is fine for a large cluster.

Every source has its own `log.partitions` partitions (its
[namespace](/walle/concepts/internal-log/#namespaces)), and a pipeline reads only its source's. A
worker holds a pipeline's partition, not a source's: partition leases, epochs and the `walle-partition`
header use the logical index `0` to `log.partitions - 1`, the same before and after the upgrade
that introduced namespaces, so epochs continue across it. Two pipelines of different sources never
read the same entries, so adding a source adds no reading work to the other sources' workers.

## Leases and epochs

Each unit of work has a lease, a row in the system DB:

- one **reader lease** per source (`reader:<source>`), and
- one **partition lease** per pipeline and partition.

A lease names one holder, an expiry and an **epoch**. The holder renews the lease every
`renew_interval`. Only a lease that has expired, or that its holder released, can be taken. Each
grant raises the epoch, always above the highest epoch already recorded in the log's fencing
tables, so epochs only go up, even across a switch from `single` to `distributed` and back.

The epoch is what makes a lease safe. Every write a holder makes to the log (an append, a commit
of its position, parking a change) carries it, and the system DB refuses a write with an older
epoch than the one recorded. So a process that lost its lease without noticing, because it was
paused or cut off, cannot commit, park or append after the new holder has started. None of this
depends on the processes' clocks agreeing: each side uses one clock, and the lease expiry is
read on the system DB's clock.

A holder also stops on its own. It stops acting `safety_margin` before its lease would expire,
and it races every sink call against that deadline.

The system DB must run at its default isolation level, READ COMMITTED. The owner check relies on
it. Under REPEATABLE READ or SERIALIZABLE a race between an old and a new holder shows up as a
serialization error: still safe, but noisy.

## Failover times

The bound for a crash is `lease_ttl + renew_interval` (12 s with the defaults), plus the new
holder's start. Measured on Postgres 17 on a laptop with Docker Desktop, with `lease_ttl: 5s`
and `renew_interval: 1s` (so scale the crash and stall rows to your own `lease_ttl`; the
graceful rows do not depend on it):

| Event                                                                     | Time until the work is held again |
| ------------------------------------------------------------------------- | --------------------------------- |
| Reader killed (`kill -9`), the standby leads and streams                  | 5.7 s                             |
| Reader stopped with SIGTERM                                               | 0.5 to 0.8 s                      |
| Reader stalled (`SIGSTOP`), stale walsender terminated, the standby leads | 10.6 s                            |
| Worker killed (`kill -9`), its partitions move to others                  | about 5 s (4.3 to 5.5 s)          |
| Worker stopped with SIGTERM, its partitions move                          | about 25 ms                       |
| A worker's own stop after SIGTERM                                         | 23 to 156 ms                      |

The numbers are indicative: one host, noisy, not a benchmark. A graceful stop hands every lease
back at once, so use it for rolling updates and scale-in; a killed process costs one `lease_ttl`.

When a process joins, partitions move to it in about a second: a held partition that is
targeted to another member is released at its next tick boundary, never in the middle of a
batch. A stopping process withdraws from the cluster first, so the others take each lease it
hands back at once, even while one of its partitions is still finishing.

## What a reader takeover does

When a standby is granted a source's lease it fences the old leader's writer at the log, then
starts the source. The slot resumes from its last confirmed position, and the log drops what the
old leader had already appended. So the log has every change once, in order, across the failover.

The slot is a second lock. If the old leader is stalled or cut off rather than dead, its
walsender can keep the slot until Postgres's `wal_sender_timeout` (60 s by default) ends it. With
`sources[].takeover_terminate: true` (the default) the new leader, once it has held the lease
for `lease_ttl` and the slot is still held by the same stale backend, calls
`pg_terminate_backend` on that backend. That is the only action walle takes on a source besides
reading it, and it creates nothing there. Set it to `false` to wait for the timeout instead. In
`single` mode the setting is ignored.

If the slot is busy when a new leader starts, it retries (waits 1 s, doubling up to 30 s, and
terminates again where allowed). The wait for a slot that stays busy is at least 60 s, or
`lease_ttl + 5 s` if longer. A slot that stays busy past that escalates to a halted source (see
below): after 60 s plus twice `lease_ttl`, or 180 s with `takeover_terminate: false`.

## Backfills follow the reader

Backfills run in the process that leads the source, because they compare their snapshots with
the stream in memory. A new leader resumes them from their stored progress, as after a restart.
The `backfiller` role is a name only for now: it adds nothing to a process on its own. A stale
leader's late failure report is rejected in SQL, so it cannot end the new leader's backfill.

## Fatal errors halt, they do not cascade

In `single` mode a fatal error ends the process. In `distributed` mode that would hand the same
failing work to the next member, which would fail the same way. So the partition or the source
is **halted** on its holder instead: the holder keeps the lease, reports it, and retries after
30 s, backing off to 5 minutes. A panic in a partition's or a source's run halts it the same
way. A halted partition shows in `walle.cluster.partition.halted`, in the API and in the web UI. If the holder dies, the work moves and halts again elsewhere, and
nothing else on any process stops.

## Delivery guarantees across a handover

- `at_least_once`: the new owner starts at the committed position, so changes the old owner
  delivered but did not commit are delivered again. Order per key holds: one owner at a time, and
  the old owner's commits and parking writes are refused.
- `exactly_once`: the new owner's open fences the old session at the sink (a Kafka
  `transactional.id`, a NATS marker), and it reconciles with the log before it delivers.
- `at_most_once`: a change committed but not yet delivered when the partition moves is lost, as
  the guarantee allows.

**The residual.** Under `at_least_once`, a worker that freezes or is cut off for longer than
`lease_ttl - safety_margin` while it is writing a delivery can finish that write after another
worker has taken over and delivered newer changes of the same keys. The receiver then gets one
stale duplicate. Nothing is lost or invented, but a receiver that applies deliveries in arrival
order can keep the older version of a key.

walle narrows this. A webhook request is aborted mid-body when the lease is lost, and Kafka and
NATS records are checked against the lease before each produce or publish. What is left is a
request or record that was already handed to the HTTP stack or the client's buffers before the
loss. To make per-key order exact, reject stale deliveries at the receiver: every delivery carries
`walle-pipeline`, `walle-partition` and `walle-epoch` (the epoch is comparable only within one
pipeline's partition) and every change an `offset`. See
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries).
`exactly_once` and single mode are not affected by this case.

## Seeing the cluster

- `walle cluster status [--json]` lists every instance with its mode, the members of each scope,
  every lease with holder and epoch, and warnings: a source or partition nobody has held for two
  `lease_ttl`, members of one pipeline running different configs, instances in both modes.
- `GET /api/v1/cluster` returns the same as JSON. Source status has `leader` and `standbys`, and
  pipeline status has `assignment`, the holder of each partition. The web UI shows a cluster card
  on the overview, the leader on each source and an assignment table on each pipeline.
- `walle check --connect` reports the mode and fails when a live reader or worker instance runs
  in a different mode than this config. In distributed mode it also warns about sources and
  partitions nobody has held for two `lease_ttl`.
- [Metrics](/walle/operations/monitoring/#cluster-metrics): `walle.cluster.*` and
  `walle.reader.leader`.

`/readyz` is `200` for a standby reader, so a standby stays in a Service and a rolling update
proceeds. It does not mean the process leads or that the slot exists. To know who leads, read
`role_state` (`leader` or `standby`) in the `/readyz` body, or use `walle cluster status` or
`GET /api/v1/cluster`.

## Changing the config of a running cluster

Every process reads its own YAML, so give them all the same file. A rolling change works like a
rolling update: each partition has one owner at a time, whichever version it runs. Processes of
one pipeline that run different configs are reported (`walle.cluster.config_drift`, the
status command and the API), not blocked.

See also [Kubernetes](/walle/deployment/kubernetes/#splitting-roles) for a role-split layout,
[Upgrades](/walle/operations/upgrades/#single-to-distributed-and-back) for the move between modes
and [Tuning](/walle/operations/tuning/#system-db-connections) for sizing the system DB.
