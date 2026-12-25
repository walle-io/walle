---
title: Exactly once
description: How walle commits a pipeline's progress together with the sink's data, on Kafka and NATS, and why SQS, SNS and Redis do not offer it.
sidebar:
  order: 7
---

With `delivery: exactly_once`, walle writes each batch to the sink in one transaction together
with the pipeline's position, so records and progress become visible together or not at all. The
[Kafka](/walle/sinks/kafka/) and [NATS](/walle/sinks/nats/) sinks support it; `stdout`,
`webhook`, [SQS](/walle/sinks/sqs/), [SNS](/walle/sinks/sns/) and [Redis](/walle/sinks/redis/)
reject it at startup. Consumers must read only committed data, and a sink outage stops
the partition instead of parking changes per key.

Set it per pipeline with [`sink.delivery`](/walle/reference/configuration/#pipelinessink); each
sink's `transactions` block tunes it (Kafka
[`transactions`](/walle/reference/configuration/#pipelinessinkconfigtransactions), NATS
[`transactions`](/walle/reference/configuration/#pipelinessinkconfigtransactions-1)).

## The model

Per walle partition (a partition of walle's [internal log](/walle/concepts/internal-log/)),
walle keeps the sink's offset _K_ (the next log offset the sink has committed), a transaction
sequence _S_, and its own committed offset _W_, with `W <= K`. Each write:

1. opens (or reuses) a sink session for the partition, which fences any older session of the same
   partition;
2. reads _K_ and _S_ back from the sink and reconciles them with _W_;
3. writes the batch and the new position (_K_ := the batch's end, _S_ + 1) in one sink
   transaction;
4. commits it: data and position are stored together, or not at all;
5. only then commits _W_ := _K_ in walle's own log. A crash between 4 and 5 is repaired at the
   next start by `W := K`.

On Kafka the position is the consumer offset of a group on an offsets topic, committed in a Kafka
transaction (see [Kafka: Exactly once](/walle/sinks/kafka/#exactly-once)). On NATS it is an offset
marker message, the last message of a JetStream atomic batch (see
[NATS: Exactly once on NATS](/walle/sinks/nats/#exactly-once-on-nats)).

## Sinks without it

SQS and SNS have no transactions. Their FIFO targets drop a repeated `MessageDeduplicationId`
for 5 minutes, which is "no duplicate within 5 minutes", not exactly once, and it comes with
`at_least_once` on a FIFO queue or topic already. Redis could offer it with a Lua script that
appends a batch and an offset key together, but under Cluster that needs every stream and the
offset key in one hash slot; it is not built. On these sinks, dedup at the consumer on
`walle-idempotency-key`.

## What consumers must do

- **Kafka**: read with `isolation.level=read_committed`. Kafka's default, `read_uncommitted`, also
  shows the records of aborted transactions, which look like duplicates. A `read_committed`
  consumer sees each change at most once, in log order per key.
- **NATS**: filter out the offset markers (`walle.offsets.>` by default), for example with a
  consumer `filter_subject` of `cdc.>`.

Records carry the same `walle-idempotency-key` header as under `at_least_once`.

## Log identity

Every system DB has a log identity: a random UUID created with the log (by the migration for an
existing log) and never changed. It is the same for every namespace of that system DB, because
offsets are unique within one system DB. Each `exactly_once` commit carries it next to the
position: on Kafka in the commit metadata (`walle:3:<S>:<epoch>:<log id>`), on NATS in a version 2
offset marker (`log`). A restored backup has the identity of the DB it was taken from.

On start, before it delivers anything or moves walle's committed offset, the worker compares the
identity in the sink's position with the log's. (A group with no committed offset first joins at
the log start, as on every start; that skips nothing.) If they differ, the partition stops with `SinkLogMismatch`, because the
position belongs to another log (a new, moved or replaced system DB):

```text
pipeline {pipeline}, partition {partition}: the sink's committed position (offset {sink}) belongs to walle log {sink_log}, but this system DB's log is {walle_log} (a new, moved or replaced system DB); resuming at it would skip or misattribute entries; nothing was delivered. Give the pipeline a new sink position (Kafka: new `transactions.group_prefix` and `transactions.transactional_id_prefix`; NATS: a new `transactions.offsets_prefix`), then restart
```

This check comes before the divergence and log-end checks, since a mismatch explains both. A
position written before walle recorded identities has none. It is accepted only if the pipeline's
consumer group already had offsets in this log when the log gained its identity (the upgrade
case), and the next commit stamps it. Otherwise, once the divergence and log-end checks have
passed (an unidentified position past the log's end stops with `SinkAheadOfLog`, see
[A sink offset ahead of the log](/walle/deployment/single-container/#a-sink-offset-ahead-of-the-log)),
the partition stops with `SinkPositionUnidentified`:

```text
pipeline {pipeline}, partition {partition}: the sink's committed position (offset {sink}) was written before walle recorded log identities, and walle log {walle_log} did not hold this pipeline's offsets when it gained its identity (a new or replaced system DB); resuming at it could skip entries; nothing was delivered. Give the pipeline a new sink position (Kafka: new `transactions.group_prefix` and `transactions.transactional_id_prefix`; NATS: a new `transactions.offsets_prefix`), then restart
```

Neither error has an override: the remedy is a new sink position, as in
[Moving to Postgres later](/walle/deployment/single-container/#moving-to-postgres-later). A
restore from backup is not detected by identity; see
[Restoring](/walle/deployment/single-container/#restoring).

## Sink outages block the partition

Under `exactly_once` a failed transaction is never parked per key: the partition stops and
retries until the sink answers, so changes behind it wait. `on_failure.retry.max_attempts` does
not apply. Only rejected changes (too large, invalid topic or subject, authorization) go to the
[dead-letter queue](/walle/concepts/dlq/); `exhausted` decides what a rejected change means for
its key, as under `at_least_once`. Changes parked for those reasons are redelivered in
exactly-once transactions too.

## When a duplicate is still possible

walle never resolves a disagreement between the sink and its own state silently. The remaining
cases where a committed reader can see a change twice are narrow:

- the sink lost its position: Kafka offsets expired after the broker's
  `offsets.retention.minutes` (7 days by default) or the group was deleted, or a NATS marker was
  removed by stream limits or a purge. walle then starts at _W_ with a warning, and the changes
  between the sink's last commit and walle's (at most one batch) can be stored twice; on Kafka, so
  can a parked-change redelivery that committed just before.

Overlapping instances of one pipeline do not add a case: the newer instance fences the older one
at the sink and in walle's log, and its parking-store writes (parks and redelivery records) are
fenced against the newer instance's claim of the partition.

Run at most one walle instance per pipeline at a time: deploy with stop-before-start (on
Kubernetes, a Deployment with `strategy: Recreate` or `maxSurge: 0`, or a StatefulSet).

Switching an existing pipeline to `exactly_once` is safe: the sink has no position yet, so it
starts at walle's committed offset _W_, which is exact when nothing was in flight.

[Enrichment](/walle/concepts/enrichment/) is the one input that is read again on a retry.
A lookup reads the database as of delivery time (see
[Point in time](/walle/concepts/enrichment/#point-in-time)), so the enriched output can differ
between a failed attempt and its redelivery, while the idempotency keys stay the same. A
committed reader still sees each change once, enriched as of the attempt that committed.

## Replays

A [replay](/walle/operations/replay/) of a pipeline that delivers `exactly_once` stores each selected change once per replay,
across crashes and moves between instances. It runs the protocol above at a position of its own:
where the pipeline's names hold `{pipeline}`, the replay's hold `{pipeline}~{replay id}`, such as
`orders~rp-7-4f2a9c1e` (`~` cannot be part of a pipeline id). The pipeline's position, its Kafka producers
and its sessions are never read, moved or fenced, and two replays do not affect each other.

- **What it refuses.** Before it sends anything, the replay checks the sink's position under its
  name as the pipeline does, and also against its own range. A position of another log, without a
  log identity, behind the replay's committed cursor or outside its range fails the replay and
  moves nothing. Create the replay again: a new one has a new id, and so a new position.
- **After a restore or a new system DB.** The number in a replay id (`7`) starts over with the
  database, but the random part after it does not repeat, so a new replay never meets the
  position of an earlier one, nor reuses its idempotency keys. A replay that is in the backup keeps
  its id and goes on where the sink says it was. This is about replays only: the pipeline itself
  keeps its id, so after a restore it still needs a new sink position, as
  [Restoring](/walle/deployment/single-container/#restoring) describes.
- **A change the sink rejects** ends the replay at that change. The ones before it are stored, the
  ones after it are not, and nothing is parked.
- **Cancelling** does not wait for a transaction that is under way. It is aborted, unless its
  commit had already been sent: then its changes are stored although the replay's last cursor is
  before them.
- **Counts.** If an instance dies after the sink committed a transaction and before walle did, the
  next one finds its changes stored and goes on after them. They are missing from the replay's
  counts, because it is not known any more which were delivered and which filtered. That is at most
  one transaction per crash.
- **What stays.** The replay's position is left at the sink when it ends: a consumer group on
  Kafka, which expires with `offsets.retention.minutes`, and one marker subject per partition on
  NATS, which stream limits or a purge remove. If it is lost while the replay is still going on,
  the replay continues at its committed cursor with a warning, and at most one transaction can be
  stored twice. A resumed replay logs the same warning for a partition that no earlier run got to.

Permissions and stream subjects must cover these names: see
[Kafka](/walle/sinks/kafka/#exactly-once) and [NATS](/walle/sinks/nats/#exactly-once-on-nats).

## Cost

Kafka uses one transactional producer, with its own connections to the brokers, per walle
partition per `exactly_once` pipeline. On both sinks each transaction carries one batch, so
throughput depends on batch size more than under `at_least_once`.
