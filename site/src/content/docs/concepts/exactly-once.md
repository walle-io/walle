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

## Cost

Kafka uses one transactional producer, with its own connections to the brokers, per walle
partition per `exactly_once` pipeline. On both sinks each transaction carries one batch, so
throughput depends on batch size more than under `at_least_once`.
