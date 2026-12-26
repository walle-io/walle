---
title: Delivery and failure handling
description: Delivery guarantees, retries, dead changes and the limits on what a pipeline parks.
sidebar:
  order: 3
---

Each pipeline promises one delivery guarantee: at least once (the default), at most once, or
exactly once with a sink that supports transactions. A change the sink fails to take is parked
and retried with backoff, in order per key, until it is delivered or goes dead. The `on_failure`
block decides how long walle retries, what a dead change does to its key, and how much a pipeline
may park.

Both settings are per pipeline: `sink.delivery` and an optional `on_failure` block. The keys are
in the configuration reference under
[`pipelines[].sink`](/walle/reference/configuration/#pipelinessink) and
[`pipelines[].on_failure`](/walle/reference/configuration/#pipelineson_failure).

```yaml
pipelines:
  - id: users-to-hook
    source: main
    sink:
      kind: webhook
      delivery: at_least_once
      config: { url: http://localhost:9000/hook }
    on_failure: # all optional; the values shown are the defaults
      retry: { initial: 1s, max: 10m, max_attempts: null }
      exhausted: block
      limits: { max_messages: 100000, max_bytes: 256MiB, max_age: null }
      discard: block
```

## Delivery guarantee

`sink.delivery` is `at_least_once` (default), `at_most_once` or `exactly_once`.

- **`at_least_once`**: a failed change is retried until it is delivered or goes dead. A change can
  reach the sink more than once, so every sink gives receivers an idempotency key that is the same
  on every redelivery.
- **`at_most_once`**: a failed change is dropped (tombstoned), never retried. With a sink that
  takes a batch all or nothing (the webhook sink), any failure drops the whole batch.
- **`exactly_once`**: needs a sink that supports transactions: the [Kafka](/walle/sinks/kafka/)
  and [NATS](/walle/sinks/nats/) sinks do; `stdout`, `webhook`, [SQS](/walle/sinks/sqs/),
  [SNS](/walle/sinks/sns/) and [Redis](/walle/sinks/redis/) reject it at startup. It works
  differently from the other two, see [Exactly once](/walle/concepts/exactly-once/). With
  [enrichment](/walle/concepts/enrichment/), the enriched output can differ between a
  failed attempt and its redelivery, since each attempt reads the database at that time; the
  idempotency keys stay the same.

What each sink guarantees:

| sink    | `at_least_once`                                                                               | `at_most_once`              | `exactly_once` |
| ------- | --------------------------------------------------------------------------------------------- | --------------------------- | -------------- |
| stdout  | a change may be printed twice after a retry                                                   | a failed change is dropped  | no             |
| webhook | a batch may be posted twice; the receiver dedups on `idempotency-key`                         | a failed batch is dropped   | no             |
| Kafka   | a record may be produced twice after a retry                                                  | a failed record is dropped  | yes            |
| NATS    | no duplicate inside the stream's `duplicate_window` (`Nats-Msg-Id`), twice past it            | a failed publish is dropped | yes            |
| SQS     | FIFO: no duplicate within 5 minutes (`MessageDeduplicationId`); standard: may be stored twice | a failed message is dropped | no             |
| SNS     | FIFO: no duplicate within 5 minutes; standard: may be published twice                         | a failed message is dropped | no             |
| Redis   | an unknown outcome is redelivered as a second entry; dedup on `walle-idempotency-key`         | a failed entry is dropped   | no             |

Order per key holds on every sink except standard SQS queues and standard SNS topics, which do not
order messages at all. A `route` that splits one key across targets (topics, subjects, queues,
streams or paths) breaks per-key order on any sink: see [Ordering](/walle/concepts/routing/#ordering).
See each sink's page.

## Retries

A failed change is parked and retried with exponential backoff from `retry.initial` up to
`retry.max` (about 15 % jitter). After `max_attempts` delivery attempts it goes **dead**; `null`
or omitted retries forever.

Later changes of the same key wait behind a parked change, so order per key holds.

## Dead changes

`exhausted` says what a dead change means for its key:

- `block` (default) keeps a dead change blocking its key until an operator retries or removes it
  (see [Dead-letter queue](/walle/concepts/dlq/));
- `skip` lets later changes of the key flow past it.

A dead change under `exhausted: block` keeps collecting its key's later changes behind it. A busy
key can so fill the limits by itself and, under `discard: block`, hold back the whole pipeline:
watch `walle dlq list --status dead`.

## Limits on parked changes

`limits` bounds the pipeline's parked changes:

- `max_messages` and `max_bytes` cap how many changes, and how many bytes, may be parked.
- `max_age` applies to dead changes only and deletes them once they have been dead that long
  (counted from when they went dead, not from when they were parked); omitted or `null` means
  they never expire.

`discard` says what happens when a limit is reached:

- `block` (default) stops advancing the partition until there is room (backpressure). Under
  `block`, one batch whose failures alone exceed a limit is parked only once the pipeline's parked
  store is empty; until then its partition waits.
- `old` deletes the pipeline's oldest parked changes to make room.

Every deleted change leaves a tombstone (no payload) in `walle.discarded`; the
[dead-letter queue](/walle/concepts/dlq/#tombstones) page lists the reasons.

Parked changes are not part of the internal log and keep these limits of their own. The log
itself is bounded separately, by [retention and backlog limits](/walle/concepts/retention/).

## Replays

A [replay](/walle/operations/replay/) sends a stored range of the log again, with the `delivery` of
the sink it goes to:

- **`at_least_once`**: a sink outage is retried for as long as it lasts. A crash repeats at most one
  batch per partition.
- **`at_most_once`**: the first change that does not arrive ends the replay as `failed`, also in an
  outage. A crash can lose one batch per partition. What was lost is counted as `undelivered`.
- **`exactly_once`**: each selected change is stored once per replay, at a position of the replay's
  own (see [Exactly once](/walle/concepts/exactly-once/#replays)).

A replay parks nothing: a change that cannot be delivered ends it. Within a replay each key is in
order. **Between a replay and live delivery there is no order**, so a receiver can get an old change
of a key after a newer one. "Apply by offset and output index" below protects it; the epoch does not,
because a replay sends no `walle-epoch`. To repair a receiver that lost or spoiled changes, reset its
stored offsets for those keys first, and replay up to now: see
[If the consumer applies state](/walle/operations/replay/#if-the-consumer-applies-state).

## Per-key order and stale deliveries

Under `at_least_once` a receiver sees every change of a key in order, with repeats: after a
failure, a retry or a restart, a change can come again. In distributed mode there is one more
case. If a worker freezes or is cut off for longer than `lease_ttl - safety_margin` while it is
writing a delivery, another worker takes over its partitions and redelivers from the last
committed offset. When the frozen worker resumes, it can still finish the write it had started.
The receiver then gets a stale copy of changes it already has, after newer changes of the same
keys.

walle commits and parks nothing after it loses a partition, so a stale copy is always a duplicate:
no change is lost and none is invented. But a receiver that applies deliveries in arrival order
can keep the older version of a key until that key changes again, or for good if it never does.

What walle does about it:

- **Webhook**: walle checks the partition's lease before every 64 KiB of the request body, and
  the request has an explicit `Content-Length`. A request cut off by a lost lease is shorter than
  it announced, so the receiver never sees a complete request. The residual is a request whose last
  chunk was already handed to the HTTP stack before the loss: it can still complete late. The HTTP
  stack buffers at most about 448 KiB, and the kernel's send and receive buffers add to that.
- **Kafka and NATS, `at_least_once`**: walle checks the lease before each record is produced or
  published. Records already in the client's buffers before the loss (librdkafka, async-nats) can
  still be flushed after a resume.
- **SQS, SNS and Redis, `at_least_once`**: walle checks the lease before every request or
  pipeline, and before every in-sink retry of an SQS or SNS request. A request already on the wire
  when the lease is lost can still be accepted. These sinks keep no client-side buffer that could
  flush later, and the Redis client's own retries are off.
- **`exactly_once`** is not affected: the sink fences the stale writer.
- **Single mode** is not affected by the stale-duplicate case: one process owns every partition.
  It still gets what this section adds: the `walle-pipeline`, `walle-partition` and `walle-epoch`
  headers (the epoch is the process's own), each change's `offset`, a webhook body streamed with
  an explicit `Content-Length`, and webhook config headers that walle sets (`walle-*` and the
  others listed under [Routing](/walle/sinks/webhook/#routing)) rejected at startup.

### Make order exact at the receiver

Every delivery carries its pipeline, its partition and the owner's epoch, and every change carries
its log offset. Partition leases are per pipeline, so the epoch rises with every takeover of one
pipeline's partition: a stale delivery always has a lower epoch than the one that replaced it, but
epochs of different pipelines (or partitions) are unrelated. Use one of these:

- **Reject by epoch.** Keep the highest `walle-epoch` seen per (`walle-pipeline`,
  `walle-partition`). Reject a delivery whose epoch is lower, with HTTP 409 for a webhook. This
  drops every stale delivery. Keyed by partition alone, it would reject genuine deliveries of a
  second pipeline posting to the same receiver. Accept a delivery without `walle-epoch`: it is a
  [replay's](/walle/operations/replay/#recognise-replayed-messages), and says nothing about the
  highest epoch.
- **Apply by offset and output index.** Keep, per (`walle-pipeline`, key), the
  `(offset, output_index)` of the last change applied, where the key is the change's `source_id`,
  `namespace`, `table` and primary `key`. Apply a change only if its `(offset, output_index)` is
  greater, compared lexicographically, an absent `output_index` being 0. The outputs of one
  [fanned-out](/walle/concepts/transforms/#fan-out) change share its offset and differ only in
  `output_index`: compared by `offset` alone, every output after the first would be dropped. The
  offset is the change's position in its source's stream of that partition (from payload v1).
  Every pipeline of a source sees the same offset for a change, other sources number their
  streams independently, and entries written before migration `0017` share one numbering across
  sources (see [the shared range](/walle/concepts/internal-log/#the-shared-range)), so the offset
  alone is not unique to a key. It never goes down for a key, across that upgrade too. This also
  makes ordinary `at_least_once` repeats harmless, and a
  [replay](/walle/operations/replay/#order-against-live-delivery), whose
  changes keep the offset they had live.

| sink        | pipeline                        | partition                        | epoch                        | offset                                | output index                                                              |
| ----------- | ------------------------------- | -------------------------------- | ---------------------------- | ------------------------------------- | ------------------------------------------------------------------------- |
| webhook     | `walle-pipeline` request header | `walle-partition` request header | `walle-epoch` request header | `offset` of each element of `changes` | `output_index` of each element of `changes`                               |
| Kafka, NATS | `walle-pipeline` record header  | `walle-partition` record header  | `walle-epoch` record header  | `offset` in the value                 | `output_index` in the value, and the `walle-output-index` header          |
| SQS, SNS    | `walle-pipeline` attribute      | `walle-partition` attribute      | `walle-epoch` attribute      | `offset` in the body                  | `output_index` in the body                                                |
| Redis       | `walle-pipeline` entry field    | `walle-partition` entry field    | `walle-epoch` entry field    | `offset` in the `payload` field       | `output_index` in the `payload` field, and the `walle-output-index` field |

`output_index` and `walle-output-index` are present only when the index is above 0.

A 409 does not hurt walle. The stale owner treats it as a fatal error but cannot park the change,
because its lease is gone, so nothing changes. The new owner never sees the 409 from a receiver
scoped this way: its epoch is the highest for its (pipeline, partition). See
[Scaling out](/walle/concepts/scaling/#delivery-guarantees-across-a-handover) and
[Known limitations](/walle/limitations/#distributed-mode).

## Values and checks

Durations take `500ms`, `1s`, `10m`, `7d`; sizes take plain bytes or `64KiB`, `256MiB`.
`max >= initial > 0`, `max_attempts >= 1`, `max_messages >= 1` and `max_bytes >= 1KiB` are
checked at startup.

## Transform errors

A change can also fail before it reaches the sink, when a pipeline's filter, route, column rule or
enrichment `join_on` cannot be applied to it, or a `required` enrichment finds no row. Those are handled by `on_transform_error`, see
[Transforms](/walle/concepts/transforms/#errors).
