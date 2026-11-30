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
  and [NATS](/walle/sinks/nats/) sinks do; `stdout` and `webhook` reject it at startup. It works
  differently from the other two, see [Exactly once](/walle/concepts/exactly-once/).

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

## Values and checks

Durations take `500ms`, `1s`, `10m`, `7d`; sizes take plain bytes or `64KiB`, `256MiB`.
`max >= initial > 0`, `max_attempts >= 1`, `max_messages >= 1` and `max_bytes >= 1KiB` are
checked at startup.

## Transform errors

A change can also fail before it reaches the sink, when a pipeline's filter, route or column rule
cannot be applied to it. Those are handled by `on_transform_error`, see
[Filtering and routing](/walle/concepts/routing/#errors).
