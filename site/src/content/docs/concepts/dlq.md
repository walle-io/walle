---
title: Dead-letter queue
description: Parked and dead changes, what operators can do with them, and the tombstones they leave.
sidebar:
  order: 5
---

walle's dead-letter queue is the set of a pipeline's parked changes: those being retried
(`retrying`) and those that ran out of attempts (`dead`). Operators can retry them, skip them or
discard them, and every change that leaves a pipeline undelivered leaves a tombstone saying why.
The queue lives in the system DB, so it can be inspected and acted on whether or not walle is
running.

How changes get parked, retried and declared dead is set per pipeline by `on_failure`, see
[Delivery and failure handling](/walle/concepts/delivery/) and
[`pipelines[].on_failure`](/walle/reference/configuration/#pipelineson_failure).

## Parked changes

A parked change is a copy of the change, kept in `walle.parked` with its partition, offset, key,
status, attempts, next attempt and last error. Later changes of its key wait behind it, so order
per key holds.

- With `exhausted: block`, a dead change keeps blocking its key until it is retried or removed.
- With `exhausted: skip`, later changes of the key flow past a dead change, and retrying it
  delivers it after them; `walle dlq retry` prints a warning saying so.

A [replay](/walle/operations/replay/) parks nothing and leaves parked changes alone. A change it cannot
deliver ends the replay instead.

## What an operator can do

The [`walle dlq`](/walle/reference/cli/#walle-dlq) commands act straight on the system DB. Every
command takes the pipeline id and the config file (for `system_db` and the pipeline's settings):

| Command                                                              | Does                                                        |
| -------------------------------------------------------------------- | ----------------------------------------------------------- |
| [`walle dlq list`](/walle/reference/cli/#walle-dlq-list)             | shows parked changes, oldest first                          |
| [`walle dlq retry`](/walle/reference/cli/#walle-dlq-retry)           | retries now: attempts reset, due immediately                |
| [`walle dlq skip`](/walle/reference/cli/#walle-dlq-skip)             | gives up on changes, reason `skipped_by_operator`           |
| [`walle dlq discard`](/walle/reference/cli/#walle-dlq-discard)       | gives up on changes, reason `discarded_by_operator`         |
| [`walle dlq tombstones`](/walle/reference/cli/#walle-dlq-tombstones) | shows what left the pipeline undelivered, most recent first |

```sh
walle dlq list --pipeline users-to-hook --status dead --limit 1000
walle dlq retry --pipeline users-to-hook --id 12 --id 15
```

`--all-dead` in place of the ids retries every dead change of the pipeline, however old, without
asking. Read [Before you retry](/walle/operations/dlq/#before-you-retry) first.

`walle dlq retry` makes changes due at the CLI host's clock; if that host's clock runs ahead of
the walle host's, the retry starts that much later. Commands exit non-zero on any error (unknown
pipeline, unreachable system DB); with `--json`, only the JSON goes to stdout, logs go to stderr.

The same operations are in the management API, with roles and an audit log: see for example
[list parked changes](/walle/reference/api/#tag/dlq/GET/api/v1/pipelines/{pipeline}/dlq) and
[retry](/walle/reference/api/#tag/dlq/POST/api/v1/pipelines/{pipeline}/dlq/retry). The web UI has a page for them too.

## Tombstones

Every change that leaves a pipeline undelivered leaves a tombstone (no payload) in
`walle.discarded`, which records why:

| reason                  | meaning                                                                                                         |
| ----------------------- | --------------------------------------------------------------------------------------------------------------- |
| `discarded_old`         | purged to make room under `discard: old`                                                                        |
| `expired`               | dead for longer than `limits.max_age`                                                                           |
| `at_most_once_failed`   | delivery failed under `sink.delivery: at_most_once` (never retried)                                             |
| `skipped_by_operator`   | removed with `walle dlq skip`                                                                                   |
| `discarded_by_operator` | removed with `walle dlq discard`                                                                                |
| `transform_failed`      | the transform failed under `sink.delivery: at_most_once` (see [Transforms](/walle/concepts/transforms/#errors)) |
| `transform_skipped`     | the transform failed with `on_transform_error: skip`                                                            |

## Under exactly once

Under `delivery: exactly_once` a sink outage is not parked per key: the partition stops and
retries until the sink answers. Only rejected changes (too large, invalid topic or subject,
authorization) go to the dead-letter queue, and they are redelivered in exactly-once transactions
too. See [Exactly once](/walle/concepts/exactly-once/).
