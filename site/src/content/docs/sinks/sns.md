---
title: Amazon SNS
description: Publish one SNS message per change to a standard or FIFO topic, with at-least-once or at-most-once delivery and per-key order on FIFO topics.
sidebar:
  order: 6
---

`kind: sns` publishes one [Amazon SNS](https://aws.amazon.com/sns/) message per change, with
`PublishBatch` (the binary's default `sns` feature, built on the AWS SDK for Rust). Every option,
with its values and default, is in the configuration reference under
[Sink `sns`](/walle/reference/configuration/#sink-sns). It works like the [SQS](/walle/sinks/sqs/)
sink: the message layout, waves, in-sink retries, credentials, IAM setup and error handling are
shared, and this page covers what differs. Read the SQS page for the details.

```yaml
pipelines:
  - id: orders-to-sns
    source: main
    sink:
      kind: sns
      delivery: at_least_once
      config:
        topic_arn: "arn:aws:sns:eu-west-1:123456789012:cdc.fifo"
```

walle never creates a topic or a subscription: create them first. `delivery` is `at_least_once`
(default) or `at_most_once`; `exactly_once` is refused at startup.

## Config

- `topic_arn` is the topic's ARN, `arn:<partition>:sns:<region>:<account>:<name>`. A topic is FIFO
  when its name ends in `.fifo`.
- `region`, when set, must equal the region in the topic ARN: a mismatch stops walle at startup
  (and `walle check --connect` reports a Fail), naming both. Without it the region is the one in
  the ARN. walle never asks the instance metadata service for a region.
- `endpoint_url`, `max_in_flight`, `max_attempts`, `request_timeout_ms` and `connect_timeout_ms`
  are as for SQS. `endpoint_url` applies to SNS only; STS and the credential providers never use
  it.
- `max_message_bytes` defaults to and is capped at 262,144 (256 KiB, the SNS limit). It bounds one
  message and one request. A topic whose maximum was raised above 256 KiB is not used: the cap
  stays 262,144.
- The client is built at the first delivery, so an unreachable SNS endpoint is a retryable
  failure, not a startup error.

## Target and routing

The target is a fixed `topic_arn`. A CEL `route.topic_arn` chooses another topic for a change;
`route.message_group_id` and `route.attributes` shape the message (see
[Filtering and routing](/walle/concepts/routing/#route)). There are no name templates, for the
reasons given on the SQS page.

- A routed `topic_arn` must be a valid ARN. One in a region other than the sink's client is Fatal
  for that change, naming both regions.
- A `route.message_group_id` on a standard topic is Fatal for that change: SNS rejects a message
  group there.
- A key routed to several topics keeps its order, and a request never mixes topics.

## Message

The same as [SQS](/walle/sinks/sqs/#message): payload v1 JSON as the body (with the U+FFFE and
U+FFFF escape), and the `String` attributes `walle-idempotency-key`, `walle-op`, `walle-source`
and `walle-payload-version`, plus `walle-pipeline`, `walle-partition` and `walle-epoch` on a fenced
delivery and `traceparent` inside a sampled trace. The cap is 10 attributes, so `route.attributes`
may add at least two. Subscribers can use the attributes in filter policies (`walle-op`,
`walle-source`) and, with payload-based filtering, the body.

**Replays.** A [replayed](/walle/operations/replay/) message has the attribute `walle-replay-id` in
place of `walle-epoch`, so the count stays the same, and its `walle-idempotency-key` is the replay's
own. The replay's epoch and the live idempotency key are only in the body, as `replay.epoch` and
`replay.of`. A consumer that rejects by epoch must accept a message without `walle-epoch` and leave its highest
epoch as it is. A FIFO topic
does not drop a replayed message as a duplicate of the live one, because the deduplication id is that
new key. See [Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages).

**What subscribers see.** With raw message delivery enabled on an SQS subscription, the queue
gets the body and the attributes exactly as published. Without it, SNS wraps the message in its
JSON envelope and the attributes move into it. For an SNS-to-SQS fan-out, enable raw delivery. Only SQS
queues can subscribe to a FIFO topic: a FIFO queue keeps the per-group order, and a standard queue
subscriber gets best-effort order and at-least-once delivery.

## FIFO and standard topics

- **FIFO** (`.fifo`). Each message carries `MessageGroupId` (the change's key token, or
  `route.message_group_id`) and `MessageDeduplicationId` (the idempotency key). SNS drops a message
  whose id it accepted in the last 5 minutes (a fixed window), so a redelivery inside it is not
  published twice. Messages of one key stay in order through the topic and to FIFO subscribers.
- **Standard**. No group and no dedup id: messages are at least once and **not ordered, not even
  those of one key**. Subscribers dedup on `walle-idempotency-key`. `walle check --connect`
  warns.

## Delivery modes

Waves, per-key stop-and-wait, the in-sink retry with the fence check, `at_most_once` tombstoning
and the hot-key cost are all as on the SQS page under
[Delivery modes](/walle/sinks/sqs/#delivery-modes). A publish that SNS accepts is not a delivery
to subscribers: SNS then delivers to each subscription on its own terms, with its own retries and
dead-letter queues. A topic without confirmed subscriptions accepts and drops messages, which is
why the check looks for them.

## Errors

As on the SQS page, with SNS's codes: a per-entry failure with `SenderFault` is fatal, a missing
topic (`NotFound`) is retryable, `AuthorizationError`, `AccessDenied` and KMS access errors are
retryable and logged at `error`, and throttling, 5xx and timeouts retry in-sink up to
`max_attempts` before the worker's retry. A message over `max_message_bytes`, a bad attribute or a
bad group id is fatal for that change.

## Credentials and IAM

Credentials are the default chain, `auth.profile` and `auth.assume_role`, exactly as for
[SQS](/walle/sinks/sqs/#credentials). The permissions on the topic:

| permission                                         | needed for                                                   |
| -------------------------------------------------- | ------------------------------------------------------------ |
| `sns:Publish` on the topic                         | publishing (one permission covers `PublishBatch`)            |
| `sns:GetTopicAttributes` on the topic              | optional: `walle check --connect` reads the topic's settings |
| `kms:GenerateDataKey` and `kms:Decrypt` on the key | publishing to a topic with SSE-KMS (a customer managed key)  |

## `walle check --connect`

Reports per SNS pipeline:

- `connect`: the region resolves, credentials resolve and, when STS answers within 2 seconds, the
  caller (otherwise "identity unknown", still Ok).
- `topic`: FIFO or standard, `SubscriptionsConfirmed` and `KmsMasterKeyId`. A topic that does not
  exist is a Fail; without `sns:GetTopicAttributes` it is a Warn.
- `subscriptions`: Warn when the topic has no confirmed subscription (published messages are
  dropped), Ok with the count otherwise.
- `order`: Ok for a FIFO topic, Warn for a standard one.

See the [CLI reference](/walle/reference/cli/#walle-check). Moto reports `SubscriptionsConfirmed`
as 0 for queue subscriptions, so against an emulator the Warn is expected.
