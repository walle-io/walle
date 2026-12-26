---
title: Amazon SQS
description: Send one SQS message per change to a standard or FIFO queue, with at-least-once or at-most-once delivery and per-key order on FIFO queues.
sidebar:
  order: 5
---

`kind: sqs` sends one [Amazon SQS](https://aws.amazon.com/sqs/) message per change, with
`SendMessageBatch` (the binary's default `sqs` feature, built on the AWS SDK for Rust). Every
option, with its values and default, is in the configuration reference under
[Sink `sqs`](/walle/reference/configuration/#sink-sqs). The [SNS](/walle/sinks/sns/) sink shares
its credentials, message layout and error handling, and everything on this page about those
applies to it too.

```yaml
pipelines:
  - id: orders-to-sqs
    source: main
    sink:
      kind: sqs
      delivery: at_least_once
      config:
        queue_url: "https://sqs.eu-west-1.amazonaws.com/123456789012/cdc.fifo"
```

walle never creates, alters or purges a queue: create it first. `delivery` is `at_least_once`
(default) or `at_most_once`; `exactly_once` is refused at startup (see
[Delivery modes](#delivery-modes)).

## Config

- `queue_url` is the queue's URL, `https://` or `http://`. A queue is FIFO when the last path
  segment of its URL ends in `.fifo`.
- `region`, when set, must equal the region in the queue URL: a mismatch stops walle at startup
  (and `walle check --connect` reports a Fail), naming both. Without `region` the region is the
  one inside the queue URL; only a URL that carries none (an emulator, a custom endpoint) falls
  back to the environment and profile (`AWS_REGION`, `AWS_DEFAULT_REGION`, the profile's
  `region`). walle never asks the instance metadata service (IMDS) for a region.
- `endpoint_url` points the SQS client at an `http://` or `https://` endpoint: an emulator, a VPC
  endpoint or a FIPS endpoint. It applies to SQS only. Credential providers and STS never use it
  (see [Credentials](#credentials)).
- `max_message_bytes` (default and maximum 1,048,576, the service limit) bounds one message and
  one request. Lower it when the queue's `MaximumMessageSize` is lower: `walle check --connect`
  warns when it is above.
- `max_in_flight` (default 16) is the number of batch requests in flight in one delivery.
  `max_attempts` (default 3) is the number of attempts per request (see
  [Errors](#errors)). `request_timeout_ms` (10 s) and `connect_timeout_ms` (5 s) bound one attempt.
- The client is built at the first delivery, not at startup, so an unreachable SQS endpoint or a
  broken credential chain is a retryable failure, parked and retried under `on_failure`. What
  startup does check: the config, and that some region source exists (a `region`, a region inside
  the queue URL, `AWS_REGION` or `AWS_DEFAULT_REGION`, or a profile).
- Every block rejects unknown fields. Config errors name the field. Secrets
  (`assume_role.external_id`, credentials inside a URL) never appear in logs, errors or `Debug`.

## Target and routing

The target is a fixed `queue_url`. A CEL `route.queue_url` chooses another queue for a change, and
`route.message_group_id` and `route.attributes` shape the message (see
[Filtering and routing](/walle/concepts/routing/#route)). There are no name templates: queue names
allow only letters, digits, `-` and `_`, so a `{schema}.{table}` template would fail for common
table names, and a route expression can map them on purpose.

- A routed `queue_url` must be a valid queue URL. One that names a region other than the sink's
  client is Fatal for that change (it goes to the dead-letter queue, naming both regions): one sink
  sends to one region.
- A key routed to several queues keeps its order: the sink works through a batch in waves (see
  [Delivery modes](#delivery-modes)), and a request never mixes queues (the entries of a wave are
  split by queue and sent as separate requests).
- A route that reads row values can split one key across queues; walle warns at startup (see
  [Ordering](/walle/concepts/routing/#ordering)).

## Message

The body is the change as payload v1 JSON, byte-identical to the [Kafka](/walle/sinks/kafka/)
value (see the [webhook payload](/walle/sinks/webhook/#payload) for its fields), with one escape:
SQS and SNS refuse U+FFFE and U+FFFF, which Postgres `text` can hold, so inside JSON strings they
are written as `\ufffe` and `\uffff`. The JSON parses to the same value. A body with any other
character outside the XML 1.0 set cannot be sent and is Fatal.

**Attributes.** Every message carries `String` attributes named like the Kafka headers, with the
same values:

| attribute                                          | when                              |
| -------------------------------------------------- | --------------------------------- |
| `walle-idempotency-key`                            | always (32 hex characters)        |
| `walle-op`                                         | always                            |
| `walle-source`                                     | always                            |
| `walle-payload-version`                            | always (`1`)                      |
| `walle-pipeline`, `walle-partition`, `walle-epoch` | on a fenced delivery (the worker) |
| `traceparent`                                      | inside a sampled trace            |

The set is capped at these eight because SQS rejects a message with more than 10 attributes, and
SNS silently drops one with more than 10 for raw-delivery SQS subscriptions. That leaves at least
two for `route.attributes`; a route that would exceed 10 in all is Fatal for that change. For the
same reason `walle-schema-version`, `walle-origin` and `walle-backfill-id` are not attributes: the
payload has `schema_version` and `origin`. The payload has an `offset` field under a fenced
delivery, as on Kafka.

`route.attributes` names are 1 to 256 characters of letters, digits, `_`, `.` and `-`, not
starting or ending with `.`, without `..`, and not starting with `aws.`, `amazon.` or `walle-`
(any case) nor equal to `traceparent`. A value must be non-empty and use only characters SQS
accepts. A violation is Fatal for that change.

A message counts its body plus, for every attribute, the name, the type (`String`) and the value,
as AWS does. A change over `max_message_bytes` is Fatal, naming the size and the limit. There is
no S3 offload for large messages.

**Stale messages after a takeover.** In distributed mode, walle checks the partition's lease
before every request, and again before each in-sink retry. A request already on the wire when the
lease was lost can still be accepted after the new owner has sent newer messages of the same
keys. That is a duplicate, never a loss. Consumers that need exact per-key order on a standard
queue keep the highest `walle-epoch` per (`walle-pipeline`, `walle-partition`), or apply a change
only if its `(offset, output_index)` is greater than the last applied for the key, compared
lexicographically, an absent `output_index` being 0. See
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries).

**Replays.** A [replayed](/walle/operations/replay/) message has the attribute `walle-replay-id` in
place of `walle-epoch`, so the count stays the same, and its `walle-idempotency-key` is the replay's
own. The replay's epoch and the live idempotency key are only in the body, as `replay.epoch` and
`replay.of`. A consumer that rejects by epoch must accept a message without `walle-epoch` and leave its highest
epoch as it is. A FIFO queue
does not drop a replayed message as a duplicate of the live one, because the deduplication id is that
new key. See [Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages).

## FIFO and standard queues

- **FIFO** (`.fifo`). Each message carries `MessageGroupId`, the change's key token (26 lowercase
  base32 characters, the first 16 bytes of the `blake3` of the change's group key), so every key is
  its own message group: one key's messages stay in order, different keys are parallel. A
  `route.message_group_id` (1 to 128 characters of letters, digits and punctuation) replaces it.
  Each message also carries `MessageDeduplicationId`, the idempotency key. SQS ignores a message
  with an id it accepted in the last 5 minutes (the dedup window, fixed by the service), so a
  redelivery inside the window is not stored twice. Past it, a redelivered change is stored again,
  as under `at_least_once` anywhere.
- **Standard**. No group and no dedup id. Messages are at least once and **not ordered, not even
  those of one key**. Consumers dedup on `walle-idempotency-key`. `walle check --connect` warns
  about a standard queue; use a FIFO queue when order matters.

## Delivery modes

- **`at_least_once`.** Delivery runs in waves: wave _n_ holds the _n_-th change of every key in the
  batch, packed into requests of at most 10 entries and `max_message_bytes`. A key's next change
  is sent only after its previous one was accepted, and a failed key stops (its later changes are
  reported retryable and not sent). Each entry has its own outcome, from the response's
  `Successful` and `Failed` lists. Up to `max_in_flight` requests run at once. The reason for
  stop-and-wait is that batch APIs give no ordering across a partial failure, a timeout or a
  dedup. The cost: a key with _k_ changes in one batch takes _k_ round trips, one per change of the key, so a hot key is slow.
  - Inside one delivery, a whole request that failed with throttling, a 5xx, a timeout or a
    connection error is sent again, up to `max_attempts` attempts with jittered backoff. The
    delivery fence is checked before every attempt and after waiting for an in-flight slot, so a
    worker that lost its lease sends nothing more. The SDK's own retries are off, for that reason.
    Each retry increments `walle.sink.request.retries` (see
    [Monitoring](/walle/operations/monitoring/)). A per-entry failure is not retried here: it goes
    back to the worker's parking.
  - A FIFO queue stores no duplicate within 5 minutes of the first copy, which covers a lost
    response retried at once. A standard queue can store a message twice.
- **`at_most_once`.** The same path without parking: a failed change is tombstoned
  `at_most_once_failed` instead of retried. A request that timed out may still have been accepted.
- **`exactly_once`** is refused at startup. SQS has no transactions, and FIFO dedup is a fixed
  5-minute window, which is "no duplicate within 5 minutes", not exactly once. A FIFO `at_least_once`
  queue already gives that.

## Errors

| condition                                                                                                      | class                                                             |
| -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| message over `max_message_bytes`; bad attribute or route value; bad `message_group_id`; bad routed `queue_url` | fatal, that change only                                           |
| routed `queue_url` in another region than the client                                                           | fatal, that change only                                           |
| per-entry failure with `SenderFault` true (a validation error SQS rejects the message for)                     | fatal                                                             |
| per-entry failure with `SenderFault` false                                                                     | retryable                                                         |
| throttling, 5xx, timeout, connection failure of a whole request                                                | retryable, sent again in-sink up to `max_attempts` first          |
| queue does not exist                                                                                           | retryable (it may be created)                                     |
| `AccessDenied`, KMS access errors (`kms:GenerateDataKey`, `kms:Decrypt`)                                       | retryable, logged at `error` (rate limited): an operator fixes it |
| no credentials, no region at first use                                                                         | retryable, logged at `error`                                      |

Permission and key errors are retried and logged rather than parked as dead, because only a
person can fix them and dead-parking every change would turn them into dead-letter work. A
per-entry `Failed` carries the AWS code in the log and in the change's error.

## Credentials

walle's config holds no keys. The sink uses the AWS default credential chain, without any IMDS
region lookup:

- environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`);
- a shared config or credentials profile, including SSO and `credential_process`;
- a web identity token (**IRSA** on EKS, `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`);
- **EKS Pod Identity** and ECS container credentials;
- EC2 instance credentials.

On top of the chain, `auth.profile` selects a named profile, and `auth.assume_role`
(`role_arn`, `external_id`, `session_name`, `duration_s`) assumes a role with the base
credentials.

```yaml
config:
  queue_url: "https://sqs.eu-west-1.amazonaws.com/123456789012/cdc.fifo"
  auth:
    assume_role:
      role_arn: "arn:aws:iam::123456789012:role/walle-sender"
      external_id: "${WALLE_EXTERNAL_ID}"
```

STS and the credential providers never use `endpoint_url`: a VPC or FIPS endpoint for SQS does not
serve STS. With an emulator and `assume_role` set `AWS_ENDPOINT_URL_STS` to the emulator's STS
endpoint. The SDK also honours an ambient `AWS_ENDPOINT_URL` from the environment. On Kubernetes
see [IRSA and Pod Identity](/walle/deployment/helm/#cloud-identities-irsa-and-pod-identity).

### IAM permissions

| permission                                         | needed for                                                   |
| -------------------------------------------------- | ------------------------------------------------------------ |
| `sqs:SendMessage` on the queue                     | sending (one permission covers `SendMessageBatch`)           |
| `sqs:GetQueueAttributes` on the queue              | optional: `walle check --connect` reads the queue's settings |
| `kms:GenerateDataKey` and `kms:Decrypt` on the key | sending to a queue with SSE-KMS (a customer managed key)     |

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["sqs:SendMessage", "sqs:GetQueueAttributes"],
      "Resource": "arn:aws:sqs:eu-west-1:123456789012:cdc.fifo"
    }
  ]
}
```

## `walle check --connect`

Reports per SQS pipeline, with one short-lived client and read-only requests:

- `connect`: the region resolves, credentials resolve and, when STS answers within 2 seconds, who
  the caller is (otherwise the finding says the identity is unknown, and stays Ok). A `region`
  that differs from the queue URL's region, an unusable credential chain or a wrong URL is a Fail.
- `queue`: the queue's type (FIFO or standard), `ContentBasedDeduplication`, `DeduplicationScope`,
  `FifoThroughputLimit`, `MaximumMessageSize` and `KmsMasterKeyId`. A queue that does not exist is
  a Fail (walle never creates one); without `sqs:GetQueueAttributes` it is a Warn, because sending
  does not need it.
- `max_message_bytes`: Warn when it is above the queue's `MaximumMessageSize`.
- `order`: Ok for a FIFO queue, Warn for a standard one.

See the [CLI reference](/walle/reference/cli/#walle-check).

## Testing against an emulator

walle's own tests run against [moto](https://github.com/getmoto/moto) (`motoserver/moto`) and
never call AWS. Moto's FIFO dedup and group order behave like SQS, but it never returns a
per-entry `Failed` and answers an oversize batch with one whole-request error, so the compose
profile `aws` ([Compose](/walle/deployment/compose/#variants)) is for trying walle, not for
checking error handling. Point `endpoint_url` at the emulator and give it static credentials
through the environment.
