# walle Sinks Batch 1: SQS, SNS and Redis Streams (plan 13a) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Three new sink kinds: `sqs` (Amazon SQS standard and FIFO queues), `sns` (Amazon SNS standard and FIFO topics) and `redis` (Redis Streams through `XADD`), each with `at_most_once` and `at_least_once`, per-message outcomes, per-key order, delivery fencing and `walle check --connect` findings. This is the first batch of v0.3 "more sinks". The shared pieces are built so that Kinesis, GCP Pub/Sub, RabbitMQ and Elasticsearch can reuse them later.

**Architecture:**
- **Core.** A new module `walle_core::sink::waves` sends a batch in *waves*: each wave holds at most one change per group key. It packs the wave into requests within a sink's limits (entries and bytes per request), checks the fence before each request, sends at most `max_in_flight` requests at once, and maps per-entry results to the `BatchOutcome`. A failed key stops: its later changes are `Retryable` (`EARLIER_KEY_FAILED`). This is the batch-API form of the per-key stop-and-wait that Kafka and NATS already use (NATS ruling T4-a, Kafka 2026-12-05 fix). Two more shared pieces: `key_token` moves from the NATS crate to `walle_core::group_key`, and a generic `NameTemplate` lives in `walle_core::template`.
- **AWS.** A new crate, `walle-sink-aws` (`crates/sinks/aws`), holds the shared AWS pieces: config, credentials, attributes, body, request retry and error classification. It also holds two sink kinds behind features: `sqs` (SendMessageBatch) and `sns` (PublishBatch). Kinesis later becomes a third module of the same crate.
- **Redis.** A new crate, `walle-sink-redis` (`crates/sinks/redis`), runs pipelined `XADD`s on one multiplexed connection (standalone or Cluster). The stream key comes from a template or a CEL route.
- **Not in scope.** No sink creates or alters a queue, topic or stream, and none offers `exactly_once` in this batch (decisions D4).

**Tech Stack:** the existing workspace (Rust 1.100, MSRV 1.95, tokio, testcontainers, rustls with aws-lc-rs). New dependencies, all pinned exactly:
- `aws-config = "=1.13.4"` with `default-features = false, features = ["rt-tokio", "default-https-client", "sso", "credentials-process"]`.
- `aws-sdk-sqs = "=1.123.0"` and `aws-sdk-sns = "=1.125.0"`, both `default-features = false, features = ["rt-tokio", "default-https-client"]`.
- `redis = "=1.8.4"` with `default-features = false, features = ["streams", "tokio-comp", "tokio-rustls-comp", "connection-manager", "cluster-async"]` plus the rustls-native-roots feature that Task 6 confirms.
- `data-encoding` moves into `walle-core`; it is already in the lock.
- Dev-only: `aws-smithy-mocks = "=0.3.0"` (official, Apache-2.0).
- Test images: `motoserver/moto:5.2.7` (`WALLE_TEST_MOTO`) and `valkey/valkey:9.2.1-alpine` (`WALLE_TEST_REDIS`).

**Spec:** the plan-13a brief from the coordinating session. Also:
- `HANDOFF.md`: "Sink priority", "NATS sink (plan 9)", "Delivery fencing (plan 12a-F)", "Kafka per-key order after an outage", "Failure handling & delivery guarantees".
- `docs/superpowers/plans/2026-12-03-nats-sink.md`: the sink-crate pattern, the error table style and the check hook.
- Code: `crates/core/src/{sink.rs,payload.rs,route.rs,group_key.rs}`, `crates/sinks/nats/src/{publish.rs,message.rs,subject.rs,conn.rs,check.rs}` (the reference implementation), `crates/testkit/src/{sink_conformance,supervised,nats,labelled,ports}.rs`, `crates/bin/walle/src/{registry,check,run,config}.rs`, `crates/bin/walle/tests/{e2e.rs,docs_reference.rs}`.
- Open questions with recommended answers are in `2026-12-11-sinks-batch-1-decisions.md`. The tasks follow the recommended answers, and a different ruling changes only the tasks it names.

## Research findings (2026-12-07)

**Crates** (crates.io, checked 2026-12-07; licenses and MSRV from the published manifests):

| crate | version | released | MSRV | license | notes |
|---|---|---|---|---|---|
| `aws-sdk-sqs` | 1.123.0 | 2026-11-25 | 1.94.1 | Apache-2.0 | weekly releases; the SDK's MSRV moves (1.91.1 in June, 1.94.1 since July), hence exact pins |
| `aws-sdk-sns` | 1.125.0 | 2026-11-25 | 1.94.1 | Apache-2.0 | |
| `aws-config` | 1.13.4 | 2026-11-25 | 1.94.1 | Apache-2.0 | default chain: env, profile (SSO, `credential_process`), web identity (IRSA), ECS/EKS Pod Identity container credentials, IMDSv2; assume-role through `aws_config::sts::AssumeRoleProvider` |
| `redis` (redis-rs) | 1.8.4 | 2026-12-06 | 1.88 | BSD-3-Clause | the maintained Rust client (monthly releases; streams, tokio, rustls, cluster-async, connection manager). 2.0.0 is still `rc.5` and needs Rust 1.96, above walle's MSRV |
| `fred` | 10.1.0 | 2025-02-27 | 1.75 | MIT | no release in 22 months: fails the "maintained" rule |
| `aws-smithy-mocks` | 0.3.0 | 2026-07-07 | 1.94.1 | Apache-2.0 | scripted SDK responses for unit tests (partial batch failures, throttling) |

- **TLS trap.** In `aws-sdk-*` the `rustls` feature means hyper 0.14 with *ring* (`aws-smithy-runtime/tls-rustls` → `legacy-rustls-ring`). The right feature is `default-https-client`: hyper 1, rustls 0.23 and aws-lc-rs, the provider walle already uses. With the feature sets above, a probe crate resolves with **no `ring`, no `openssl-sys` and no `native-tls`**. `cargo +1.95 check` passes.
- **License gate.** `cargo deny check licenses` over the probe fails on exactly one crate: `xxhash-rust` 0.8.21, licensed **BSL-1.0**. It is a *non-optional* dependency of `redis` 1.8.4, so no feature set avoids it. Adding BSL-1.0 to `deny.toml` and `about.toml` needs the owner (decisions D1). Every other transitive license is already allowed, and no advisory fires.

**AWS facts** (AWS docs, 2026-12):

| | SQS | SNS |
|---|---|---|
| batch API | `SendMessageBatch`: at most 10 entries | `PublishBatch`: at most 10 entries |
| size | 1 MiB (1,048,576 bytes) per message and per batch, body plus attributes (raised from 256 KiB) | 256 KiB (262,144 bytes) per message and per batch, attributes included |
| attributes | at most 10 per message | an SQS subscription with raw delivery **drops** messages with more than 10 attributes (a client-side error that the publisher never sees) |
| FIFO | queue name ends in `.fifo`; `MessageGroupId` required (at most 128 characters); `MessageDeduplicationId` (at most 128); 5-minute dedup interval | topic name ends in `.fifo`; the same two ids; 5-minute interval; dedup scope per topic or per group (`FifoThroughputScope`) |
| order | FIFO: per message group, in send order; standard: none | FIFO: per group to FIFO subscribers; standard: none |
| partial failure | `Successful[]` and `Failed[]` (`Id`, `SenderFault`, `Code`, `Message`) | the same shape |

- Message bodies must be valid XML characters: `#x9 | #xA | #xD | #x20-#xD7FF | #xE000-#xFFFD | #x10000-#x10FFFF`. serde_json escapes everything below `#x20`. It does **not** escape U+FFFE and U+FFFF, which PostgreSQL `text` can hold. Review Focus 1 covers this.
- **Emulators.**
  - LocalStack: since 2026.03 the `localstack/localstack` image needs an auth token, and the community image gets no updates. That does not fit a public CI without secrets.
  - moto (`motoserver/moto`, Apache-2.0, 5.2.7 released 2026-12-07, about one release a month) covers SQS and SNS in server mode, including FIFO and SNS-to-SQS subscriptions.
  - ElasticMQ (Apache-2.0) covers SQS only; its last stable release is 1.7.1 (2026-04).
  - See decisions D2. Task 2 verifies the moto behaviours the tests depend on before anything else uses them.

**Redis facts.**
- `XADD key [MAXLEN ~ n] * field value ...` appends an entry with an id the server assigns.
- One connection's commands execute in order. A pipeline returns one reply per command, so a failing command does not stop the later commands of the same pipeline. That is why the sink uses waves and never pipelines two changes of one key together.
- Errors seen on `XADD`:
  - `WRONGTYPE` (the key holds another type);
  - `OOM` (`maxmemory` reached under `noeviction`);
  - `NOPERM` (ACL);
  - `READONLY` (a replica after failover);
  - `MOVED`/`ASK` (Cluster; the client handles them);
  - `LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`.
- An ack means the entry is in memory, not on disk. `WAITAOF numlocal numreplicas timeout` (Redis 7.2+, also in Valkey) confirms persistence (decisions D9).
- **Eviction.** Any `maxmemory-policy` other than `noeviction` (and, for keys without a TTL, other than the `volatile-*` policies) can evict a whole stream key. That loses acked data silently, and `walle check --connect` warns about it.
- **Idempotent `XADD`.** Redis 8.6 added `IDMP`/`IDMPAUTO`; Valkey has neither (decisions D10).
- **Server licenses.** Redis 8 is RSALv2/SSPLv1/AGPLv3; Valkey 9.2 is BSD-3-Clause. Tests and compose use Valkey (decisions D12).

**Fencing without headers.** Each SQS/SNS message carries the fencing trio as message attributes, and each Redis entry carries it as fields. The payload carries `offset` as for every sink. The fence is checked before each request (and before each in-sink retry attempt), as Kafka and NATS check it before each produce. The residual is the same class as theirs: a request already sent when the lease is lost can still land, and receivers drop it by epoch or offset.

## Design

### Shared core pieces (Task 1)

- `walle_core::sink::EARLIER_KEY_FAILED`: the text `"not delivered: an earlier change of its key failed"`, now defined once. Kafka's and NATS's private copies are replaced by uses of it, so their bytes are unchanged.
- `walle_core::sink::waves`:
  - `pub const FENCE_LOST_NOT_SENT: &str = "not sent: the delivery fence is no longer valid (the partition lease was lost)"`.
  - `pub struct WaveLimits { pub max_entries: usize, pub max_request_bytes: usize, pub max_in_flight: usize }`.
  - `pub trait WaveSender: Sync { type Entry: Send; fn entry(&self, index: usize, change: &Change, fencing: Option<Fencing<'_>>) -> Result<Self::Entry, SinkError>; fn entry_bytes(&self, e: &Self::Entry) -> usize; fn send(&self, request: Vec<(usize, Self::Entry)>) -> impl Future<Output = Vec<(usize, Result<(), SinkError>)>> + Send; }`. `send` returns one result per entry it was given, in any order; a whole-request failure is that error for every entry.
  - `pub async fn deliver_in_waves<S: WaveSender>(sender: &S, batch: &[Change], limits: WaveLimits, delivery: Option<Delivery<'_>>) -> BatchOutcome`.
  - **Algorithm.**
    1. Wave *n* takes, for each key in batch order, its next change not yet decided, unless the key failed.
    2. Each change becomes an entry. An `entry` error fails that change and stops its key.
    3. Entries are packed greedily in batch order into requests of at most `max_entries` entries and `max_request_bytes` bytes. One entry above `max_request_bytes` is a request of its own, and `entry` is responsible for rejecting entries that can never fit.
    4. Requests go out with at most `max_in_flight` at once. Immediately before each request is handed to `send`, the fence is checked. The first invalid answer marks that request and every request not sent yet `FENCE_LOST_NOT_SENT`, and every later wave is skipped with the same error.
    5. Wave *n+1* starts when every request of wave *n* has settled.
    6. Every change gets exactly one outcome.
  - Why waves rather than per-key pipelining across requests: two changes of one key are never in flight together, so a partial failure can never leave a later change stored ahead of an earlier one. A key with *k* changes in a batch takes *k* rounds, the same cost class as Kafka and NATS (decisions D5).
- `walle_core::group_key::key_token(&Change) -> String`: moved unchanged from `walle-sink-nats` (`data-encoding` moves into core). `walle_sink_nats::subject::key_token` re-exports it, and the golden test stays where it is, so `.gitleaks.toml` is untouched.
- `walle_core::template::NameTemplate`:
  - `parse(&str) -> Result<NameTemplate, SinkError>`;
  - `render(&self, c: &Change) -> Cow<'_, str>`;
  - `pattern(&self, wildcard: &str) -> String`;
  - `is_static(&self) -> bool`.
  - Placeholders are `{source}`, `{namespace}`, `{schema}` (an alias), `{table}` and `{key}` (`key_token`). `{{` and `}}` are literal braces. An unknown placeholder or an unbalanced brace is `Fatal` at parse.
  - There is no value validation; a sink validates the rendered name. Redis uses it now; Pub/Sub, RabbitMQ and Elasticsearch later. Moving Kafka's `TopicTemplate` and NATS's `SubjectTemplate` onto it is deferred, so the tested sinks are untouched.

### Delivery modes (all three sinks)

| walle mode | worker protocol (unchanged) | mapping |
|---|---|---|
| `at_most_once` | commit, then `deliver`; failures tombstoned `at_most_once_failed` | the same wave path as `at_least_once`, every result awaited, so a lost send is tombstoned rather than silent |
| `at_least_once` (default) | `deliver`, then commit; per-key parking | waves; one outcome per change from the per-entry results |
| `exactly_once` | — | not offered: `build_transactional` is `None`, and the binary refuses the pipeline as it does for any kind without it (D4) |

**The precise guarantees.**
- **SQS/SNS FIFO, `at_least_once`.** Every change acked `Ok` is in the queue or topic, in per-key order within its message group. `MessageDeduplicationId` is the idempotency key (32 hex characters), so a change redelivered within 5 minutes of its first acceptance is accepted but not stored again. That covers a timed-out request that did land and a stale owner's late request within the window. Past 5 minutes, a redelivery is stored twice, as with Kafka `at_least_once`. The SQS dedup interval is fixed at 5 minutes and cannot be configured, unlike NATS's `duplicate_window`.
- **SQS/SNS standard.** At least once, with no order: SQS and SNS standard do not keep order, so walle's per-key order ends at the send. The docs say so and recommend FIFO for CDC.
- **Redis.** Every change acked `Ok` was appended to its stream, in per-key order. Durability is Redis's own: with `wait_aof` unset, an entry acked by a primary that crashes before persisting it, or before replicating it ahead of a failover, is lost. `wait_aof` closes that gap (D9). A connection lost after `XADD` was sent may still have appended it, and the redelivery appends a second copy.

### SQS and SNS (`walle-sink-aws`)

**Common config** (`sink.config`, `deny_unknown_fields` everywhere; flattened into each kind's config):

| field | type / values | default | notes |
|---|---|---|---|
| `region` | string | none | then the SDK chain (`AWS_REGION`, profile); then the region inside `queue_url`/`topic_arn`; none at all → `Fatal` at build |
| `endpoint_url` | http(s) URL | none | emulators, VPC endpoints, FIPS endpoints |
| `auth` | `{profile?: string, assume_role?: {role_arn, external_id?, session_name = "walle", duration_s: 900–43200 = 3600}}` | none | the default chain when absent; no static keys in config (D8). `external_id` is a secret in `Debug` |
| `request_timeout_ms` | 1–600000 | 10000 | the SDK's `operation_attempt_timeout` |
| `connect_timeout_ms` | 1–600000 | 5000 | |
| `max_attempts` | 1–10 | 3 | attempts per batch request inside one `deliver`, fence-checked, for whole-request retryable errors only; the SDK's own retries are off |
| `max_in_flight` | 1–256 | 16 | batch requests in flight in one `deliver` |

**SQS config** (`kind: sqs`): `queue_url` (required, `https://` or `http://` URL; FIFO when the last path segment ends in `.fifo`) and `max_message_bytes` (1024–1048576, default 1048576).
**SNS config** (`kind: sns`): `topic_arn` (required, `arn:<partition>:sns:<region>:<account>:<name>`; FIFO when the name ends in `.fifo`) and `max_message_bytes` (1024–262144, default 262144).

**Route fields:**
- SQS: `queue_url` (Text), `message_group_id` (Text), `attributes` (Map).
- SNS: `topic_arn` (Text), `message_group_id` (Text), `attributes` (Map).
- A routed target is validated like the configured one. A batch splits per target, so requests never mix targets.

**Message.**
- **Body.** The payload v1 JSON of the change, with its offset under a fenced delivery, byte-identical to the Kafka value except for one escape: U+FFFE and U+FFFF inside JSON strings are written as `\ufffe` and `\uffff` (`body::json_body`). The JSON stays semantically identical.
- **Attributes** (D3), all `DataType: String`, at most 10 in total:
  - `walle-idempotency-key`;
  - `walle-op`;
  - `walle-source`;
  - `walle-payload-version` (`1`);
  - `walle-pipeline`, `walle-partition`, `walle-epoch`, under a fenced delivery;
  - `traceparent`, inside a sampled trace;
  - then `route.attributes`.
  - The schema version, origin and backfill id are not attributes: the payload's `schema_version` and `origin` carry them. A change whose route attributes push the total over 10 is `Fatal`.
  - Route attribute names: 1–256 characters of `[A-Za-z0-9_.-]`; not starting with `aws.`, `amazon.` (case-insensitive), `walle-` or `.`; not ending with `.`; no `..`; not `traceparent`.
  - Values are non-empty valid XML characters.
- **FIFO ids.**
  - `MessageGroupId`: `route.message_group_id` when set (1–128 characters of `[A-Za-z0-9!"#$%&'()*+,-./:;<=>?@[\]^_`{|}~]`), else `key_token` (26 characters).
  - `MessageDeduplicationId`: the idempotency key's 32 hex characters.
  - On a standard queue or topic neither id is sent unless the route sets `message_group_id` (SQS fair queues accept it; SNS standard topics reject it, so on SNS standard it is `Fatal`).
- **Batch entry `Id`.** The change's index in the batch, in decimal. That is unique within the request, and `[0-9]` is a valid id.
- **Size.** `entry_bytes` is the body plus every attribute's name, type (`String`) and value, as AWS counts them. More than `max_message_bytes` is `Fatal`, with a message naming the size and the limit (D6). Requests also stay at or under `max_message_bytes` in total (`WaveLimits.max_request_bytes`), with `max_entries: 10`.

**Errors** (`classify`; anything not listed is `Retryable`):

| condition | class | why |
|---|---|---|
| local checks: size, attribute names/values/count, group id, invalid body characters | Fatal | the message can never be accepted |
| per-entry failure with `SenderFault: true`, codes not listed below | Fatal | e.g. `InvalidParameterValue`, `InvalidMessageContents` |
| per-entry or whole-request `KMS.*`/`Kms*` (disabled key, not found, access denied, throttled), `AccessDenied`/`AuthorizationError` | Retryable, logged at ERROR at most once per 10 s per sink | operator-fixable; dead-parking every change would turn an outage into DLQ work (as NATS D8; D13) |
| whole request: queue or topic does not exist (`AWS.SimpleQueueService.NonExistentQueue`/`QueueDoesNotExist`, `NotFound`) | Retryable | it may be created; Kafka and NATS treat a missing topic or stream the same way |
| throttling (`RequestThrottled`, `Throttling`, `ThrottlingException`, HTTP 429), 5xx, timeouts, dispatch or connection errors | Retryable, retried in-sink up to `max_attempts` with jittered backoff (100 ms doubling, at most 2 s) | transient |
| per-entry failure with `SenderFault: false` | Retryable, not retried in-sink | the worker's parking retries it |
| `BatchEntryIdsNotDistinct`, `TooManyEntriesInBatchRequest`, `BatchRequestTooLong`, `EmptyBatchRequest` | Fatal for the request's entries, with an ERROR log naming a walle bug | packing guarantees these never happen |
| credential provider failure (no credentials, STS refused) | Retryable for the whole batch, ERROR at most once per 10 s | |

A request that timed out may have been accepted, so its in-sink retry or the later redelivery can store a second copy. FIFO dedups it within 5 minutes.

**Connection.** `aws_config::defaults(BehaviorVersion::v2026_..)` (the latest at implementation, recorded in the code) with region, endpoint, profile and timeouts. When `assume_role` is set, an `AssumeRoleProvider` sits over the base chain. `RetryConfig::disabled()` is set because the sink retries with fence checks. One client is built lazily per sink on first use (a `tokio::sync::OnceCell`, as in NATS `Conn`), so `build` never touches the network or the credential chain.

### Redis Streams (`walle-sink-redis`)

**Config** (`kind: redis`):

| field | type / values | default | notes |
|---|---|---|---|
| `url` | `redis://` or `rediss://` URL, or a list of them (Cluster seeds) | required | user, password and `/db` in the URL work; the binary's interpolation masking covers them |
| `cluster` | bool | false | Redis Cluster; `url` items are seeds; `/db` is refused |
| `stream` | `NameTemplate` | required | e.g. `walle:{source}:{schema}:{table}`; rendered keys must be 1–1024 bytes |
| `auth` | `{username?: string, password: string}` | none | `password` is a secret in `Debug`; `auth` and URL credentials together are `Fatal` |
| `tls` | `{ca_file?, cert_file?, key_file?}` | none | requires `rediss://`; cert and key together |
| `max_len` | 1–2^63 | none | `MAXLEN ~ n` on every `XADD`; unbounded by default (docs warn) |
| `max_pipeline` | 1–10000 | 1000 | `XADD`s per pipeline round trip within a wave |
| `response_timeout_ms` | 1–600000 | 10000 | per pipeline |
| `connect_timeout_ms` | 1–600000 | 5000 | |
| `wait_aof` | `{local: bool = false, replicas: 0–16 = 0, timeout_ms: 1–60000 = 1000}` | none | after each pipeline, `WAITAOF local replicas timeout`; if fewer than asked confirm, the pipeline's changes are `Retryable` (D9). In Cluster, sent to each node that took writes |

**Entry fields**, in this order:
- `payload`: the payload v1 JSON, exactly the Kafka value with `offset` when fenced, no escape needed;
- `walle-idempotency-key`, `walle-schema-version`, `walle-op`, `walle-origin` (+ `walle-backfill-id`), `walle-source`, `walle-payload-version`: the Kafka header names and values;
- `walle-pipeline`, `walle-partition`, `walle-epoch`, under a fenced delivery;
- `traceparent`, inside a sampled trace;
- `route.fields`. Names must be non-empty. `payload`, names starting with `walle-` and `traceparent` are reserved (case-insensitive) and `Fatal`.

**Route fields:** `stream` (Text; replaces the template) and `fields` (Map).
**Ordering.** All of a key's changes go to one stream when the stream comes from the template, whose values are the change's identity. A CEL route reading rows can split a key; the binary already WARNs about that.

**Errors:**

| condition | class |
|---|---|
| reserved or empty field name, empty or over-1024-byte stream key | Fatal (that change) |
| `WRONGTYPE` | Fatal (that change): the key is not a stream |
| `NOPERM`, `NOAUTH`, `WRONGPASS` | Retryable for the batch, ERROR at most once per 10 s (D13) |
| `OOM`, `READONLY`, `LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`, `MOVED`/`ASK` left after the client's redirects, IO errors, timeouts | Retryable; an IO error or timeout stops the batch (the rest are `Retryable` without being sent) |
| `WAITAOF` short | Retryable for that pipeline's changes |

**Connection.**
- Standalone: `redis::aio::ConnectionManager` (reconnects; commands multiplexed in order).
- Cluster: `redis::cluster_async::ClusterConnection`.
- Both are built lazily on first use.
- TLS uses rustls with aws-lc-rs: the process default provider is installed idempotently, as the NATS sink does (ruling T4-b). Roots come from the native store plus `ca_file`.

### `walle check --connect` (Task 8)

- **`sqs`:**
  - `connect`: credentials resolve and the region is known; the identity ARN comes from `sts:GetCallerIdentity` when allowed, otherwise Ok without it.
  - `queue`: `GetQueueAttributes` with `FifoQueue`, `ContentBasedDeduplication`, `DeduplicationScope`, `FifoThroughputLimit`, `MaximumMessageSize` and `KmsMasterKeyId`. Fail when the queue does not exist; Warn on `AccessDenied` (the permission is optional).
  - `max_message_bytes`: Warn when it is above the queue's `MaximumMessageSize`.
  - `order`: Warn on a standard queue ("no order").
- **`sns`:**
  - `connect`.
  - `topic`: `GetTopicAttributes` with `FifoTopic`, `SubscriptionsConfirmed` and `KmsMasterKeyId`. Fail when the topic does not exist.
  - `subscriptions`: Warn on 0 confirmed ("messages are dropped").
  - `order`: Warn on a standard topic.
- **`redis`:**
  - `connect`: `PING`, `HELLO`/`INFO server` version, Cluster or standalone.
  - `eviction`: Warn when `maxmemory-policy` can evict stream keys. `CONFIG GET` denied (managed services) is Ok with "unknown".
  - `persistence`: Info when AOF is off and `wait_aof` is unset; Fail when `wait_aof.local` is set and AOF is off.
  - `stream`: for a static `stream`, `TYPE` is `stream` or `none`, and Fail on another type.

### Telemetry

- The worker already records `walle.delivery.*`, `walle.deliveries` and `walle.transactions`, with `sink="sqs"|"sns"|"redis"`.
- New: `walle.sink.request.retries{sink, reason}`, a counter of in-sink request retries (`reason`: `throttled`, `server`, `timeout`, `transport`). It is generic so that Kinesis and Pub/Sub reuse it. It lives in `walle_telemetry` as `SinkRequestMetrics`.

### Surfaces

- **API and UI.** No change: `SinkView.kind` is a free string and the UI has no per-kind code. Task 9 checks that the pipeline page renders an `sqs` pipeline (an existing page test with a new fixture kind).
- **Helm.** No template change.
  - `values.yaml`: the comment on `serviceAccount.annotations` gains the IRSA example `eks.amazonaws.com/role-arn`.
  - Docs: IRSA and EKS Pod Identity inject their own projected token volume, so they work with the chart's `automountServiceAccountToken: false`. This is documented, not tested; there is no EKS in CI.
- **Config schema and reference.** Each factory's `config_schema` (schemars); `just docs-ref` regenerates `site/public/schema/walle.schema.json` and the configuration reference.

### Files

| path | responsibility |
|---|---|
| `crates/core/src/waves.rs`, re-exported from `sink.rs` (`pub use crate::waves;`) as `walle_core::sink::waves` | the wave engine |
| `crates/core/src/{group_key.rs,template.rs,sink.rs}` | `key_token`, `NameTemplate`, `EARLIER_KEY_FAILED` |
| `crates/sinks/aws/{Cargo.toml,src/lib.rs}` | crate `walle-sink-aws`, features `sqs`, `sns`, `testing` |
| `crates/sinks/aws/src/{config.rs,client.rs,attrs.rs,body.rs,retry.rs,classify.rs}` | shared AWS config, lazy SDK config, attributes, body, in-sink retry, classification |
| `crates/sinks/aws/src/sqs/{mod.rs,config.rs,sink.rs,check.rs}` | `SqsSink`, `SqsSinkFactory` |
| `crates/sinks/aws/src/sns/{mod.rs,config.rs,sink.rs,check.rs}` | `SnsSink`, `SnsSinkFactory` |
| `crates/sinks/aws/src/testing.rs` | create/read queue and topic helpers (feature `testing`) |
| `crates/sinks/aws/tests/{sqs.rs,sns.rs,check.rs}` | Docker suites (`#[ignore]`) |
| `crates/sinks/redis/{Cargo.toml,src/{lib,config,entry,conn,sink,check,testing}.rs,tests/{redis.rs,check.rs}}` | crate `walle-sink-redis` |
| `crates/testkit/src/{moto.rs,redis.rs}` | `MotoContainer` (feature `moto`), `RedisContainer` (feature `redis`) |
| `crates/telemetry/src/instruments.rs` | `SinkRequestMetrics` |
| `crates/bin/walle/{Cargo.toml,src/registry.rs,src/check.rs}`, `tests/{e2e.rs,docs_reference.rs}` | features `sqs`, `sns`, `redis` (default on), registration, e2e |
| `deny.toml`, `about.toml` | BSL-1.0 (only with D1 approved) |
| `site/src/content/docs/sinks/{sqs,sns,redis}.md` and the pages listed in Task 9 | docs |
| `deploy/compose/{docker-compose.yml,walle.sqs.yaml,walle.redis.yaml}`, `.github/workflows/ci.yml`, `examples/walle.yaml`, `HANDOFF.md`, `deploy/helm/walle/values.yaml` (comment) | profiles, CI image pulls, docs |

## Global Constraints

- Rust 1.100 toolchain, MSRV 1.95 (`cargo +1.95 check --workspace --locked` passes), edition 2024, `unsafe_code` forbidden, workspace lints. `just ci` (fmt, clippy `-D warnings`, tests) is green after every task.
- Docker tests are `#[ignore]` and run with `cargo test -p <crate> -- --ignored`. There are no real AWS calls anywhere, in tests or CI, and no benchmarks on GitHub runners.
- Dependencies are maintained crates, pinned exactly in `[workspace.dependencies]`: `aws-config = "=1.13.4"`, `aws-sdk-sqs = "=1.123.0"`, `aws-sdk-sns = "=1.125.0"`, `redis = "=1.8.4"`, `aws-smithy-mocks = "=0.3.0"` (dev).
  - No `ring`, `openssl-sys` or `native-tls` in `cargo tree -e normal -p walle`.
  - One version each of `aws-smithy-runtime` and `redis` in `Cargo.lock`.
- `cargo deny check advisories licenses sources` passes. **`deny.toml` and `about.toml` change only as the owner rules on D1**, and both files keep the same list. No new `deny.toml` ignore and no `.gitleaks.toml` change.
- Every config struct is `deny_unknown_fields`. Secrets (`auth.password`, `assume_role.external_id`, URL credentials) never appear in `Debug`, errors or logs.
- Header and field names and values shared with Kafka are byte-identical (`walle_core::payload` constants). The payload stays byte-identical to the Kafka value, except for the SQS/SNS U+FFFE/U+FFFF escape.
- No sink creates, alters, purges or trims anything outside tests, except Redis `MAXLEN ~` when the user configures `max_len`.
- Docker tests use one container per test, labelled through `walle_testkit::labelled`, with ports from `walle_testkit::ports::free_port`. Redis restarts restart the server process inside the container (the `supervised.rs` harness), never the container.
- Versions stay as they are: no version bump, no tag, no push. Commits are conventional and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never reference other organizations or unrelated projects. User docs go to the site, not the README.
- Kafka and NATS behaviour and bytes are unchanged. Their only edits are the `EARLIER_KEY_FAILED` and `key_token` moves, and their suites stay green.

## Review Focus

1. **A text column holding U+FFFE or U+FFFF, or a NUL that serde_json escapes.** Expected: SQS and SNS store the change (escaped in the body), not dead-park it. Tests: `body_escapes_noncharacters` (Task 3, unit) and `noncharacter_text_is_delivered` (Task 4, Docker).
2. **A FIFO request that times out after SQS accepted it, then the redelivery.** Expected: one copy in the queue (dedup id), and the key's next change is never stored before it. Test: `fifo_timeout_then_redelivery_stores_one_copy_in_order` (Task 4, using a 1 ms `request_timeout_ms` against moto, then a normal retry).
3. **A route that adds attributes past the 10 cap, or an `aws.`-prefixed attribute.** Expected: `Fatal` for that change only; the rest of the batch, other keys included, is delivered. Test: `attribute_cap_is_fatal_alone` (Task 3, unit; Task 4, Docker).
4. **A Redis key that already exists as a hash (`WRONGTYPE`) for one table among many.** Expected: only that table's changes are `Fatal`; the other streams get theirs in order. Test: `wrongtype_stream_fails_alone` (Task 7).
5. **Redis restarted while a pipeline is in flight.** Expected: nothing reported `Ok` is missing afterwards; the `Retryable` ones land after the restart in per-key order (duplicates allowed). Test: `restart_mid_pipeline_loses_nothing_acked` (Task 7).

---

### Task 1: Core: waves, `key_token`, `NameTemplate`, shared outcome text, retry metric

**Files:**
- Create: `crates/core/src/waves.rs` (exposed as `walle_core::sink::waves`), `crates/core/src/template.rs`
- Modify: `crates/core/src/{sink.rs,group_key.rs,lib.rs}`, `crates/core/Cargo.toml` (`data-encoding`), `crates/sinks/nats/src/subject.rs` (re-export), `crates/sinks/nats/src/publish.rs` and `crates/sinks/kafka/src/produce.rs` (use the core `EARLIER_KEY_FAILED`), `crates/telemetry/src/instruments.rs`

**Interfaces:**
- Produces: everything listed under "Shared core pieces", plus `walle_telemetry::SinkRequestMetrics { retries: Counter<u64> }` with `SinkRequestMetrics::new(&Meter)` (instrument `walle.sink.request.retries`, attributes `sink`, `reason`).

- [ ] **Step 1: Write the failing unit tests** in `waves.rs` against a scripted fake `WaveSender` (results per index, an optional delay, a log of the requests sent):
  - `outcomes_in_batch_order_one_per_change`;
  - `one_change_per_key_per_wave`: a batch `a1 b1 a2 a3 b2` sends waves `[a1 b1] [a2 b2] [a3]`;
  - `failed_key_stops`: `a1` fails, then `a2` and `a3` are `Err(Retryable(EARLIER_KEY_FAILED))` and never sent, while `b*` are delivered;
  - `entry_error_fails_alone_and_stops_key`;
  - `packing_respects_entries_and_bytes`: 25 entries with `max_entries: 10` give 10/10/5; byte limits split earlier; an oversized single entry gets its own request;
  - `in_flight_bounded`: never more than `max_in_flight` concurrent `send`s;
  - `fence_checked_before_each_request`: a fence that turns invalid after the second request leaves requests 3.. and later waves `FENCE_LOST_NOT_SENT` and unsent, while requests 1–2 keep their results;
  - `whole_request_error_applies_to_its_entries`;
  - `missing_result_for_an_entry_is_retryable`: a `send` that returns fewer results is a sink bug, so the missing entries are `Retryable` with a message saying so, and a `debug_assert`;
  - `empty_batch_sends_nothing`;
  - `fencing_passed_per_index`: the `entry` calls get `Delivery::fencing(i)`.
- [ ] **Step 2: Write the failing unit tests** in `template.rs` and `group_key.rs`:
  - `name_template_renders_placeholders` and `schema_alias`;
  - `literal_braces`, `unknown_placeholder_fatal`, `unbalanced_fatal`;
  - `static_template_borrows`;
  - `pattern_uses_wildcard`;
  - `key_token_moved_unchanged`: the core function equals the old NATS golden literal for `walle_testkit::change("main", 1, 7)`, the literal already in `crates/sinks/nats/src/subject.rs`. Note: core cannot dev-depend on testkit if testkit depends on core, so build the same change inline and compare to that literal, then keep the NATS golden test as the cross-check.
- [ ] **Step 3:** Run `cargo test -p walle-core waves template key_token`. Expected: FAIL to compile.
- [ ] **Step 4: Implement.**
  - The engine uses `futures::stream::FuturesUnordered` for the in-flight window, like `publish_with`.
  - Move `key_token`. Replace the Kafka and NATS constants with `use walle_core::sink::EARLIER_KEY_FAILED;`.
  - Add `SinkRequestMetrics`.
- [ ] **Step 5:** Run `cargo test -p walle-core -p walle-sink-nats -p walle-sink-kafka -p walle-telemetry`. Expected: PASS, with the NATS `key_token_golden` unchanged. Then `just ci`.
- [ ] **Step 6: Commit** `feat(core): batch waves, shared name template and key token for sinks`.

### Task 2: Test containers: moto and Redis, and the moto fidelity check

**Files:**
- Create: `crates/testkit/src/{moto.rs,redis.rs}`
- Modify: `crates/testkit/{Cargo.toml,src/lib.rs}` (features `moto = ["dep:testcontainers"]`, `redis = ["dep:testcontainers"]`), `.github/workflows/ci.yml` (pull `motoserver/moto:5.2.7` and `valkey/valkey:9.2.1-alpine` next to the NATS pull)

**Interfaces:**
- Produces:
  - `MotoContainer::start() -> MotoContainer`; `fn endpoint(&self) -> String` (`http://127.0.0.1:<port>`); `const REGION: &str = "us-east-1"`; credentials `test`/`test` exported as `MotoContainer::ACCESS_KEY` and `SECRET_KEY`. These are not AWS-shaped keys, so gitleaks does not flag them.
  - `RedisContainer::start() -> RedisContainer` and `start_with(RedisServerConfig) -> RedisContainer`, where `RedisServerConfig` is one of:
    - `Plain`;
    - `Acl { user, password, allow: String }` (an ACL rule, e.g. `~allowed:* +@all`);
    - `Tls { mtls: bool }`, which mounts `crates/testkit/fixtures/nats/tls/{ca,server,client}.pem/.key` as-is (SAN `localhost`, `127.0.0.1`), so there are no new key files;
    - `MaxMemory { bytes: u64, policy: String }`;
    - `Aof`;
    - `Cluster`: one node with `cluster-enabled yes` and `CLUSTER ADDSLOTSRANGE 0 16383`, announcing `127.0.0.1:<host port>`.
  - Methods: `fn url(&self) -> String`; `async fn stop`, `start_again`, `restart` (server process, through `supervised.rs`); `const LABEL: &str = "walle.test.redis"`, plus `walle.test.moto` for moto.
  - Images: `motoserver/moto:${WALLE_TEST_MOTO:-5.2.7}` and `valkey/valkey:${WALLE_TEST_REDIS:-9.2.1-alpine}`. The Redis supervisor runs `valkey-server` or `redis-server`, whichever the image has.

- [ ] **Step 1: Write the failing tests** (`#[ignore]`), using raw HTTP (reqwest, already a dependency) and RESP over TCP, so testkit gains no AWS or Redis client:
  - `moto_answers_sqs_and_sns`: `Action=ListQueues` and `Action=ListTopics` (query protocol) return 200.
  - `redis_plain_ping` and `redis_restart_keeps_port_and_data`: `XADD`, restart, `XLEN` is still 1. Use `--appendonly yes` for that config.
  - `redis_cluster_single_node_accepts_writes`: `CLUSTER INFO` reports `cluster_state:ok`.
  - `redis_tls_requires_tls`.
- [ ] **Step 2:** Run `cargo test -p walle-testkit --features moto,redis -- --ignored moto redis`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.** Readiness:
  - moto: `GET /moto-api/` returns 200.
  - Redis: the log line `Ready to accept connections`, then `PING`.
- [ ] **Step 4: Moto fidelity check.** Write `crates/sinks/aws/tests/moto_fidelity.rs`, created here as a scratch test with an empty crate stub if Task 3 is not done yet, or else at the start of Task 3. It runs against the real SDK and asserts the behaviours the later suites rely on:
  1. a FIFO `SendMessageBatch` with a repeated `MessageDeduplicationId` stores one message;
  2. a FIFO queue returns messages of one group in send order;
  3. a batch with one invalid entry (an attribute named `aws.x`) returns it in `Failed` with `SenderFault: true` while the others succeed;
  4. a body over the queue's `MaximumMessageSize` (set to 1024) fails per entry;
  5. SNS FIFO topic → SQS FIFO queue with `RawMessageDelivery: true` delivers the body and attributes unchanged;
  6. `PublishBatch` with a duplicate dedup id within the window publishes once.
  - **Stop and report** if 1, 2, 3 or 5 fails. D2's fallback (ElasticMQ for SQS) then needs a ruling.
  - Record the result of each assertion in the task report. A failure of 4 or 6 is worked around: the size check is local, and dedup is covered by FIFO SQS.
- [ ] **Step 5:** Run the tests: PASS 3/3, and `docker ps -a --filter label=walle.test.redis --filter label=walle.test.moto` is empty afterwards.
- [ ] **Step 6: Commit** `test(testkit): moto and redis containers`.

### Task 3: `walle-sink-aws`: crate, shared config, attributes, body, retry and classification

**Files:**
- Create: `crates/sinks/aws/{Cargo.toml,src/lib.rs,src/config.rs,src/client.rs,src/attrs.rs,src/body.rs,src/retry.rs,src/classify.rs}`
- Modify: root `Cargo.toml` (member, the pinned deps, `walle-sink-aws`), `Cargo.lock`

**Interfaces:**
- Produces:
  - `pub struct AwsConfig { region: Option<String>, endpoint_url: Option<Url>, auth: Option<AwsAuth>, request_timeout_ms: u64, connect_timeout_ms: u64, max_attempts: u32, max_in_flight: usize }` (serde-flattened into each kind's config), with `AwsConfig::validate(&self) -> Result<(), SinkError>`.
  - `pub struct AwsAuth { profile: Option<String>, assume_role: Option<AssumeRole> }` and `pub struct AssumeRole { role_arn: String, external_id: Option<String>, session_name: String, duration_s: u32 }`, whose custom `Debug` masks `external_id`.
  - `pub(crate) struct LazySdk` with `LazySdk::new(AwsConfig, fallback_region: Option<String>)` and `async fn get(&self) -> Result<&aws_config::SdkConfig, SinkError>` (OnceCell; a failure leaves it empty).
  - `pub(crate) struct Attr { name: Cow<'static, str>, value: String }`.
  - `pub(crate) fn walle_attributes(c: &Change, fencing: Option<Fencing<'_>>, traceparent: Option<&str>) -> Vec<Attr>`.
  - `pub(crate) fn add_route_attributes(attrs: &mut Vec<Attr>, route: Option<&BTreeMap<String, String>>) -> Result<(), SinkError>`.
  - `pub(crate) const MAX_ATTRIBUTES: usize = 10`.
  - `pub(crate) fn attributes_bytes(&[Attr]) -> usize`.
  - `pub(crate) fn json_body(c: &Change, offset: Option<u64>) -> Result<String, SinkError>`, which also rejects characters outside the XML set (with the escape applied first).
  - `pub(crate) fn valid_xml_chars(&str) -> bool`.
  - `pub(crate) fn valid_group_id(&str) -> bool`.
  - `pub(crate) async fn with_retries<T, F, Fut>(attempts: u32, fence: Option<&dyn DeliveryFence>, metrics: &SinkRequestMetrics, sink: &'static str, f: F) -> Result<T, RequestError>`, where `RequestError::{Fenced, Failed(SinkError)}`.
  - `pub(crate) enum Retry { Yes(&'static str), No }` with `pub(crate) fn classify_sdk<E: ProvideErrorMetadata>(e: &SdkError<E, HttpResponse>) -> (ErrorClass, Retry)`.
  - `pub(crate) fn classify_entry(code: &str, sender_fault: bool) -> ErrorClass`.
  - `pub(crate) fn region_from_queue_url(&str) -> Option<String>` and `region_from_arn(&str) -> Option<String>`.

- [ ] **Step 1: Write the failing unit tests:**
  - `config_defaults`; `unknown_field_rejected`; `ranges_enforced` (`max_attempts: 0` and `11`, `duration_s: 899`); `debug_hides_external_id`.
  - `region_resolution_order`: config, then the chain (an injected env), then the URL/ARN. With none, `build` is `Fatal` naming `region`.
  - `walle_attributes_set`: unfenced gives 4 attributes; fenced gives 7; fenced and traced gives 8; names and values as in Design.
  - `attribute_cap_is_fatal_alone`: 3 route attributes on a fenced, traced change → `Fatal` naming the cap.
  - `route_attribute_name_rules`: `aws.x`, `Amazon.y`, `walle-x`, `.x`, `x.`, `a..b`, `traceparent`, and 257 characters are rejected; `team_id` and `a.b-c` are accepted. Empty values and values with U+0001 are rejected.
  - `body_escapes_noncharacters` (Review Focus 1): a text value `"a\u{FFFF}b\u{FFFE}"` gives a body containing `\uffff` and `\ufffe`, which `serde_json::from_str` parses back to the original string; without such characters the body is byte-identical to `serde_json::to_vec(&ChangeV1::with_offset(..))`.
  - `group_id_rules`; `classify_entry_table` (every row of the Errors table that names a code).
  - `with_retries_retries_throttling_then_succeeds`: `aws-smithy-mocks` scripts throttle, throttle, OK; 3 attempts; the retry metric is +2.
  - `with_retries_checks_fence_before_each_attempt`: the fence turns invalid after attempt 1, so the result is `Fenced` and attempt 2 is never sent.
  - `with_retries_stops_on_non_retryable`.
- [ ] **Step 2:** Run `cargo test -p walle-sink-aws`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.**
  - The crate layout copies `walle-sink-nats`: a `testing` feature and the self dev-dependency.
  - `default-features = false` on every AWS crate, with the features from the Tech Stack.
  - The SDK client is built with `.retry_config(RetryConfig::disabled())` and `TimeoutConfig::builder().operation_attempt_timeout(..).connect_timeout(..)`.
  - Backoff: full jitter, base 100 ms, doubling, at most 2 s.
- [ ] **Step 4: Verify.**
  - `cargo test -p walle-sink-aws`: PASS.
  - `cargo tree -e normal -i ring -p walle-sink-aws` and the same for `openssl-sys`: no match.
  - `cargo +1.95 check -p walle-sink-aws --all-features`: PASS.
  - `cargo deny check advisories licenses sources`: PASS. This crate has no redis.
- [ ] **Step 5: Commit** `feat(sink-aws): shared AWS config, attributes, body and request retry`.

### Task 4: `sqs` sink

**Files:**
- Create: `crates/sinks/aws/src/sqs/{mod.rs,config.rs,sink.rs}`, `crates/sinks/aws/src/testing.rs`, `crates/sinks/aws/tests/sqs.rs`

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces:
  - `pub struct SqsConfig { queue_url: String, max_message_bytes: usize, #[serde(flatten)] aws: AwsConfig }`.
  - `pub struct SqsSink`, with `SqsSink::new(SqsConfig, SinkRequestMetrics) -> Result<SqsSink, SinkError>` (no network).
  - `pub struct SqsSinkFactory::new(&Meter)` (kind `sqs`):
    - capabilities `{ guarantees: [AtMostOnce, AtLeastOnce], per_message_outcome: true }`;
    - `route_fields() = [queue_url: Text, message_group_id: Text, attributes: Map]`;
    - `config_schema` from schemars.
  - `testing` feature:
    - `create_queue(endpoint, name, QueueOpts { fifo, max_message_size })`;
    - `read_all(endpoint, queue_url) -> Vec<Received { body, attributes, group_id, dedup_id }>`, receiving until empty with `MessageSystemAttributeNames=All`, deleting each, wait 0 s.
- `deliver_fenced` and `deliver` both call `self.deliver_inner(batch, Option<Delivery>)`.
  - It splits the batch by target (`route.queue_url` or the configured one; an invalid routed URL is `Fatal` for that change).
  - Per target it runs `deliver_in_waves` with `WaveLimits { max_entries: 10, max_request_bytes: max_message_bytes, max_in_flight }`.
  - `WaveSender::send` calls `with_retries` around `send_message_batch` and maps `Successful`/`Failed` by `Id` to indexes.
  - A whole-request error, or `Fenced` (which gives `FENCE_LOST_NOT_SENT`), applies to every entry of that request.

- [ ] **Step 1: Write the failing tests.**
  - Unit, with `aws-smithy-mocks`:
    - `partial_failure_maps_by_id`: entry 3 of 10 `SenderFault: true` gives `Fatal` for index 3 only, and its key's later changes give `EARLIER_KEY_FAILED`.
    - `sender_fault_false_is_retryable`.
    - `kms_error_is_retryable`.
    - `non_existent_queue_is_retryable_for_all`.
    - `fifo_sets_group_and_dedup_ids`: group `key_token`, dedup the idempotency hex.
    - `standard_sets_no_fifo_ids`.
    - `route_group_id_overrides`.
    - `fifo_detection_from_url`.
  - Docker (`tests/sqs.rs`, `#[ignore]`, one moto container per test, unique queue names):
    - `conformance` (`sink_conformance::run_all`, FIFO queue);
    - `record_shape`: body equals the Kafka value bytes, plus the 7 fenced attributes;
    - `per_key_order_in_fifo_group`: 1,000 changes over 20 keys; each group's received order equals log order;
    - `hot_key_batch_is_delivered_in_order`: 200 changes of one key; record the deliver time in the report;
    - `standard_queue_delivers_all`;
    - `route_queue_url_per_table`;
    - `attribute_cap_is_fatal_alone` (Review Focus 3);
    - `oversize_change_is_fatal_alone` (`max_message_bytes: 2048`);
    - `noncharacter_text_is_delivered` (Review Focus 1);
    - `fifo_timeout_then_redelivery_stores_one_copy_in_order` (Review Focus 2);
    - `missing_queue_is_retryable_then_recovers`: create the queue, and the retry succeeds;
    - `fence_lost_mid_batch_sends_nothing_more`: a fence that flips after the first request leaves fewer than 10 messages in the queue and the rest `FENCE_LOST_NOT_SENT`;
    - `traceparent_inside_sampled_span` (copy the NATS test's approach).
- [ ] **Step 2:** Run `cargo test -p walle-sink-aws --features sqs` and `-- --ignored`. Expected: FAIL.
- [ ] **Step 3: Implement** as described.
- [ ] **Step 4:** Run the same commands. Expected: PASS; the Docker suite 3/3; record wall times per test.
- [ ] **Step 5: Commit** `feat(sink-aws): sqs sink with fifo ordering and per-entry outcomes`.

### Task 5: `sns` sink

**Files:**
- Create: `crates/sinks/aws/src/sns/{mod.rs,config.rs,sink.rs}`, `crates/sinks/aws/tests/sns.rs`
- Modify: `crates/sinks/aws/src/testing.rs`

**Interfaces:**
- Consumes: Tasks 1–4. The SQS `read_all` helper reads through a subscribed queue.
- Produces:
  - `pub struct SnsConfig { topic_arn: String, max_message_bytes: usize, #[serde(flatten)] aws: AwsConfig }`.
  - `pub struct SnsSink`.
  - `pub struct SnsSinkFactory::new(&Meter)` (kind `sns`, the same capabilities shape; `route_fields() = [topic_arn: Text, message_group_id: Text, attributes: Map]`).
  - `testing::create_topic_with_queue(endpoint, name, fifo) -> (topic_arn, queue_url)`: a raw-delivery SQS subscription.
- The `WaveSender` calls `publish_batch` with `PublishBatchRequestEntry { id, message: body, message_attributes, message_group_id, message_deduplication_id }`, under `max_entries: 10` and `max_request_bytes: max_message_bytes`.

- [ ] **Step 1: Write the failing tests.**
  - Unit (mocks):
    - `partial_failure_maps_by_id`;
    - `authorization_error_is_retryable_and_logged_once`;
    - `group_id_on_standard_topic_is_fatal`;
    - `fifo_ids_set`.
  - Docker (`tests/sns.rs`):
    - `conformance`;
    - `record_shape_through_raw_sqs_subscription`;
    - `per_key_order_fifo_topic_to_fifo_queue`;
    - `oversize_change_is_fatal_alone` (body plus attributes over 262,144 bytes);
    - `missing_topic_is_retryable`;
    - `attribute_cap_never_exceeds_ten`: every message received through the raw subscription has at most 10 attributes, the property that keeps SNS from dropping it.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests. Expected: PASS; Docker 3/3.
- [ ] **Step 5: Commit** `feat(sink-aws): sns sink`.

### Task 6: `walle-sink-redis`: crate, config, connection and entry encoding

**Files:**
- Create: `crates/sinks/redis/{Cargo.toml,src/lib.rs,src/config.rs,src/conn.rs,src/entry.rs}`
- Modify: root `Cargo.toml`, `Cargo.lock`; `deny.toml` and `about.toml` (add `"BSL-1.0"` to both allow lists, with a comment `# xxhash-rust (a non-optional dependency of redis-rs); owner ruling D1`), **only after the owner approves D1**. Without approval, stop here and report.

**Interfaces:**
- Produces:
  - `pub struct RedisConfig { url: Urls, cluster: bool, stream: String, auth: Option<RedisAuth>, tls: Option<RedisTls>, max_len: Option<u64>, max_pipeline: usize, response_timeout_ms: u64, connect_timeout_ms: u64, wait_aof: Option<WaitAof> }`, with `RedisConfig::from_value` and `validate`.
  - `pub struct RedisAuth { username: Option<String>, password: String }`, with `Debug` masking.
  - `pub struct RedisTls { ca_file, cert_file, key_file }` (all `Option<PathBuf>`).
  - `pub struct WaitAof { local: bool, replicas: u32, timeout_ms: u64 }`.
  - `pub(crate) enum Conn { Standalone(ConnectionManager), Cluster(ClusterConnection) }`, built lazily through `pub(crate) struct LazyConn` with `async fn get(&self) -> Result<Conn, SinkError>`. Both handles are cheap clones.
  - `pub(crate) struct Entry { stream: String, fields: Vec<(Cow<'static, str>, Bytes)> }`.
  - `pub(crate) fn encode(template: &NameTemplate, c: &Change, fencing: Option<Fencing<'_>>, traceparent: Option<&str>) -> Result<Entry, SinkError>`.
  - `pub(crate) fn xadd_cmd(e: &Entry, max_len: Option<u64>) -> redis::Cmd`.

- [ ] **Step 1: Write the failing unit tests:**
  - `minimal_config_defaults`; `url_string_or_list`; `cluster_rejects_db`; `auth_with_url_credentials_fatal`; `tls_needs_rediss`; `cert_without_key_rejected`; `ranges_enforced`; `debug_hides_password` (including a URL password: `redis://u:pw4321@h` never shows `pw4321`).
  - `fields_match_kafka_headers`: names and values equal to the Kafka header set listed in Design, then `walle-pipeline`/`walle-partition`/`walle-epoch` when fenced.
  - `payload_field_is_payload_v1`; `reserved_field_names_fatal` (`payload`, `Walle-x`, `traceparent`, `""`); `route_stream_overrides_template`; `stream_key_length_bounds`.
  - `xadd_cmd_shape`: `XADD k MAXLEN ~ 100 * payload ...` with `max_len`, and no `MAXLEN` without it (compare `Cmd::get_packed_command`).
- [ ] **Step 2:** Run `cargo test -p walle-sink-redis`. Expected: FAIL to compile.
- [ ] **Step 3: Implement.**
  - Confirm the smallest redis-rs feature set: `streams`, `tokio-comp`, `tokio-rustls-comp`, `connection-manager`, `cluster-async`, and the native-roots TLS feature.
  - **Stop and report** if TLS cannot use aws-lc-rs without `ring`.
  - Install the rustls default provider idempotently before the first TLS connect.
- [ ] **Step 4: Verify.**
  - `cargo test -p walle-sink-redis`.
  - `cargo tree -e normal -i ring -p walle-sink-redis`: no match.
  - `cargo +1.95 check -p walle-sink-redis`.
  - `cargo deny check advisories licenses sources` (passes only with the D1 change).
  - `just licenses` builds the third-party page.
- [ ] **Step 5: Commit** `feat(sink-redis): crate, config, connection and entry encoding`.

### Task 7: `redis` sink delivery

**Files:**
- Create: `crates/sinks/redis/src/{sink.rs,testing.rs}`, `crates/sinks/redis/tests/redis.rs`

**Interfaces:**
- Consumes: Tasks 1, 2 and 6.
- Produces:
  - `pub struct RedisSink`, with `RedisSink::new(RedisConfig) -> Result<RedisSink, SinkError>`.
  - `pub struct RedisSinkFactory` (kind `redis`, capabilities `[AtMostOnce, AtLeastOnce]`, `per_message_outcome: true`, `route_fields() = [stream: Text, fields: Map]`).
  - `pub(crate) fn classify(e: &redis::RedisError) -> (ErrorClass, Halt)`, following the Errors table.
  - `testing`: `read_stream(url, key) -> Vec<(String /*id*/, Vec<(String, Bytes)>)>`.
- Delivery: `deliver_in_waves` with `WaveLimits { max_entries: max_pipeline, max_request_bytes: usize::MAX, max_in_flight: 1 }`.
  - Pipelines go out one at a time on the multiplexed connection, in order. In Cluster mode the client splits a pipeline per node; one key's stream lives on one node.
  - `send` builds a non-atomic `redis::Pipeline` of `XADD`s and reads one reply per command, with `Value::ServerError` per command mapped by `classify`.
  - With `wait_aof`, `send` runs `WAITAOF` after the pipeline (in Cluster mode, to each node that took writes) and turns the pipeline's `Ok`s into `Retryable` when it confirms fewer than asked.

- [ ] **Step 1: Write the failing tests.**
  - Unit: `classify_follows_table` (errors built with `RedisError::from((ErrorKind, &str, String))` and parsed server errors for each code).
  - Docker (`#[ignore]`):
    - `conformance`;
    - `record_shape`;
    - `per_key_order_per_stream`: 2,000 changes over 20 keys and 3 tables; each stream's order per key equals log order;
    - `hot_key_batch_is_delivered_in_order` (500 changes of one key; record the deliver time);
    - `template_routes_per_table`;
    - `route_stream_and_fields`;
    - `wrongtype_stream_fails_alone` (Review Focus 4);
    - `restart_mid_pipeline_loses_nothing_acked` (Review Focus 5; AOF on);
    - `outage_is_retryable_then_recovers`;
    - `oom_is_retryable` (`MaxMemory { 2mb, noeviction }`, then raise it with `CONFIG SET` and the retry succeeds);
    - `noperm_is_retryable` (an ACL allowing only `~allowed:*`);
    - `wrong_password_is_retryable`;
    - `tls_with_custom_ca` and `mtls_client_certificate` (the NATS fixtures);
    - `max_len_trims_approximately`;
    - `cluster_delivers_and_keeps_order` (`Cluster`);
    - `wait_aof_local_confirms` (`Aof`) and `wait_aof_without_aof_is_retryable`;
    - `fence_lost_between_pipelines` (`max_pipeline: 10`, the fence flips after the first pipeline: at most 10 entries are stored);
    - `traceparent_inside_sampled_span`.
- [ ] **Step 2:** Run `cargo test -p walle-sink-redis` and `-- --ignored`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the same commands. Expected: PASS, 3/3; record the wall times. Also run the suite once with `WALLE_TEST_REDIS=redis:8.6-alpine` (local only, not CI) and record the result.
- [ ] **Step 5: Commit** `feat(sink-redis): redis streams sink`.

### Task 8: `walle check --connect`, binary wiring and e2e

**Files:**
- Create: `crates/sinks/aws/src/{sqs,sns}/check.rs`, `crates/sinks/aws/tests/check.rs`, `crates/sinks/redis/src/check.rs`, `crates/sinks/redis/tests/check.rs`
- Modify: `crates/bin/walle/{Cargo.toml,src/registry.rs}`, `crates/bin/walle/tests/{e2e.rs,docs_reference.rs}`, `examples/walle.yaml`, `crates/bin/walle/src/config.rs` (the example test)

**Interfaces:**
- Produces:
  - In the binary, features `sqs = ["dep:walle-sink-aws", "walle-sink-aws/sqs"]`, `sns = ["dep:walle-sink-aws", "walle-sink-aws/sns"]` and `redis = ["dep:walle-sink-redis"]`, all in `default` (D7).
  - The factories registered in both registries in `registry.rs`, the delivering one with the telemetry meter.
  - Each factory implements `SinkFactory::check` with the findings under "`walle check --connect`".

- [ ] **Step 1: Write the failing tests.**
  - Binary:
    - `declared_capabilities` covers the three kinds;
    - `every_exactly_once_factory_builds_transactional` passes unchanged: none of the three claims `ExactlyOnce`, so they take the refusal branch;
    - `example_sqs_pipeline_is_valid`, `example_sns_pipeline_is_valid` and `example_redis_pipeline_is_valid`;
    - `check_reports_unreachable_redis_as_fail` (port 1; no secret in the output);
    - `check_reports_missing_aws_region_as_fail`.
  - Docker:
    - `sqs_check_reports_fifo_attributes`;
    - `sqs_check_warns_standard_queue`;
    - `sqs_check_fails_missing_queue`;
    - `sns_check_warns_no_subscriptions`;
    - `redis_check_warns_evicting_policy` (`allkeys-lru`);
    - `redis_check_fails_wrongtype_static_stream`;
    - `redis_check_fails_wait_aof_local_without_aof`.
  - E2E (`#[ignore]`, Postgres plus moto or Redis; new modules `mod sqs`, `mod sns`, `mod redis` in `e2e.rs`, following `mod nats`; the child process gets `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` set to `test`):
    - `e2e_sqs_fifo_keeps_per_key_order`;
    - `e2e_sqs_outage_parks_and_recovers_in_order` (queue deleted, then recreated);
    - `e2e_sns_fifo_to_sqs_keeps_per_key_order`;
    - `e2e_redis_keeps_per_key_order`;
    - `e2e_redis_outage_parks_and_recovers_in_order` (server stopped, then started);
    - `e2e_redis_route_stream_per_table`;
    - `e2e_sqs_refuses_exactly_once`: walle exits with an error naming the kind and `exactly_once`.
  - `docs_reference.rs`: sections `### Sink \`sqs\``, `### Sink \`sns\`` and `### Sink \`redis\`` each list their own fields and not the others'.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.** Each check opens its own short-lived client. Run `just docs-ref` to regenerate the schema and the reference, and update `site/scripts/validate-config-schema.ts` with a minimal valid and an invalid case per kind.
- [ ] **Step 4: Verify.**
  - `just ci`.
  - `cargo test -p walle -- --ignored e2e_sqs e2e_sns e2e_redis`.
  - The check suites.
  - `cargo check -p walle --no-default-features`, then the same with `--features sqs`, `--features sns` and `--features redis`, each alone.
  - Record the release binary size with and without the three features (`cargo build --release -p walle`, local only) for D7.
- [ ] **Step 5: Commit** `feat: register the sqs, sns and redis sinks, check --connect findings, e2e`.

### Task 9: Docs, compose, CI and full verification

**Files:**
- Create: `site/src/content/docs/sinks/{sqs,sns,redis}.md`, `deploy/compose/{walle.sqs.yaml,walle.redis.yaml}`
- Modify:
  - `site/src/content/docs/{concepts/delivery.md,concepts/routing.md,concepts/exactly-once.md,limitations.md,security.md,operations/monitoring.md,deployment/helm.md,deployment/compose.md,faq.md,index.mdx,concepts/architecture.md}`;
  - `site/scripts/readme-coverage.ts`, only if it maps the sink pages;
  - `deploy/compose/docker-compose.yml`, `deploy/helm/walle/values.yaml` (comment only), `.github/workflows/ci.yml` (already pulls the images from Task 2), `HANDOFF.md`;
  - `crates/bin/walle/Cargo.toml` `description`;
  - an existing UI pipeline page test fixture with `kind: "sqs"`.

- [ ] **Step 1: Sink pages,** in the NATS page's structure:
  - config table, target and routing;
  - message (body, attributes or fields, the attribute cap and why);
  - delivery modes with the precise guarantees;
  - FIFO vs standard, and the dedup window;
  - errors table;
  - `walle check --connect`;
  - IAM permissions: SQS `sqs:SendMessage` (covers batch) and optionally `sqs:GetQueueAttributes`; SNS `sns:Publish` and optionally `sns:GetTopicAttributes`; `kms:GenerateDataKey` and `kms:Decrypt` for SSE-KMS;
  - credentials (default chain, profile, assume role, IRSA, Pod Identity);
  - Redis: eviction, persistence and `wait_aof`, `max_len` trade-off, Cluster, and Valkey and Redis compatibility.
- [ ] **Step 2: Cross-page updates:**
  - the delivery guarantee table per sink (`concepts/delivery.md`);
  - route fields per sink (`routing.md`);
  - "which sinks have exactly_once" (`exactly-once.md`);
  - Known limitations: no `exactly_once` on these three; no S3 offload for large messages; standard queues and topics don't keep order; Redis durability without `wait_aof`; no Sentinel; no idempotent `XADD`; hot-key round trips;
  - `walle.sink.request.retries` in monitoring;
  - IAM in `security.md`;
  - IRSA in `deployment/helm.md`.
- [ ] **Step 3: Compose profiles.**
  - `aws`: a `moto` service plus a one-shot init (`aws` CLI from `amazon/aws-cli`, pinned) creating `cdc.fifo` and a FIFO topic subscribed to it, and `walle.sqs.yaml`.
  - `redis`: `valkey/valkey:9.2.1-alpine` with `--appendonly yes`, and `walle.redis.yaml`.
  - The compose header comment documents both.
- [ ] **Step 4: HANDOFF section "Sinks batch 1: SQS, SNS, Redis (plan 13a)":** design, rulings, suites with wall times, verification results and the deferred list (see the decisions file).
- [ ] **Step 5: Full verification.**
  - `just ci`, `just deny`, `just ui-check`, `just docs-check`.
  - `cargo +1.95 check --workspace --locked`.
  - `cargo check -p walle --no-default-features`.
  - `cargo test --workspace --locked --no-fail-fast -- --ignored` on PG 17 and PG 15, one at a time, recording counts and every failure with its reason.
  - `docker compose --profile redis up -d --wait`: one insert reaches the stream (`XRANGE`); then `down -v`. The same with `--profile aws` (`aws sqs receive-message` against moto).
  - `docker ps -a` shows no leftover test containers.
- [ ] **Step 6: Commit** `docs: sqs, sns and redis sinks, compose profiles`.

## Execution notes (for subagent-driven development)

- **Order:** 1 → 2 → 3 → 4 → 5, and 6 → 7, then 8 → 9. Tasks 3–5 (AWS) and 6–7 (Redis) are independent after Task 2 and *may* run in parallel worktrees; the ledger decides.
- **Models:** opus for Tasks 1, 4 and 7 (the wave engine and the two order-critical delivery paths) and the final review; sonnet for Tasks 2, 3, 5, 6, 8 and 9 and their reviewers, with opus reviewing Task 1.
- **Disk:** build in this worktree's `target/` only, with no `--release` except the single size measurement in Task 8. Prune only containers you started (by label).
- **Stop and report instead of improvising if:**
  - D1 is not approved when Task 6 starts;
  - the moto fidelity check fails points 1, 2, 3 or 5;
  - any AWS crate pulls `ring` or OpenSSL with the planned features;
  - redis-rs TLS needs `ring`;
  - an AWS crate release needs a Rust newer than 1.95.

  Each of these changes a decision.
