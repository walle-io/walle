# Plan 13a decisions: open questions and recommended answers

These questions are for the owner, about [plan 13a](2026-12-11-sinks-batch-1.md). The plan's tasks follow the recommended answers. Each entry names what it would change and the tasks it touches. When execution starts, this file becomes the execution record (rulings and deferred minors), as for earlier plans.

## Needing the owner

**D1. Allow the BSL-1.0 license (for `xxhash-rust`, required by the Redis client).**
- **Recommended: add `"BSL-1.0"` to `deny.toml` `[licenses] allow` and `about.toml` `accepted`.**
  - `redis` 1.8.4 (redis-rs) is the maintained Rust Redis client. It depends on `xxhash-rust` 0.8 *unconditionally*, so no feature set avoids it.
  - BSL-1.0, the Boost Software License, is OSI-approved and permissive, with no attribution in binaries.
  - `cargo deny` over the planned dependency set fails on this crate only.
- **Alternatives:**
  - `fred` (MIT): no release since 2025-02-27, so it fails the "maintained" rule.
  - `redis` 2.0: still a release candidate and needs Rust 1.96, above MSRV 1.95.
  - A hand-written RESP client: against the "prefer maintained libraries" rule.
  - Drop the Redis sink from this batch: Tasks 6 and 7 move to a later plan.
- **Touches:** Task 6, which stops before touching `deny.toml` without this ruling.

**D2. AWS emulator for tests: moto, not LocalStack.**
- **Recommended: `motoserver/moto:5.2.7` for both SQS and SNS** (Apache-2.0, about one release a month, the latest on 2026-12-07). It needs no account or token, and one image covers both services, including SNS→SQS subscriptions.
  - Task 2 runs a fidelity check first: FIFO dedup, group order, per-entry batch failures, SNS raw delivery.
- **Why not LocalStack:** since 2026.03 `localstack/localstack` needs an auth token, and the community image is frozen without updates. A public CI would need a secret, and fork PRs could not run the tests.
- **Fallback, only if the fidelity check fails:** ElasticMQ (`softwaremill/elasticmq-native:1.7.1`, Apache-2.0, SQS only) for SQS, with moto kept for SNS.
- **CI cost:** two more image pulls (moto, roughly 200–300 MB, and Valkey, roughly 15 MB).
- **Touches:** Task 2, and the Docker tests of Tasks 4, 5 and 8.

**D3. Which metadata goes into SQS/SNS message attributes (the 10-attribute cap).**
- **The problem:**
  - SQS rejects more than 10 attributes. SNS silently *drops* a message with more than 10 attributes for SQS subscriptions with raw delivery.
  - walle's Kafka header set is up to 11 names, before any route headers.
- **Recommended: a fixed set of at most 8, all `String`:**
  - `walle-idempotency-key`, `walle-op`, `walle-source` and `walle-payload-version`;
  - the fencing trio `walle-pipeline`, `walle-partition` and `walle-epoch` (fenced deliveries);
  - `traceparent` (sampled traces).
  - That leaves at least 2 for `route.attributes`, and a route that exceeds the cap is `Fatal` for that change.
  - Left out: `walle-schema-version`, `walle-origin` and `walle-backfill-id`. The payload already has `schema_version` and `origin`.
  - `op` and `source` stay because SNS filter policies and SQS consumers commonly select on them. SNS payload-based filtering also covers the body.
- **Alternatives:**
  - One `walle-meta` attribute holding compact JSON of the whole header set: 1 attribute and 9 left for routes, but no attribute-based filtering on op or source.
  - The fencing trio and the idempotency key only (4).
- **Touches:** Tasks 3–5, and the docs.

**D4. No `exactly_once` for SQS, SNS or Redis in this batch.**
- **Recommended: `at_most_once` and `at_least_once` only.**
  - SQS and SNS have no transactions, and FIFO dedup is a fixed 5-minute window. That is "no duplicate within 5 minutes", the same reasoning as NATS D1's rejected dedup-only alternative, and it comes for free on FIFO `at_least_once`.
  - A Redis `exactly_once` is possible later: a Lua script that appends the batch and an offset key `walle:offsets:{pipeline}:{partition}`, fenced by epoch and sequence. It needs every stream and the offset key in one hash slot under Cluster, and `WAITAOF` for durability. That is a design of its own, worth a later plan if wanted.
- **Touches:** nothing now. A different ruling adds a task to a later plan.

**D5. Per-key order through waves (stop-and-wait over batch APIs).**
- **Recommended: waves.** Each batch request carries at most one change per key, and a key's next change goes out only after the previous one succeeded. A failed key stops.
  - This is the batch-API form of NATS ruling T4-a and the Kafka 2026-12-05 fix. It makes order exact even with partial batch failures, timeouts and dedup.
  - **Cost:** a key with *k* changes in one worker batch takes *k* round trips. AWS is about 10–30 ms per request in-region, so 500 changes of one key take seconds. Redis is sub-millisecond.
- **Alternative:** on FIFO targets, put up to 10 consecutive changes of a key in one request, relying on SQS keeping a group's order inside a request. A partial failure inside the request can then store a later change before an earlier one, so the alternative is unsafe without per-group failure semantics AWS does not document.
- **Touches:** Task 1 (engine), Tasks 4, 5 and 7.

**D6. Messages larger than the target's limit.**
- **Recommended: `Fatal`, so the change goes to the DLQ, with a message naming the size and the limit**, as Kafka and NATS do. SQS is now 1 MiB per message, SNS 256 KiB.
- **Deferred option:** S3 offload in the AWS "extended client" layout (body in S3, pointer in the message). It needs `aws-sdk-s3`, a bucket, lifecycle rules and consumers that understand the pointer.
- **Touches:** nothing now.

**D7. Default build: the three sinks are on by default.**
- **Recommended: features `sqs`, `sns` and `redis` in `default`**, like `kafka` and `nats`. All of it is pure Rust on the TLS stack walle already ships (rustls with aws-lc-rs), with no new C toolchain needs.
  - **Cost:** compile time and binary size. The AWS SDK is large. Task 8 measures the release binary with and without the features and reports it.
- **Alternative:** opt-in features (`--features sqs,sns,redis`) and a separate image tag. Every user who wants them would need a custom build.
- **Touches:** Task 8.

**D8. AWS credentials: the default chain, a profile and assume-role; no static keys in config.**
- **Recommended:** the `aws-config` default chain covers:
  - `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`;
  - profile, including SSO and `credential_process`;
  - IRSA web identity;
  - EKS Pod Identity and ECS container credentials;
  - IMDSv2.

  On top of it come an optional `auth.profile` and an optional `auth.assume_role` (`role_arn`, `external_id`, `session_name`, `duration_s`). No secret is ever written in walle's config, and static keys come from the standard env vars.
- **Alternative:** `access_key_id`/`secret_access_key` fields with `${ENV}` interpolation, like Kafka's SASL password. They add a second way to do the same thing.
- **Touches:** Task 3.

**D9. Redis durability: optional `wait_aof`, off by default.**
- **Recommended:** `wait_aof: {local, replicas, timeout_ms}` runs `WAITAOF` after each pipeline. When fewer than asked confirm, the pipeline's changes are `Retryable`, so an ack means persisted, or replicated, as configured.
  - Default **off**: `WAITAOF` with `local` fails when AOF is disabled, which is the Redis default. Default-on would break most installs.
  - The docs state plainly that without it a primary crash or failover can lose acked entries.
  - `walle check --connect` reports the persistence settings, and fails `wait_aof.local` without AOF.
- **Alternative:** on by default with `replicas: 0, local: true`, refusing to start without AOF. That is the safer default but unusual for Redis users.
- **Touches:** Tasks 6–8.

**D10. Redis 8.6 idempotent `XADD` (`IDMP`): not in this batch.**
- **Recommended: defer.** It would dedup redeliveries the way `Nats-Msg-Id` does: producer `walle:{pipeline}`, id the idempotency key, at most 10,000 ids or 24 h per producer.
  - It needs Redis 8.6 or later, and Valkey does not have it.
  - Upstream documents an AOF caveat for non-default settings.
- **Alternative:** an opt-in `idempotent: true`, refused at first connect on servers without it, and tested against `redis:8.6` only.
- **Touches:** nothing now.

**D11. Redis topologies: standalone and Cluster now, Sentinel later.**
- **Recommended:** standalone (`ConnectionManager`) and Cluster (`ClusterConnection`). Managed Redis services (cluster mode) need Cluster.
  - Cluster is tested with a single-node cluster owning all slots.
  - Sentinel is deferred: redis-rs supports it, but it adds a config shape and a test topology.
- **Touches:** Tasks 6–7.

**D12. The Redis server image for tests and compose: Valkey.**
- **Recommended: `valkey/valkey:9.2.1-alpine`** (BSD-3-Clause), overridable with `WALLE_TEST_REDIS`. The Redis Streams commands used (`XADD`, `MAXLEN ~`, `WAITAOF`, `TYPE`, ACL, Cluster) behave the same on Redis 7.2+, 8.x and Valkey.
  - Task 7 also runs the suite once locally against `redis:8.6-alpine` and records the result.
  - Redis 8 is RSALv2/SSPLv1/AGPLv3. Valkey keeps compose and CI free of those licenses.
- **Alternative:** `redis:8.x` as the default.
- **Touches:** Tasks 2, 7 and 9.

**D13. Auth and permission errors are retryable for the batch, logged at ERROR.**
- **Recommended:** the same rule as NATS D8 applies to SQS/SNS `AccessDenied`/`AuthorizationError`/KMS access errors and Redis `NOPERM`/`NOAUTH`/`WRONGPASS`. These are operator fixes, and dead-parking every change would turn them into DLQ work.
  - Message-specific rejections stay `Fatal`: size, invalid attributes, `WRONGTYPE`, `SenderFault` validation errors.
- **Touches:** Tasks 3, 4, 5 and 7.

**D14. SQS/SNS targets: a static target plus a CEL route override, no name templates.**
- **Recommended:** `queue_url` or `topic_arn` is a fixed string, and `route.queue_url` or `route.topic_arn` chooses per change.
  - Queue and topic names allow only `[A-Za-z0-9_-]` (80 or 256 characters), so a `{schema}.{table}` template would fail for common names. CEL can map names on purpose.
  - Redis gets a template (`stream`) because its keys are binary-safe.
- **Alternative:** a `queue_url` template with the shared `NameTemplate` and per-change validation.
- **Touches:** Tasks 4–5.

## Smaller decisions (recommended, change only if you object)

- **D15. Crate layout.**
  - One crate `walle-sink-aws` with modules and features `sqs` and `sns`; Kinesis joins later as `kinesis`. It shares config, credentials, attributes, retry and classification.
  - A separate `walle-sink-redis`.
  - The wave engine, `NameTemplate`, `key_token` and `EARLIER_KEY_FAILED` live in `walle-core`, the crate every sink already depends on. A new crate would add a crate for about 300 lines.
- **D16. Kafka/NATS refactors stay minimal.**
  - Only `EARLIER_KEY_FAILED` (identical text; a deferred minor of plan 9) and `key_token` (re-exported) move.
  - Their template parsers and outcome texts stay.
  - The NATS `key_token_golden` test stays in place, so `.gitleaks.toml` is not touched.
- **D17. SDK retries off; the sink retries a whole request up to `max_attempts` (3) with jittered backoff, checking the fence before every attempt.** The SDK's internal retries cannot consult walle's fence between attempts, so a stale owner could resend after losing its lease. Per-entry failures go back to the worker's parking, not retried in-sink.
- **D18. Body escape.** U+FFFE and U+FFFF inside JSON strings are written as `\ufffe` and `\uffff` for SQS and SNS. SQS rejects those characters raw, PostgreSQL `text` can hold them, and the JSON is semantically unchanged. Kafka, NATS, webhook and Redis payloads are untouched.
- **D19. Defaults.**

  | setting | default | why |
  |---|---|---|
  | `request_timeout_ms` (AWS) | 10000 | one batch request; SQS/SNS normally answer in tens of ms |
  | `connect_timeout_ms` | 5000 | as NATS |
  | `max_attempts` (AWS) | 3 | absorbs throttling bursts without holding a batch long |
  | `max_in_flight` (AWS) | 16 | 160 messages in flight per pipeline sink, well under default FIFO and standard quotas |
  | `max_message_bytes` | SQS 1048576, SNS 262144 | the service maximums; lower it when the queue's `MaximumMessageSize` is lower (check warns) |
  | `max_pipeline` (Redis) | 1000 | |
  | `response_timeout_ms` (Redis) | 10000 | |
  | `max_len` (Redis) | none | trimming deletes unread data, so it must be the operator's choice |

- **D20. FIFO `MessageGroupId`.** `key_token`, 26 base32 characters (the NATS `{key}` token), unless the route sets `message_group_id`: the most parallel grouping that keeps per-key order. `MessageDeduplicationId` is the idempotency key's 32 hex characters.
- **D21. TLS test material:** the existing `crates/testkit/fixtures/nats/tls` set (SAN `localhost`, `127.0.0.1`, valid to 2126) is reused for Redis. There are no new key files and no gitleaks allowlist change. Renaming the folder to `fixtures/tls` would change the allowlist path, so it is left for an owner-approved cleanup.
- **D22. Metrics:** one new generic counter, `walle.sink.request.retries{sink, reason}`, for in-sink request retries; Kinesis and Pub/Sub reuse it. Nothing else, because the worker already records deliveries, latency and outcomes per sink.
- **D23. Helm:** no template change. IRSA and EKS Pod Identity use their own projected token volume, so they work with the chart's `automountServiceAccountToken: false`. The values comment and the docs show the `eks.amazonaws.com/role-arn` annotation. This is documented, not tested (no EKS in CI).
- **D24. API and UI:** no change. `SinkView.kind` is a free string, the UI has no per-kind code, and sink config is never exposed.
- **D25. Region resolution:** config `region`, then the SDK chain, then the region inside `queue_url`/`topic_arn`. With none, `build` is `Fatal`.
- **D26. Versioning:** no version bump, tag or push. Releases stay `0.1.0-alpha.N`.

## Owner rulings (2026-12-07)

- The owner approved the plan with the recommended answers to **D2–D26**, relayed by the coordinator session.
- **D1, first round: left open.** The owner asked whether a Valkey client could avoid the BSL-1.0 change. Tasks 6 and 7 (Redis) waited for that ruling, while Tasks 1–5 and the AWS parts of Task 8 went ahead.
- **D1, final ruling (owner, 2026-12-07): use redis-rs and add `BSL-1.0`** to `deny.toml` `[licenses] allow` and to `about.toml` `accepted`. The comment beside each entry names `xxhash-rust`, which redis-rs requires, as the reason. Tasks 6 and 7 are unblocked and run after Tasks 1–5. The ruling followed a comparison with a Valkey client:
  - **The alternative compared: `valkey-glide` 0.10.0.**
    - It is the official Valkey client on crates.io (Apache-2.0, MSRV 1.94.1, builds on 1.95).
    - Its engine is a BSD-3 fork of redis-rs without `xxhash-rust`, so it needs no new license.
  - **Why the owner did not pick it:**
    - The Rust crate is about 2 months old and pre-1.0, with about 3k downloads.
    - It pins `regex = "=1.13.1"`, below walle's 1.13.2.
    - It adds a second OpenTelemetry stack (0.32 beside walle's 0.33), plus `tonic` and `protobuf`.
    - It compiles the lz4 and zstd C libraries.
    - Its support table lists Redis only up to 7.2; Redis 8 is not listed.
  - **What redis-rs offers instead:**
    - 142M downloads and monthly releases.
    - Support for both Valkey and Redis 8.
    - A smaller dependency tree.
  - The full comparison is in the session notes: `plan-13a-valkey-client-research.md`.

## Owner rulings, during execution

- **D1 (2026-12-07), final:** redis-rs with `BSL-1.0` allowed in `deny.toml` and `about.toml` (see above).
- **D7 (2026-12-07), after the size numbers:** keep `sqs`, `sns` and `redis` default-on. The measured release binary is 61,017,072 B without the three sinks and 75,684,800 B with them (+14.7 MB, +24%); the owner accepted it. The installation page documents a slimmer build: `cargo build --release -p walle --no-default-features --features <the wanted kinds>`, with the kinds `kafka`, `nats`, `sqs`, `sns`, `redis` and `ui`, and the note that `kafka` needs a C toolchain. The site gives no sizes (it has no binary-size note).
- **Image size gate (2026-12-08), after seeing the 91.5 MB image:** raise the gate from 80 MB to 120 MB in `just docker-smoke` and `.github/workflows/docker.yml`, leaving headroom for the next sink batch. Done in the justfile on this branch; the permission classifier refused the workflow edit, so the coordinator makes that one-line change at merge.
- **Tagline (2026-12-08):** "Postgres change data capture to webhooks, queues and streams, with per-sink delivery guarantees and horizontal scale-out" everywhere the tagline is used (README, Dockerfile and workflow image labels, Helm `Chart.yaml`, the binary crate's description, the site index description). Where space is tight (`cli.rs` about text, site index title) the short form "Postgres change data capture to webhooks, queues and streams". The owner updates the GitHub repository description after the merge.

## Rulings

Ruling — why — cost if wrong. Decided during execution by the controller.

- **R1.** `WaveSender::send(&self, request, fence: Option<&dyn DeliveryFence>)`: the engine passes the delivery's fence and the sink's in-sink retry checks it before attempts 2 to n. Why: `send` had no fence, so D17's in-sink retries could not check it between attempts. Cost if wrong: one signature.
- **R2.** The moto fidelity check moved to the start of Task 3 (Step 0); Task 2 builds only the containers. Why: Task 2 wrote a test into a crate Task 3 creates. Cost if wrong: none.
- **R3.** The Redis parts of Task 8 run after Task 7 (D1 was open when the plan started). Why: Redis was held. Cost if wrong: one more small commit.
- **R4.** The FIFO timeout-then-redelivery test asserts exactly one copy and per-key order whatever the first attempt did. Why: with a 1 ms timeout the first attempt may or may not land at moto. Cost if wrong: weaker evidence for the dedup (a same-batch-twice test covers it).
- **R5.** Keep moto (D2 stands). Moto never returns a per-entry `Failed` and accepts attributes SQS rejects, so per-entry mapping through the real SDK is covered by wiremock-served canned batch responses (`SenderFault` true and false, KMS codes), and the fidelity test records moto's actual behaviour. Why: walle checks attributes, size, characters and group ids locally, so no Docker test needs a server-side per-entry rejection. Cost if wrong: an AWS per-entry quirk the canned responses do not reproduce.
- **R6.** Extra workspace dependencies (`aws-credential-types`, `aws-smithy-runtime-api`, `aws-smithy-types`) are pinned exactly, as in `Cargo.lock`. Why: every new dependency is pinned. Cost if wrong: none.
- **R7.** `aws-smithy-mocks` is dropped; wiremock against the real SDK client replaces it for retry and per-entry tests. Why: it (and the SDK's `test-util`) turn on `serde_json/preserve_order` workspace-wide, which breaks the `serde_json_features` guard and the docs-reference tests. Cost if wrong: none known, and the fidelity is better.
- **R8.** The region chain is environment variables and the profile only; no IMDS lookup. Why: IMDS would wait off EC2 and, on EC2, override a cross-region queue URL. Cost if wrong: users relying on the IMDS region must set `region`.
- **R9.** `build` runs a synchronous region pre-check: Fatal naming `region` unless a config `region`, a region in the target, `AWS_REGION`/`AWS_DEFAULT_REGION`, or a profile exists. Why: a missing region would otherwise retry forever. Cost if wrong: a profile that names no region passes the check and fails retryably at first use.
- **R10.** One wave loop per batch for all targets; each entry carries its target and `send` splits a request by target. Why: it keeps the per-key contract when a key routes to several queues or topics (requests never mix targets). Cost if wrong: none.
- **R11** (amends D25). Region order: config `region` (a mismatch with the target's region is Fatal at build and a `walle check` Fail, naming both), then the region in `queue_url`/`topic_arn`, then the environment/profile chain only for a target that carries no region. A routed target in another region than the client is Fatal for that change. Why: it removes the env/profile-induced mismatch, the only one discoverable only at send time. Cost if wrong: a user relying on `AWS_REGION` to override a URL's region (which could not work anyway).
- **R12.** Redis `tls.ca_file` replaces the native root store. Why: redis-rs 1.8.4 cannot merge them (the plan said native plus `ca_file`). Cost if wrong: a private CA plus public endpoints in one sink needs the public roots bundled (rare: one cluster per sink).
- **R13.** Redis Cluster pipelines are split by hash slot in the sink and `WAITAOF` is sent per slot that took writes; Cluster client retries are 0. Why: redis-rs 1.8.4 refuses cross-slot pipelines, and its default 16 retries would re-send `XADD`s after the fence check. Slot migration (`MOVED`/`ASK`/`TRYAGAIN`) surfaces as retryable redelivery noise instead of being followed. Cost if wrong: extra round trips on multi-slot batches; only a single-node cluster is tested.
- **Accepted during execution:** `SqsSink::with_static_credentials` and the factories' `with_static_credentials`/`with_sts_endpoint` behind `testing` (tests cannot set env); a missing region at first use is retryable; several Redis URLs without `cluster: true` is Fatal; Redis URL query parameters other than `protocol` and any `#fragment` are refused at build, a bad db path or malformed PEM refuses to start, a missing TLS file is retried; the connection is reset after a batch-stopping Redis error; a short or failed `WAITAOF` stops the batch; `build` refuses a configured region different from the target's; `WALLE_TEST_REDIS` takes a full image reference when it holds `:` or `/`; STS and credential providers never use `endpoint_url` (`AWS_ENDPOINT_URL_STS` for emulators with `assume_role`); `walle check` reads STS `GetCallerIdentity` off the service endpoint, bounded to 2 s.

## Deferred minors

From the review rounds (the task reports and `progress.md` have the detail).
- **Core and testkit:** `NameTemplate::pattern` does not escape glob characters; `test_change` lives in `group_key.rs`; a `#[path]` module in `sink.rs`; the supervisor script is duplicated three times in the testkit and the stop/pid race is shared with NATS; the testkit `describe_labelled` helper is dead code when no container feature is on (also on `main`).
- **AWS, shared:** non-429/5xx `ResponseError`s are retried in-sink (a cut 2xx body could duplicate); crate-wide `allow(dead_code)` guard in `lib.rs`; `testing::static_sdk_config` uses `BehaviorVersion::latest()`; `AwsConfig`'s derived `Debug` prints `endpoint_url` before validation; one `ErrorLogLimiter` for all categories; the credential-failure tests count limiter calls, not ERROR events; credential resolution is bounded by `request_timeout_ms`, not the 10 s check budget; the black-holed STS test asserts indirectly (`x-amz-target` absent); the region tests skip when `AWS_REGION` is set and do not isolate `~/.aws/config`.
- **AWS, SQS and SNS:** about 200 lines of test scaffolding are duplicated between `sqs` and `sns`; no wiremock test for a send-time failure across queues for one key; the doc says the fence is checked before each request while one check covers the per-queue calls of a packed request; `build_without_any_region_is_fatal` can pass vacuously; the `fence_lost_mid_batch` test hard-codes four fence checks; permit-path fence loss does not set `fence_lost` (one extra check per wave, no wrong sends); the SNS config-mismatch test asserts one region name; a redaction gap when a password contains `"`; the moto `SubscriptionsConfirmed` is 0, so the SNS subscription finding is tested with wiremock only; the KMS codes get `AccessDenied` wording in `refusal()`.
- **Redis:** the URL redactor is duplicated from `walle-sink-aws` (move to `walle-core`); a fifth copy of `op_name`; mixed `redis`/`rediss` cluster seeds are accepted silently; `wait_aof {local: false, replicas: 0}` is a no-op; a reset can drop a fresh connection (no generation check); Cluster with `wait_aof` is untested and `WAITAOF` serialises slot groups on one node; the restart test may not cut an in-flight pipeline; no test for the ERROR rate limit or the response-timeout stop; a `< 3 s` timing assertion; blocking I/O in async tests and temp PEMs left on failure; very short passwords mangle scrubbed messages; the Cluster retry test shells out to `docker ps`/`exec` (the testkit helper bug it worked around is fixed); the check uses only the first URL and reports a multi-parameter `CONFIG GET` oddly on Redis below 7.
- **Process:** TDD for Tasks 3 and 5 was RED by mutation after the fact, not compile-first.

## Deferred items (for HANDOFF)

- `exactly_once` for Redis (Lua plus an offset key, D4).
- S3 offload for large SQS/SNS messages (D6).
- Redis `IDMP` dedup (D10) and Sentinel (D11).
- SNS topics with a raised maximum message size above 256 KiB: the cap stays 262,144 until verified against the topic attribute.
- Moving Kafka's and NATS's template parsers onto `NameTemplate` (D16).
- Per-key pipelining across waves, to cut hot-key latency (D5).
- Renaming `fixtures/nats/tls` to a shared folder (D21).
