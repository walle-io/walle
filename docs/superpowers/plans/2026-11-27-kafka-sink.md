# walle Kafka Sink (5a) Implementation Plan — at-least-once / at-most-once Kafka, and the exactly-once protocol for 5b

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `sink: { kind: kafka, delivery: at_least_once | at_most_once, config: {...} }` delivers every change to a Kafka topic as one record. The record key is the walle group key, so one walle key always lands on one Kafka partition, in log order. Topic routing, headers, compression, acks, batching, SASL/TLS and producer tuning are all configurable. The section "Plan 5b: exactly_once" fixes the transactional protocol that the next plan builds on top of this crate.

**Architecture:** A new crate `walle-sink-kafka` (`crates/sinks/kafka`) wraps one `rdkafka::producer::FutureProducer` per pipeline. `deliver` maps each change to a `FutureRecord`, enqueues the whole batch, then awaits every delivery report. It returns per-message outcomes (`per_message_outcome: true`), so the worker's existing per-key parking applies unchanged. The config is typed and translated into librdkafka properties. A raw `properties` map is the escape hatch for anything not typed. The binary registers the kind behind a default-on `kafka` cargo feature. Tests run against a real single-node Kafka (`apache/kafka-native`) through a new `walle-testkit` feature `kafka`.

**Tech Stack:** existing workspace (Rust 1.100.0, tokio, testcontainers 0.28). New: `rdkafka = 0.40.0` (librdkafka 2.16.0, built from source) with `default-features = false, features = ["tokio", "libz-static", "ssl-vendored", "zstd"]`. Test image: `apache/kafka-native:4.3.2`.

**Spec:** the plan-5 brief from the coordinating session. `HANDOFF.md`: "Failure handling & delivery guarantees" (`TransactionalSink` sketch), "Sink priority", "Project goals". `crates/core/src/sink.rs` (the `BatchOutcome` ordering contract), `crates/core/src/payload.rs` (payload v1), `crates/sinks/webhook` (the sink-crate pattern), `crates/testkit/src/sink_conformance.rs`, `crates/worker/src/partition.rs`.

## Scope: 5a is planned here, 5b is designed here and planned next

The brief allows a split, and the work splits cleanly:
- **5a (this plan, Tasks 1–6):** the Kafka sink for `at_most_once` and `at_least_once`, with every config knob, tests against a real broker, the binary wiring, e2e tests and docs.
- **5b (next plan, after 5a lands):** `TransactionalSink` in core, the worker's `exactly_once` path, parking-store support for exactly-once redelivery, and the Kafka transactional implementation. The protocol, its failure cases and the test for each are fixed below in "Plan 5b: exactly_once". That way, approving this plan also approves the 5b design. The 5b plan then turns it into tasks.

5a keeps validation rejecting `exactly_once` for every sink, kafka included.

## Research findings

**Kafka client: `rdkafka` 0.40.0.**
- The pure-Rust clients cannot do exactly-once:
  - `rskafka` 0.6.0 (2025-03) says in its README "No support for offset tracking, consumer groups, transactions". It also has no idempotent producer and no linger or batching.
  - `kafka` 0.10.0 (2023) is stale and has no transactions.
  - `samsa` 0.1.8 has about 1.6k downloads and no transactions.
  - `kafka-protocol` is wire types only. Building idempotence and transactions on it would be a client of our own.
- `rdkafka` wraps librdkafka, the reference C client. It has the idempotent producer, transactions (`init_transactions`, `begin_transaction`, `send_offsets_to_transaction`, `commit_transaction`, `abort_transaction`), `RDKafkaError::{is_retriable, txn_requires_abort, is_fatal}`, SASL PLAIN/SCRAM/OAUTHBEARER, TLS, all codecs and statistics. Its MSRV is 1.74.
  - 0.40.0 was released 2026-11-21 and bundles librdkafka 2.16.0. The fallback is 0.39.0 (librdkafka 2.12.1, 2026-01). Task 1 checks that 0.40.0 builds and passes this plan's tests. If it does not, Task 1 pins 0.39.0 and says why.
- **Build dependencies.** librdkafka is built from its vendored source with its own `configure` + `make`, which needs bash, make, a C compiler and perl.
  - `ssl-vendored` builds OpenSSL from source. SCRAM and TLS need it. Vendoring avoids needing `libssl-dev`.
  - `libz-static` and `zstd` build zlib and zstd from source. lz4 and snappy are built into librdkafka.
  - `sasl` (cyrus-sasl, for GSSAPI/Kerberos) is left out: it would need a system package.
  - Every tool needed is on GitHub's `ubuntu-latest` image and on this Mac (cmake, make, cc and perl are present). So `cargo build` needs no new system packages.
  - The binary's `kafka` feature is default-on. `cargo build -p walle --no-default-features` builds without a C toolchain.
- **Rejected: dynamic linking against a system librdkafka.** Distro versions lag, and CI would need `librdkafka-dev`.

**Sequin's Kafka sink** (`lib/sequin/consumers/kafka_sink.ex`, docs `reference/sinks/kafka`; parity of options only, not compatibility):
- Options: `hosts`, `topic`, routing `static | dynamic` (a routing function sets the topic and `message_key`), SASL `plain | scram_sha_256 | scram_sha_512 | aws_msk_iam`, a `tls` boolean (verify-none only), `compression` `none | gzip | snappy | lz4 | zstd` (default none), and `max_ack_pending`.
- The record key defaults to a hash of the primary key. Delivery is at-least-once with infinite retries and backoff capped at about 3 minutes. A record rejected for size is "cancelled". There are no transactions and no headers.
- walle covers all of that except `aws_msk_iam` (see below), adds full TLS verification, headers and producer tuning, and in 5b real exactly-once.

**AWS MSK IAM: deferred, not cheap.** librdkafka can authenticate to MSK IAM over SASL/OAUTHBEARER with a token-refresh callback (`ClientContext::generate_oauth_token`). The token is a SigV4-presigned `kafka-cluster:Connect` URL, so it needs `aws-sigv4` plus a credential provider chain (`aws-config`, a large dependency tree). The design hook is noted in the code (the context type is ours, so a later `sasl.mechanism: aws_msk_iam` only adds the callback). Users can meanwhile use MSK SCRAM.

**Test infra.**
- Image: `apache/kafka-native:4.3.2`. This is the GraalVM native broker: about 59 MB, starts in about a second, runs KRaft single-node with transactions. The tag can be overridden with `WALLE_TEST_KAFKA`.
- The advertised listener must name the host-mapped port. The helper picks a free host port first (bind `127.0.0.1:0`, read it, close), maps it with `with_mapped_port`, and advertises `PLAINTEXT://127.0.0.1:<port>`. A pinned port also survives `stop()`/`start()`, which the outage tests use.
- One container per test, removed on drop: no statics, because statics never drop and would leak containers. Unique topic names per test.
- This machine's disk is 97 % full (14 GiB free when this plan was written). Implementers build in this worktree's `target/` only, build no `--release` and no extra profiles, and run `docker container prune -f` only on containers they started.

## Design decisions (5a)

1. **One record per change.**
   - The value is the change as a payload v1 object (`serde_json::to_vec(&ChangeV1(change))`), the same object the stdout sink prints and the webhook nests under `changes`.
   - The payload version travels in the header `walle-payload-version: 1`, not in the value. This keeps the value identical to the other sinks' change object.
   - A delete is a normal record with `op: delete`, not a Kafka null-value tombstone. Compaction tombstones are deferred: they would be an opt-in `tombstones: true`.
2. **Key = `Change::group_key()` bytes, unchanged** (opaque, versioned binary). Equal walle keys give equal Kafka keys, hence one Kafka partition per key.
   - The default partitioner is `murmur2_random` (Java-client compatible), so other producers keyed by the same bytes agree.
   - A `key_format: hex` option is deferred.
3. **Headers on every record:**
   - `walle-idempotency-key`: 32 lowercase hex characters, `payload::hex(&change.idempotency_key())`.
   - `walle-schema-version`: decimal.
   - `walle-op`: the payload `op` string.
   - `walle-origin`: `stream` or `backfill`, plus `walle-backfill-id` for backfill rows.
   - `walle-source`: the source id.
   - `walle-payload-version: 1`.
   - `traceparent`: only inside a sampled trace (`walle_telemetry::trace::current_traceparent()`, the worker's `walle.deliver` span), the same rule as the webhook.
4. **Topic routing.** `topic` is a template with placeholders `{source}`, `{namespace}`, `{table}`; `{{` and `}}` escape braces. A string without placeholders is a static topic.
   - It is parsed once at build. An unknown placeholder or an unbalanced brace is `Fatal` at build.
   - The rendered name is checked against Kafka's rule (1–249 characters from `[A-Za-z0-9._-]`, not `.` or `..`). A change whose rendered name breaks it fails `Fatal`, so it goes to the DLQ with a message naming the topic. Other changes keep flowing.
5. **Delivery inside one `deliver` call.**
   - Changes are enqueued in batch order with `send_result`. When the local queue is full (`QueueFull`), the sink awaits the oldest outstanding delivery future and retries the enqueue.
   - Then every future is awaited. An enqueue error is that change's outcome.
   - Per-key contract: after the first failed change of a group key in the batch, every later change of that key is reported `Retryable("not delivered: an earlier change of its key failed")`, even if Kafka took it.
     - This is the `BatchOutcome` contract as far as an asynchronous producer allows. Records of one key share a Kafka partition, and with idempotence on, librdkafka keeps per-partition order. So a later record of the key reaches Kafka only in rare cases: record-level errors, or a fatal idempotent-producer state.
     - In those cases the consumer sees the later record twice, after the earlier one is redelivered. The final state per key is still the source's. README says so.
6. **Error classes** (`classify(&KafkaError) -> ErrorClass`; anything not listed is `Retryable`):
   - `Fatal`:
     - `MessageSizeTooLarge`
     - `InvalidMessage`
     - `InvalidMessageSize`
     - `InvalidRecord`
     - `RecordListTooLarge`
     - `InvalidTopic` (`TopicException`)
     - `TopicAuthorizationFailed`
     - `ClusterAuthorizationFailed`
     - `InvalidRequiredAcks`
     - `UnsupportedForMessageFormat`
     - `PolicyViolation`
   - `Retryable` covers, for example: message timed out, transport and broker down, unknown topic or partition (it may be auto-created or created later), not enough replicas, leader not available, queue full, `Canceled`.
   - A fatal client state (`producer.client().fatal_error()` is `Some`) makes the sink build a fresh producer before the next `deliver`. The failing batch is reported `Retryable`.
7. **Defaults chosen for walle's goals:**
   - `acks: all` with `enable.idempotence=true`.
   - `compression: lz4` (Sequin and librdkafka default to none; lz4 is the cheap throughput win for JSON).
   - `linger_ms: 5` (librdkafka's default, stated explicitly).
   - `message_timeout_ms: 30000` (librdkafka's 300000 would hold a partition for 5 min on an outage before parking).
   - `partitioner: murmur2_random`, `client_id: "walle"`.
   - `acks: leader` turns idempotence off and forces `max.in.flight.requests.per.connection=1`, so retries cannot reorder a partition.
   - `acks: none` is not offered: it cannot be at-least-once, and `at_most_once` already exists for that trade.
8. **Capabilities:** `guarantees: [AtMostOnce, AtLeastOnce]` (5b adds `ExactlyOnce`), `per_message_outcome: true`.
9. **Logs:** librdkafka's log and error callbacks go to `tracing` through our `ClientContext`, at target `walle_sink_kafka::librdkafka`, with levels mapped from syslog levels. Kafka statistics as OTEL gauges are deferred: the worker's delivery metrics already cover sink latency and outcomes.

## Config (`sink.config` for `kind: kafka`; `deny_unknown_fields` everywhere)

| field | type / values | default | librdkafka property |
|---|---|---|---|
| `brokers` | string `"h1:9092,h2:9092"` or list of strings, non-empty | required | `bootstrap.servers` |
| `topic` | template (see decision 4) | required | — |
| `client_id` | string | `walle` | `client.id` |
| `acks` | `all` \| `leader` | `all` | `acks` (`all` / `1`), `enable.idempotence` |
| `compression` | `none` \| `gzip` \| `snappy` \| `lz4` \| `zstd` | `lz4` | `compression.codec` |
| `compression_level` | integer, codec range (gzip 0–9, lz4 0–12, zstd 1–22), not allowed with `none`/`snappy` | codec default | `compression.level` |
| `linger_ms` | integer 0–900000 | 5 | `linger.ms` |
| `batch_size` | bytes, 1–2147483647 | 1000000 | `batch.size` |
| `batch_num_messages` | 1–1000000 | 10000 | `batch.num.messages` |
| `message_timeout_ms` | ≥ 1 | 30000 | `message.timeout.ms` |
| `request_timeout_ms` | 1–900000 | 30000 | `request.timeout.ms` |
| `message_max_bytes` | 1000–1000000000 | 1000000 | `message.max.bytes` |
| `max_in_flight` | 1–5 when `acks: all` (idempotence limit), forced to 1 with `leader` | 5 | `max.in.flight.requests.per.connection` |
| `queue_max_messages` | ≥ 1 | 100000 | `queue.buffering.max.messages` |
| `queue_max_kbytes` | ≥ 1 | 1048576 | `queue.buffering.max.kbytes` |
| `partitioner` | `murmur2_random` \| `murmur2` \| `consistent_random` \| `consistent` \| `fnv1a_random` \| `fnv1a` | `murmur2_random` | `partitioner` |
| `security.protocol` | `plaintext` \| `ssl` \| `sasl_plaintext` \| `sasl_ssl` | `plaintext`; implied `sasl_ssl`/`sasl_plaintext`/`ssl` when only `sasl`/`tls` are set (see Task 1) | `security.protocol` |
| `security.sasl` | `{mechanism: plain \| scram_sha_256 \| scram_sha_512, username, password}` | none | `sasl.mechanism`, `sasl.username`, `sasl.password` |
| `security.tls` | `{ca_file?, cert_file?, key_file?, key_password?, verify_hostname: bool = true}` | none | `ssl.ca.location` (`probe` when no `ca_file`), `ssl.certificate.location`, `ssl.key.location`, `ssl.key.password`, `ssl.endpoint.identification.algorithm` (`https` / `none`) |
| `properties` | map string → string, applied last | `{}` | as given |

Rules:
- A `properties` key that a typed field sets, or that walle owns, is rejected with `"property {k:?} is set by walle; use the typed field {field}"`. Walle owns `bootstrap.servers`, `enable.idempotence`, `transactional.id`, `acks`, `request.required.acks`, `compression.codec`, `compression.type`, `security.protocol`, `sasl.*`, `ssl.*` (when `security.tls` is set) and every other key in the table.
- Secrets come from the config's `${ENV}` interpolation. `password` and `key_password` are never in `Debug` output or errors.
- `cert_file` and `key_file` go together: one alone is `Fatal` at build.
- `sasl` with `protocol: plaintext` or `ssl` is a contradiction and `Fatal`. So is `tls` with `plaintext` or `sasl_plaintext`.

## Plan 5b: exactly_once (design, fixed by this plan; tasks in the 5b plan)

**Vocabulary.**
- *W* is walle's committed consumer offset for `(pipeline, partition)`, in the system DB (`LogStore::commit`).
- *K* is the next walle log offset recorded in Kafka for `(pipeline, partition)`.
- *S* is the transaction sequence for `(pipeline, partition)`: it increases by one for every committed transaction.

**Where K and S live: Kafka's own transactional offset commit.**
- Every transaction of partition *p* calls `send_offsets_to_transaction`:
  - consumer group `{group_prefix}{pipeline}-{p}` (default prefix `walle-`);
  - topic-partition `(offsets_topic, 0)`, where `offsets_topic` is a one-partition topic, default `walle-offsets`;
  - offset = *K* (the walle offset just past the batch);
  - metadata = `walle:1:<S>`.
- Kafka records this atomically with the transaction's records. That is the mechanism Kafka Streams' per-task producers use, so it is the broker's tested path, not a convention of ours.
- The offsets topic holds no records. It exists because the broker rejects offset commits for unknown topic-partitions. The sink creates it at start if missing (AdminClient, 1 partition, broker-default replication), or `create_offsets_topic: false` requires it to exist.
- Rejected:
  - a compacted state topic, which must be scanned at start and lags on compaction;
  - reading the tails of routed topics, which is unbounded with templates;
  - committing offsets for walle's partitions as fake topic-partitions, which the broker rejects.

**Producers.**
- One transactional producer per `(pipeline, walle partition)`, `transactional.id = {transactional_id_prefix}{pipeline}-{p}` (default prefix `walle-`).
- `init_transactions` at open fences every earlier producer with that id. The broker aborts its open transaction or completes its prepared commit.
- Cost: one producer and its connections per walle partition per exactly-once pipeline. README states it.

**Core API (5b Task 1; names fixed now so 5a's crate layout fits).**
```rust
pub struct SinkCommit { pub next: Offset, pub seq: u64 }            // K and S
pub enum TxnOutcome {
    Committed,                                   // every change visible, commit recorded
    Retry(SinkError),                            // nothing visible; retry the same batch
    Rejected(Vec<(usize, SinkError)>),           // nothing visible; these indexes fail permanently
    Fenced(String),                              // a newer session owns the partition: stop
    Unknown(SinkError),                          // commit outcome unknown: reopen and look
}
#[async_trait] pub trait TransactionalSink: Send + Sync {
    /// Fence earlier sessions of `partition`, then report what is committed (`None` = nothing).
    async fn open(&self, partition: u32) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError>;
}
#[async_trait] pub trait SinkSession: Send {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome;
}
// SinkFactory gains, defaulting to None:
fn build_transactional(&self, config: serde_json::Value) -> Option<Result<Arc<dyn TransactionalSink>, SinkError>>;
```
- Validation accepts `exactly_once` only when the kind's capabilities list it.
- A registry test checks that every factory listing `ExactlyOnce` returns `Some` from `build_transactional`.
- `stdout` and `webhook` keep rejecting it.

**Worker protocol under `exactly_once`** (per partition; Kafka decides, walle follows):

1. **Start.**
   1. Open the session for *p*. This fences older sessions and returns `(K, S)` or `None`.
   2. Read *W*.
   3. Reconcile:

      | case | action |
      |---|---|
      | `K` present, `K == W` | start at `K` |
      | `K > W` | a crash after the Kafka commit, before walle's: commit `W := K`, start at `K` |
      | `K < W` | divergence (a reset group, another cluster, a deleted offset): stop with `WorkerError::SinkDiverged { partition, sink: K, walle: W }`, exit non-zero |
      | `K` absent, `W` present | the group's offsets expired (`offsets.retention.minutes`, 7 days by default for a group without members) or a fresh offsets topic: start at `W`, warn once, `S := 0` |
      | both absent | start at 0 |

      `K < W` is never silently resolved. Going forward re-sends nothing but trusts walle over Kafka. Going back can re-send changes Kafka already holds. The operator decides.
   4. Then settle a pending parked redelivery (step 4).
2. **Log path.**
   1. Read `[from, end)`.
   2. Park the changes of blocked keys "behind" their head, before any transaction. Parking is idempotent on `(pipeline, partition, log_offset)`, so a redo after a crash parks nothing twice.
   3. `write(send, SinkCommit { next: end, seq: S + 1 })`. A batch with nothing to send (filtered out, or all blocked) still writes an offset-only transaction. Every advance of *K* goes through Kafka, which keeps the invariant `W ≤ K`.
   4. Act on the outcome:
      - `Committed`: `S += 1`, then `LogStore::commit(end)`. A failure there is transient and harmless: start reconciles `W` from `K`.
      - `Rejected(f)`: park every change in `f` `Dead` with its error, and every later change of the same keys in `send` behind it. Do it durably, before the next attempt. Drop them from `send` and write again (at most `send.len()` rounds).
      - `Retry(e)`: infrastructure backoff (`INFRA_RETRY`), then the same `send`. Under exactly_once, retryable sink errors block the partition. They are never parked per key and do not count against `retry.max_attempts`: a Kafka outage is not a per-key failure. The delivery metrics still record each failed attempt.
      - `Fenced`: stop with `WorkerError::SinkFenced`.
      - `Unknown`: reopen. `S` reported `S + 1` means committed (handle as `Committed`); `S` means not committed (write again). Anything else is `SinkDiverged`.
3. **Retry path** (parked redelivery: due runs, as today).
   1. Record a pending redelivery `(pipeline, p, seq = S + 1, ids)` durably in the parking store.
   2. `write(changes, SinkCommit { next: from, seq: S + 1 })`. *K* is unchanged, the sequence moves.
   3. Act on the outcome:
      - `Committed`: `finish_redelivery` atomically deletes the delivered ids and the pending row. Ids an operator removed meanwhile are ignored. Then `S += 1`.
      - `Rejected`: mark those entries `Dead` with the error, abandon the pending row, retry the rest of the runs, cut at the first failure per key as today.
      - `Retry`: abandon the pending row, back off.
      - `Unknown`: decide by `S` as on the log path.
4. **Start, pending redelivery.** If a pending row exists: `S` from Kafka `== row.seq` → finish it (the transaction committed before the crash); `< row.seq` → abandon it (it did not commit, so the entries stay parked).
5. **Failures pinned** (5b test names; "kafka-it" means against a real broker):

   | failure | expected | test |
   |---|---|---|
   | worker crash mid-transaction | the next `open` fences the old producer, the broker aborts its transaction, a `read_committed` consumer sees every change exactly once | `eos_crash_mid_transaction_aborts_and_resumes_exactly` (kafka-it), `eos_worker_restart_mid_batch_delivers_once` (worker, fake sink) |
   | newer instance fences the older one | the old session's `write` returns `Fenced`, its worker stops with `SinkFenced`, the new one continues from `K` | `eos_newer_session_fences_older` (kafka-it), `eos_fenced_session_stops_worker` (worker) |
   | Kafka unavailable | `Retry`, the partition blocks with backoff, nothing parked, no duplicates after recovery | `eos_kafka_outage_blocks_then_delivers_exactly_once` (kafka-it, container stop/start) |
   | commit outcome unknown | reopen and decide by `S`, both branches | `eos_unknown_commit_resolved_committed`, `eos_unknown_commit_resolved_aborted` (worker) |
   | walle commit behind Kafka (`K > W`) | `W := K`, start at `K`, nothing re-sent | `eos_walle_commit_behind_sink_catches_up` (worker) |
   | walle commit ahead of Kafka (`K < W`) | `SinkDiverged`, nothing sent | `eos_walle_commit_ahead_of_sink_stops` (worker) |
   | Kafka offsets expired (`K` absent) | start at `W` with a warning | `eos_missing_sink_offsets_falls_back_to_walle` (worker) |
   | a record rejected permanently (too large) | dead-parked, the rest committed in one retry, the key blocked behind it per `exhausted` | `eos_rejected_change_is_dead_parked_rest_committed` (worker + kafka-it) |
   | crash after parking, before the Kafka commit | the redo parks nothing twice, delivers the rest once | `eos_crash_after_park_before_commit_no_duplicates` (worker) |
   | crash after a parked redelivery commits, before walle deletes the entries | finished at start, never re-sent | `eos_parked_redelivery_exactly_once_across_crash` (worker, both branches) |
   | filtered or all-blocked batch | an offset-only transaction, `W ≤ K` kept | `eos_offset_only_transaction_for_filtered_batch` (worker) |
   | operator `dlq skip` of an entry in a pending redelivery | finish ignores it, no error | parking conformance `finish_redelivery_ignores_removed_ids` |

   Plus parking conformance for `begin_redelivery`, `pending_redelivery`, `finish_redelivery` and `abandon_redelivery` (memory and Postgres), and config tests: `exactly_once` is accepted for kafka and still rejected for webhook and stdout.
6. **Consumers must read with `isolation.level=read_committed`.** Kafka's default `read_uncommitted` shows records of aborted transactions, which look like duplicates. README states it first in the exactly-once section.

## Global Constraints

- **Zero source-DB footprint:** walle never creates objects in the user's source DB. The Kafka sink touches only the Kafka cluster it is configured for.
- **Per pipeline + key, changes reach the sink in log order.** No silent loss: every change is delivered, parked or tombstoned. A Kafka record's key is the walle group key, and records of one key go to one Kafka partition.
- `exactly_once` stays rejected by config validation for every sink in 5a (`"pipeline p1: sink kafka does not support exactly_once"`).
- New dependency limited to `rdkafka = { version = "0.40.0", default-features = false, features = ["tokio", "libz-static", "ssl-vendored", "zstd"] }` in `[workspace.dependencies]` (fallback 0.39.0, see Task 1). No dependency may need a system package that `ubuntu-latest` lacks.
- The walle binary's `kafka` feature is in `default`. `cargo check -p walle --no-default-features` must build, and the registry then has no `kafka` kind.
- Repo conventions:
  - `just ci` (fmt --check, clippy `--workspace --all-targets -D warnings`, `cargo test --workspace`). Toolchain 1.100.0, MSRV 1.95, edition 2024, `unsafe_code` forbidden.
  - Docker tests are `#[ignore]`. Postgres comes from `WALLE_TEST_PG` (default 17), Kafka from `WALLE_TEST_KAFKA` (default `4.3.2`).
  - Every container a test starts is removed when the test ends.
  - Conventional commits, ending with the implementer's own `Co-Authored-By` trailer. Squash-merge only. Do not merge, push or open a PR.
- New config fields get validation errors that name the field, a README entry and an `examples/walle.yaml` comment.
- Disk: build only in this worktree's `target/`, no `--release`, no extra profiles.

## Review Focus

1. **A record fails at Kafka while a later record of the same key succeeded** (record-level error, fatal producer state). Expected: the later one is reported `Retryable`, so it is redelivered after the earlier one and the key's final state is right. Other keys in the batch are unaffected. (Task 3: `enqueue_rejected_change_makes_later_change_of_key_retryable`)
2. **The broker goes away mid-run and comes back.** Expected: deliveries fail `Retryable` within `message_timeout_ms` (no hang), changes are parked per key, and after the broker returns every change is delivered, in per-key order, with no change missing. (Task 4: `broker_outage_is_retryable_then_recovers`; Task 5: `e2e_kafka_outage_parks_and_recovers_in_order`)
3. **A table name that is not a legal topic name, under a template.** Example: `public."my table"` with `topic: "cdc.{table}"`. Expected: those changes fail `Fatal`, naming the rendered topic, and go to the DLQ. Changes of other tables keep flowing. (Task 2: `illegal_rendered_topic_is_fatal`; Task 3: `illegal_topic_change_fails_alone`)
4. **More changes than the local producer queue holds in one `deliver`.** Example: `queue_max_messages: 10` and a batch of 500. Expected: no `QueueFull` outcome reaches the worker, and all 500 are delivered in order. (Task 3: `batch_larger_than_local_queue_is_delivered`)
5. **A raw `properties` entry that would undo a guarantee.** Examples: `enable.idempotence: "false"`, `acks: "0"`, `transactional.id`. Expected: rejected at build with the typed field's name, never silently applied. (Task 1: `walle_owned_properties_are_rejected`)

---

### Task 1: Crate, config and the librdkafka property translation

**Files:**
- Modify: `Cargo.toml` (workspace member `crates/sinks/kafka`, `[workspace.dependencies]` `rdkafka` and `walle-sink-kafka = { path = "crates/sinks/kafka" }`), `Cargo.lock`
- Create: `crates/sinks/kafka/Cargo.toml`, `crates/sinks/kafka/src/lib.rs`, `crates/sinks/kafka/src/config.rs`

**Interfaces:**
- Produces:
  - `pub struct KafkaConfig` (serde, `deny_unknown_fields`, every field in the Config table) with `pub fn from_value(v: serde_json::Value) -> Result<KafkaConfig, SinkError>`. A serde error becomes `Fatal("invalid kafka config: {e}")`.
  - `impl KafkaConfig { pub fn client_properties(&self) -> Result<BTreeMap<String, String>, SinkError> }`: the full librdkafka property map, validated (Fatal on error).
  - `pub enum Brokers` (untagged: `String` | `Vec<String>`).
  - `pub enum Acks { All, Leader }`, `pub enum Compression { None, Gzip, Snappy, Lz4, Zstd }`, `pub enum Partitioner`, `pub enum SecurityProtocol`, `pub struct Sasl`, `pub enum SaslMechanism`, `pub struct Tls`.
  - `KafkaConfig.topic: String` (parsed in Task 2).

- [ ] **Step 1: Write the failing tests** in `config.rs` `#[cfg(test)]`:
  - `minimal_config_defaults`: `{brokers: "k:9092", topic: "t"}`. Properties include `bootstrap.servers=k:9092`, `client.id=walle`, `acks=all`, `enable.idempotence=true`, `compression.codec=lz4`, `linger.ms=5`, `message.timeout.ms=30000`, `partitioner=murmur2_random`, `max.in.flight.requests.per.connection=5`, `security.protocol=plaintext`.
  - `brokers_list_joins`: `["a:1","b:2"]` gives `a:1,b:2`. Empty string or empty list is Fatal, naming `brokers`.
  - `acks_leader_disables_idempotence_and_pipelining`: `acks=1`, `enable.idempotence=false`, `max.in.flight.requests.per.connection=1`.
  - `max_in_flight_over_5_with_acks_all_rejected`: the message contains `max_in_flight`.
  - `compression_level_ranges`: `zstd` + 22 ok, `zstd` + 23 Fatal, `snappy` + 1 Fatal, `none` + 1 Fatal.
  - `sasl_scram_implies_sasl_ssl`: `security: {sasl: {mechanism: scram_sha_512, username: u, password: p}}` gives `security.protocol=sasl_ssl`, `sasl.mechanism=SCRAM-SHA-512`, `sasl.username=u`, `sasl.password=p`, `ssl.ca.location=probe`, `ssl.endpoint.identification.algorithm=https`.
  - `sasl_plain_over_plaintext_explicit`: `protocol: sasl_plaintext` + plain gives `security.protocol=sasl_plaintext`, `sasl.mechanism=PLAIN`, no `ssl.*` keys.
  - `tls_files_and_verify_off`: ca, cert, key, `key_password`, `verify_hostname: false` give the four `ssl.*` locations and `ssl.endpoint.identification.algorithm=none`. Cert without key is Fatal.
  - `contradictory_protocol_rejected`: `protocol: plaintext` with `sasl`, and `protocol: sasl_plaintext` with `tls`, are both Fatal.
  - `walle_owned_properties_are_rejected`: for each of `enable.idempotence`, `acks`, `request.required.acks`, `transactional.id`, `bootstrap.servers`, `compression.type`, `sasl.password`, `linger.ms`, Fatal with `property "<k>" is set by walle`.
  - `free_properties_pass_through`: `{"socket.keepalive.enable": "true", "statistics.interval.ms": "0"}` is present verbatim.
  - `unknown_field_rejected`: `{..., lingr_ms: 5}` is Fatal and the message contains `lingr_ms`.
  - `secrets_not_in_debug`: `format!("{config:?}")` contains neither the password nor the key password.
- [ ] **Step 2: Run** `cargo test -p walle-sink-kafka` and expect it to fail (crate missing).
- [ ] **Step 3: Implement** the crate (`publish = false` not needed; follow `crates/sinks/webhook/Cargo.toml`, plus `rdkafka.workspace = true`) and `config.rs`. `lib.rs` declares `mod config; pub use config::*;` only, for now. Manual `Debug` for `Sasl` and `Tls` redacts secrets as `"<redacted>"`. librdkafka mechanism names are `PLAIN`, `SCRAM-SHA-256` and `SCRAM-SHA-512`.
- [ ] **Step 4: Run** `cargo test -p walle-sink-kafka`, `cargo build -p walle-sink-kafka` and `cargo +1.95 check -p walle-sink-kafka`, and expect PASS. The first build compiles librdkafka and OpenSSL (a few minutes). If 0.40.0 fails to build, or fails a test of Tasks 1–4 for a reason inside librdkafka, pin `0.39.0` and record why in the commit message.
- [ ] **Step 5: Commit** with `feat(sink-kafka): crate and config translation`.

### Task 2: Record mapping: topic template, key, value, headers

**Files:**
- Create: `crates/sinks/kafka/src/record.rs`
- Modify: `crates/sinks/kafka/src/lib.rs`

**Interfaces:**
- Consumes: `walle_core::{Change, Op, Origin, payload::{ChangeV1, hex}}`.
- Produces:
  - `pub struct TopicTemplate`, with `pub fn parse(s: &str) -> Result<TopicTemplate, SinkError>` (Fatal) and `pub fn render(&self, c: &Change) -> Result<Cow<'_, str>, SinkError>`. `render` is `Cow::Borrowed` for a static topic and Fatal for an illegal name.
  - `pub fn valid_topic_name(name: &str) -> bool`.
  - `pub(crate) struct Encoded { pub topic: String, pub key: Bytes, pub value: Vec<u8>, pub headers: Vec<(&'static str, Vec<u8>)> }` and `pub(crate) fn encode(template: &TopicTemplate, c: &Change, traceparent: Option<&str>) -> Result<Encoded, SinkError>`.
  - Header-name consts: `HEADER_IDEMPOTENCY_KEY = "walle-idempotency-key"`, `HEADER_SCHEMA_VERSION = "walle-schema-version"`, `HEADER_OP = "walle-op"`, `HEADER_ORIGIN = "walle-origin"`, `HEADER_BACKFILL_ID = "walle-backfill-id"`, `HEADER_SOURCE = "walle-source"`, `HEADER_PAYLOAD_VERSION = "walle-payload-version"`, `HEADER_TRACEPARENT = "traceparent"`.

- [ ] **Step 1: Write the failing tests**:
  - `static_topic_borrows`: `"cdc"` renders `Cow::Borrowed("cdc")` for any change.
  - `template_renders_placeholders`: `"{source}.{namespace}.{table}"` on source `main`, `public`, `users` gives `main.public.users`. `"a{{b}}"` gives `a{b}`, which is then illegal → Fatal.
  - `unknown_placeholder_rejected_at_parse`: `"cdc.{schema}"` is Fatal, naming `{schema}`. `"cdc.{table"` is Fatal (unbalanced).
  - `illegal_rendered_topic_is_fatal`: table `my table` with `"cdc.{table}"` is Fatal, and the message contains `"cdc.my table"`.
  - `topic_name_rules`: `""`, `"."`, `".."`, a 250-character name and `"a/b"` are invalid. `"a.b_c-D9"` and a 249-character name are valid.
  - `key_is_group_key`: `encode(..).key == change.group_key()`.
  - `value_is_payload_v1_object`: the value parses as JSON and equals `serde_json::to_value(ChangeV1(&change))`.
  - `headers_for_stream_change`: the exact list, in order (idempotency key hex equal to `hex(&c.idempotency_key())`, schema version, op `update`, origin `stream`, source, payload version `1`), with no backfill id and no traceparent when `None`.
  - `headers_for_backfill_row`: origin `backfill` and `walle-backfill-id` = the backfill id. Op `read`.
  - `traceparent_header_when_given`: `Some("00-…-01")` adds `traceparent` last.
- [ ] **Step 2: Run** `cargo test -p walle-sink-kafka record` and expect FAIL.
- [ ] **Step 3: Implement** `record.rs`. The template is a `Vec<Part>` with `enum Part { Lit(String), Source, Namespace, Table }`. Kafka's name rule: characters in `[A-Za-z0-9._-]`, 1–249 long, not `.` or `..`. The op string is the payload's: serialize `c.op` with serde.
- [ ] **Step 4: Run** `cargo test -p walle-sink-kafka` and expect PASS.
- [ ] **Step 5: Commit** with `feat(sink-kafka): topic templates, keys, payload and headers`.

### Task 3: Kafka test container and `KafkaSink::deliver`

**Files:**
- Create: `crates/testkit/src/kafka.rs`, `crates/sinks/kafka/src/sink.rs`, `crates/sinks/kafka/src/testing.rs`, `crates/sinks/kafka/tests/kafka.rs`
- Modify:
  - `crates/testkit/Cargo.toml`: feature `kafka = ["dep:testcontainers"]`.
  - `crates/testkit/src/lib.rs`: `#[cfg(feature = "kafka")] pub mod kafka;`.
  - `crates/sinks/kafka/Cargo.toml`: feature `testing = []` (consumer and admin helpers). Dev-dependencies: `walle-testkit` with `kafka`, `tokio`, `walle-telemetry` with `testing`.
  - `crates/sinks/kafka/src/lib.rs`.
  - `.github/workflows/ci.yml`: integration job step `docker pull apache/kafka-native:4.3.2`.

**Interfaces:**
- Consumes: Task 1 `KafkaConfig::{from_value, client_properties}`, Task 2 `TopicTemplate`, `encode`.
- Produces:
  - In `walle_testkit::kafka`:
    - `pub struct KafkaContainer`, with `pub async fn start() -> KafkaContainer` and `pub async fn start_sasl_plain(user: &str, password: &str) -> KafkaContainer`.
    - `pub fn bootstrap(&self) -> String` (`127.0.0.1:<port>`).
    - `pub async fn stop(&self)` and `pub async fn restart(&self)` (same port).
    - The container is removed on drop.
  - In `walle_sink_kafka`:
    - `pub struct KafkaSink` with `pub fn new(config: KafkaConfig) -> Result<KafkaSink, SinkError>`.
    - `impl Sink for KafkaSink` (`kind() == "kafka"`).
    - `pub struct KafkaSinkFactory` (`kind "kafka"`, capabilities `[AtMostOnce, AtLeastOnce]`, `per_message_outcome: true`).
    - `pub(crate) fn classify(e: &KafkaError) -> ErrorClass`.
  - In `walle_sink_kafka::testing` (feature `testing`):
    - `pub async fn create_topic(bootstrap: &str, topic: &str, partitions: i32)`.
    - `pub async fn read_topic(bootstrap: &str, topic: &str, expect: usize, timeout: Duration) -> Vec<Received>`, reading with `isolation.level=read_committed` from the earliest offset.
    - `pub struct Received { pub partition: i32, pub offset: i64, pub key: Vec<u8>, pub value: serde_json::Value, pub headers: Vec<(String, Vec<u8>)> }`.

- [ ] **Step 1: Write the container helper**, mirroring `pg.rs`:
  - `GenericImage::new("apache/kafka-native", $WALLE_TEST_KAFKA or "4.3.2")`, waiting for the stdout log `Kafka Server started`, then a TCP connect loop.
  - Env:
    - `KAFKA_NODE_ID=1`, `KAFKA_PROCESS_ROLES=broker,controller`, `KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093`.
    - `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093`, `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:<port>`.
    - `KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER`, `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT`.
    - `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1`.
    - `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0`, `KAFKA_NUM_PARTITIONS=4`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`.
  - The SASL variant replaces the PLAINTEXT listener with `SASL_PLAINTEXT` and sets `KAFKA_SASL_ENABLED_MECHANISMS=PLAIN` and `KAFKA_LISTENER_NAME_SASL_PLAINTEXT_PLAIN_SASL_JAAS_CONFIG` with `user_<user>="<password>"`.
- [ ] **Step 2: Write the failing tests.** In `src/sink.rs`, a unit test (no broker): `classify_table` checks every `Fatal` code from decision 6 and `MessageTimedOut`, `BrokerTransportFailure`, `UnknownTopicOrPartition`, `NotEnoughReplicas` and `QueueFull` (`Retryable`). In `tests/kafka.rs`, all `#[ignore]`, one container each, topics created with 4 partitions:
  - `conformance`: `walle_testkit::sink_conformance::run_all(&sink, caps, sample_changes())`.
  - `per_key_order_on_one_partition`: 200 changes over 10 keys in one `deliver` (keys interleaved, positions increasing). Every outcome is `Ok`. In `read_topic`, all records of a key share one partition, and their `idempotency_key`s are in send order.
  - `record_shape`: key bytes equal `group_key()`, the value equals `ChangeV1` JSON, and headers are as in Task 2.
  - `template_routes_per_table`: tables `a` and `b` with `"t5.{table}"` land in `t5.a` and `t5.b` (auto-created).
  - `illegal_topic_change_fails_alone`: a batch of `[ok(a,k1), bad("my table",k2), ok(a,k3)]` gives `[Ok, Err(Fatal), Ok]`.
  - `enqueue_rejected_change_makes_later_change_of_key_retryable`: `message_max_bytes: 1000`, batch `[k1 small, k1 2 KB, k1 small, k2 small]`. Outcomes: `Ok`, `Err(Fatal)`, `Err(Retryable)` (message contains `earlier change of its key`), `Ok`.
  - `batch_larger_than_local_queue_is_delivered`: `queue_max_messages: 10` and 500 changes: all `Ok`, and 500 records in order.
  - `every_codec_round_trips`: for `none`, `gzip`, `snappy`, `lz4`, `zstd`, one batch delivers and reads back.
  - `sasl_plain_authenticates`: a SASL container; the right password delivers, and a wrong password gives `Err` on every change within `message_timeout_ms: 3000`.
  - `traceparent_header_inside_sampled_span`: uses `walle_telemetry::testing` the way `crates/sinks/webhook/tests/webhook.rs` does. The header is present inside a sampled span and absent outside.
- [ ] **Step 3: Run** `cargo test -p walle-sink-kafka --features testing -- --ignored` and expect FAIL.
- [ ] **Step 4: Implement `sink.rs`**:
  - `KafkaSink { producer: std::sync::RwLock<Arc<FutureProducer<WalleContext>>>, template: TopicTemplate, props: BTreeMap<String, String> }`. The lock is taken only to clone the `Arc` and for the rebuild in Task 4. No new dependency.
  - `deliver`, per decision 5: build `FutureRecord::to(&topic).key(&key).payload(&value).headers(OwnedHeaders)`, enqueue in order keeping `Vec<Option<DeliveryFuture>>`, then await in order.
  - `QueueFull` on enqueue: await the oldest unawaited future (store its result), then retry the same record.
  - Post-process the per-key contract with a `HashSet<Bytes>` of failed keys.
  - `WalleContext` implements `ClientContext::log` and `error` into `tracing` (decision 9).
  - The factory parses with `KafkaConfig::from_value` and `KafkaSink::new`.
  - `testing.rs` uses `AdminClient` and `BaseConsumer` (group `walle-test-<uuid-ish nanos>`, `auto.offset.reset=earliest`).
- [ ] **Step 5: Run** the unit tests plus the ignored suite above (Docker) and expect PASS. Check `docker ps -a --filter ancestor=apache/kafka-native` shows none left.
- [ ] **Step 6: Commit** with `feat(sink-kafka): producer, delivery outcomes, test container`.

### Task 4: Failure behaviour: outages, fatal producer state

**Files:**
- Modify: `crates/sinks/kafka/src/sink.rs`, `crates/sinks/kafka/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 3 `KafkaSink`, `KafkaContainer::{stop, restart}`.
- Produces: `KafkaSink` rebuilds its producer after a fatal client error. No new public API.

- [ ] **Step 1: Write the failing tests** (`#[ignore]`):
  - `broker_outage_is_retryable_then_recovers`: `message_timeout_ms: 2000`. Deliver ok. `stop()`. Deliver 20 changes: all `Err(Retryable)`, and the call returns within 2 s + 3 s slack (measured). `restart()`. Deliver the same 20: all `Ok` within a 30 s retry loop, and `read_topic` holds them in order per key.
  - `unknown_topic_without_auto_create_is_retryable`: a container env override `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` (add `start_with_env(&[(k, v)])` to the helper). Deliver to `missing`: `Err(Retryable)`. After `create_topic`, the next deliver is `Ok`.
  - `fatal_producer_state_rebuilds` (unit-level, no broker): a `#[cfg(test)]` hook `KafkaSink::force_rebuild_for_test()` marks the producer as fatally failed. The next `deliver` is all `Retryable`, and the one after uses a new producer (`Arc::ptr_eq` false).
- [ ] **Step 2: Run** them and expect FAIL.
- [ ] **Step 3: Implement.**
  - Before each `deliver`: if `producer.client().fatal_error()` is `Some((code, reason))`, log `error!` once, build a new producer from the stored props, swap it under the write lock, and report the batch `Retryable("kafka producer failed fatally ({code}): {reason}; rebuilt")`.
  - In-flight futures that resolve `Canceled` are `Retryable`.
- [ ] **Step 4: Run** the full crate suite (unit and ignored) and expect PASS.
- [ ] **Step 5: Commit** with `feat(sink-kafka): retryable outages and producer rebuild`.

### Task 5: walle wiring, config validation, e2e

**Files:**
- Modify:
  - `crates/bin/walle/Cargo.toml`: `[features] default = ["kafka"]`, `kafka = ["dep:walle-sink-kafka"]`, the optional dependency, and dev-dependencies `walle-testkit` with `kafka` and `walle-sink-kafka` with `testing`.
  - `crates/bin/walle/src/registry.rs`, `crates/bin/walle/src/config.rs` (tests only), `crates/bin/walle/tests/e2e.rs`, `examples/walle.yaml`, `README.md`.

**Interfaces:**
- Consumes: `walle_sink_kafka::KafkaSinkFactory`, `walle_testkit::{pg::PgContainer, kafka::KafkaContainer}`, `walle_sink_kafka::testing::*`.
- Produces: `default_sink_registry()` registers `kafka` under `#[cfg(feature = "kafka")]`.

- [ ] **Step 1: Write the failing tests**:
  - `registry.rs`:
    - `registry_has_stdout_and_webhook` becomes `registry_kinds` (with `kafka`: `["kafka", "stdout", "webhook"]`; without: the old list, `#[cfg]`-gated).
    - `declared_capabilities` adds kafka: `[AtMostOnce, AtLeastOnce]`, `per_message_outcome` true.
  - `config.rs`:
    - `exactly_once_rejected_for_kafka`: `invalid config: pipeline p1: sink kafka does not support exactly_once`.
    - `kafka_pipeline_parses`: a full example with `${KAFKA_PASSWORD}` interpolation reaches `sink.config` intact.
  - `e2e.rs` (`#[ignore]`, PG + Kafka containers):
    - `e2e_kafka_at_least_once_keeps_per_key_order`: 2,000 rows over 50 keys with updates from 4 writers, `topic: "cdc.{table}"`, 16 log partitions. `read_topic` gets every change. Per key, the `idempotency_key` sequence equals the source's commit order for that key: reuse the existing per-key order assertion helper in `e2e.rs` if its input shape fits. Otherwise compare against the log read with `PgLog`.
    - `e2e_kafka_outage_parks_and_recovers_in_order`: `message_timeout_ms: 2000`, retry `initial: 200ms`. Stop Kafka after the first 500 rows are delivered, write 500 more, wait until `walle dlq list` (or `PgParking::usage`) shows parked entries, then restart Kafka. Eventually every change is delivered. Per key, the last record equals the source row. Per key, the records in Kafka are in log order once consecutive duplicates of an earlier position are allowed (at-least-once). Nothing is left parked.
    - `e2e_kafka_at_most_once_smoke`: 100 rows delivered with `delivery: at_most_once`.
- [ ] **Step 2: Run** `cargo test -p walle registry config` and expect FAIL. Then run `cargo test -p walle --test e2e e2e_kafka -- --ignored` and expect FAIL.
- [ ] **Step 3: Implement** the feature and the registry entry. Update `examples/walle.yaml` with a commented kafka pipeline showing every typed field with its default. Add a README section "Kafka sink" after "Webhook sink":
  - the record shape (one record per change, key, value, headers table);
  - topic templates and the topic-name rule;
  - the config table;
  - the ordering note from decision 5, with the duplicate-on-record-error caveat;
  - "consumers should use `read_committed` once exactly_once lands (5b)";
  - deferred items: MSK IAM, null tombstones, key format, stats.
  - In "Development", the `kafka` feature and its C build needs.
- [ ] **Step 4: Run** `just ci`, then `cargo check -p walle --no-default-features`, then the three e2e tests. Expect PASS, and no Kafka or PG containers left afterwards.
- [ ] **Step 5: Commit** with `feat(walle): kafka sink kind, docs and e2e`.

### Task 6: Full verification, HANDOFF, plan-5b hand-over

**Files:**
- Modify: `HANDOFF.md` (new section "Kafka sink (plan 5a, 2026-11-27)": the client choice, the record shape, the 5b protocol pointer to this plan, and per-test wall times), `README.md` (Known limitations: Kafka items).

**Interfaces:**
- Consumes: everything above.
- Produces: the verified branch. The decisions record is written by the coordinator flow after the final review, not here.

- [ ] **Step 1: Run** `just ci` and expect green.
- [ ] **Step 2: Run** `cargo test --workspace -- --ignored` with `WALLE_TEST_PG=17`, then once with `15` and once with `19`. The Kafka suite runs in each. Record pass counts and the Kafka tests' wall times. On a failure, follow superpowers:systematic-debugging before touching code.
- [ ] **Step 3: Write** the HANDOFF section and the README limitations:
  - no exactly_once yet;
  - a later record of a failed key may appear twice;
  - no MSK IAM, no GSSAPI;
  - topic names that break Kafka's rule go to the DLQ;
  - JSON only.
- [ ] **Step 4: Check** `docker ps -a` lists no containers started by the tests, and `df -h .` shows the free space.
- [ ] **Step 5: Commit** with `docs: kafka sink handoff and limitations`.

## Execution notes (for subagent-driven development)

- Models:
  - Implementers: sonnet for Tasks 1, 2, 5 (docs part) and 6; the most capable model for Tasks 3 and 4 (async delivery contract, queue-full and rebuild paths) and the e2e tests of Task 5.
  - Reviewers: the most capable model for Tasks 3, 4 and 5; sonnet for 1, 2 and 6.
  - Final whole-branch review and its one fix wave: the most capable model.
- The ledger lives in `.superpowers/sdd/2026-11-27-kafka-sink/`. Before deleting it, copy its rulings and deferred minors into `docs/superpowers/plans/2026-11-27-kafka-sink-decisions.md` (same format as the 4a record).
- Docker is required for Tasks 3–6. If it is unavailable, stop and report; do not skip the suites.
