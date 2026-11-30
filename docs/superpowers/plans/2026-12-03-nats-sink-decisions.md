# Plan 9 decisions: open questions and recommended answers

These questions are for the owner, about [plan 9](2026-12-03-nats-sink.md). The plan's tasks follow the recommended answers. Each entry names what it would change and the tasks it touches. When execution starts, this file becomes the execution record (rulings and deferred minors), as for earlier plans.

## Needing the owner

**D1. What `exactly_once` means for NATS.**
- **Recommended: JetStream atomic batches plus an offset marker.** It is a real `TransactionalSink`, like Kafka's. Each write is one ADR-50 atomic batch: the changes, then a marker message on `walle.offsets.<pipeline>.<partition>` in the same stream, carrying *K*, *S* and the epoch. Older sessions are fenced with `Nats-Expected-Last-Subject-Sequence`. Its exactly-once does not depend on `duplicate_window`.
  - Requirements:
    - nats-server ≥ 2.12.1;
    - stream `allow_atomic: true`;
    - all of a pipeline's subjects in one stream;
    - at most 999 changes per write (the worker sends at most 500).
  - Consumers see marker messages unless they filter by subject.
- **Alternative: dedup only.** `Nats-Msg-Id` set to the idempotency key, with the worker's `at_least_once` path. This is "no duplicates while every redelivery happens within `duplicate_window`" (2 min by default). A restart or a parked retry that lands later is stored twice, so I would not call it `exactly_once`. The plan gives `at_least_once` this property anyway, for free.
- **Touches:** Tasks 5 and 6, and README. Choosing the alternative removes Tasks 5 and 6 and drops `ExactlyOnce` from the capabilities.

**D2. `at_most_once`: wait for the ack or fire and forget?**
- **Recommended: wait for the JetStream ack, on the same pipelined path as `at_least_once`.** The worker commits first anyway, so waiting costs one round trip per batch, not per message. In return, a rejected or lost publish is tombstoned (`at_most_once_failed`) instead of vanishing silently, which keeps the no-silent-loss rule.
- **Alternative:** a `publish: core` mode, core NATS publishes plus one `flush`, which does not know whether a stream stored anything. If you want it, it is a small follow-up.
- **Touches:** Task 4.

**D3. `Nats-Msg-Id` on every non-atomic publish.**
- **Recommended: yes**, set to the idempotency key's 32 hex characters, so `at_least_once` redeliveries within the window are deduplicated by the server.
- **Cost:** one header per message, and the stream's dedup table holds one entry per message in the window.
- **Touches:** Task 2.

**D4. Should walle create streams?**
- **Recommended: not in this plan.** walle only reads and reports: a startup log line per subject pattern, and `walle check --connect` findings with `discard`, `duplicate_window`, `allow_atomic`, retention and replicas. Streams are infrastructure (the `nats` CLI, NACK, Terraform). A config-managed stream would make walle own retention and limits, which is the opposite of minimal footprint.
- **Deferred option:** `create_stream: { subjects, duplicate_window, ... }`, used only when no stream binds the subjects, never altering one.
- **Touches:** nothing now.

**D5. Illegal names in subjects.**
- **Recommended:**
  - A `{table}`, `{namespace}` or `{source}` value with `.`, whitespace, `*` or `>` makes that change `Fatal` (DLQ). This is the same rule as Kafka's illegal topic, with no escaping. Escaping would make subjects ambiguous and break `{{wildcard(i)}}`; CEL `route.subject` is the escape hatch.
  - A placeholder must fill a whole token.
  - The subject cap is 1024 bytes. The server only has `max_control_line` (4096), which also holds the reply subject and sizes, and walle subjects are short anyway (PG identifiers are at most 63 bytes, `{key}` is 26).
- **Touches:** Task 2.

**D6. The `{key}` token format.**
- **Recommended:** 26 lowercase base32 characters (RFC 4648, no padding) of the first 16 bytes of `blake3(group_key)`. That is fixed-length, subject-safe and readable, and 128 bits makes collisions irrelevant. It is pinned by a golden test, so it is stable like the group key.
- **Alternatives:** hex (32 characters), or `partition_for` as a number. A number would tie NATS subjects to walle's partition count; the hash lets the stream choose its own N with `{{partition(N, i)}}`.
- **Touches:** Task 2.

**D7. Hand-written atomic batch protocol, or `jetstream-extra`?**
- **Recommended: hand-written,** about 150 lines (`atomic.rs`). async-nats 0.53 has no batch API; its maintainers keep it in the orbit crate. `jetstream-extra` 0.3.0 has one, but it depends on async-nats 0.48, which would put two client versions in the build and lag security fixes such as those in 0.52 and 0.53.
- Revisit when async-nats or orbit tracks current releases. This is the one place where the "prefer maintained crates" rule loses to keeping one maintained client.
- **Touches:** Task 5.

**D8. Auth and permission errors: retryable or fatal?**
- **Recommended: retryable for the batch, logged at ERROR.** A wrong password or a missing publish permission is an operator fix. Dead-parking every change would turn it into DLQ work. A publish permission violation also cannot be attributed per message: it arrives as an async server error and the publish times out.
- **Fatal** remains for message-specific rejections: too large, invalid subject or header, expected-stream mismatch.
- **Touches:** Task 4.

**D9. `exactly_once`: a server rejection of the whole batch that cannot be traced to one change.**
- **Recommended: `Rejected` with every index of the batch** (all dead-parked, redrivable). The same applies to Kafka when a broker rejects a whole produce batch. Local checks catch the known causes first: payload versus `max_payload` and `max_msg_size`, header size, and the subject bound by the stream. So this should need an operator mismatch.
- **Alternative:** `Retry`, which blocks the partition until an operator fixes the stream.
- **Touches:** Task 6.

**D10. Metadata headers and content type.**
- **Recommended:** the Kafka header set, the same names and values, plus `Nats-Msg-Id`, and no `content-type` header. `walle-payload-version: 1` already defines the body, and the payload is byte-identical to Kafka's value.
- **Alternative:** add `content-type: application/json`, about 30 bytes per message.
- **Touches:** Task 2.

## Smaller decisions (recommended, change only if you object)

- **D11. Crypto provider:** `aws-lc-rs`, which walle's rustls already uses; `ring` is left off. If async-nats cannot build without `ring`, Task 1 stops and reports.
- **D12. Default build:** feature `nats` is default-on (pure Rust, no C toolchain).
- **D13. Creds-file test:** operator-mode JWT and creds fixtures, generated once with `nsc` inside `natsio/nats-box` and committed as test-only files with their regeneration commands. TLS material is a committed, test-only PEM set (`crates/testkit/fixtures/nats/tls`: CA, server and client certificates and keys, valid for 100 years, with regeneration commands in the fixtures README); the sink tests read it through `TlsMaterial` and the testkit mounts it into the NATS container. Nothing is generated at test time.
- **D14. Minimum server versions:** any JetStream server for `at_most_once` and `at_least_once` (tested on 2.15.3); 2.12.1 for `exactly_once`, which open checks.
- **D15. Offsets subject:** a configurable `transactions.offsets_prefix` (default `walle.offsets`). It must be bound by the stream that binds the data subjects. No `Nats-Rollup` on markers: old markers stay until stream limits remove them, and walle only reads the last one. A data subject under the prefix is `Fatal`.
- **D16. Core change:** a new optional `SinkFactory::check` hook (a boxed future of findings) for `walle check --connect`. It defaults to `None`, so other sinks are untouched.
- **D17. Defaults:**

  | setting | default | why |
  |---|---|---|
  | `ack_timeout_ms` | 10000 | Kafka's `message_timeout_ms` is 30000; a NATS ack is faster |
  | `max_in_flight` | 1024 | |
  | `connect_timeout_ms` | 5000 | |
  | `transactions.timeout_ms` | 5000 | it must stay under the server's 10 s batch-abandon timer |

- **D18. CI cost:** one more image pull (`nats:2.15.3-alpine`, about 10 MB). The NATS suites should add under 60 s. Only one test waits the 11 s batch-abandon timer.

## Owner rulings (2026-11-30)

The owner approved the plan with the recommended answers to D1–D18, plus these additions:
- **D1:** walle MUST refuse to start an `exactly_once` NATS pipeline when any of these holds:
  - the server is older than 2.12.1;
  - the stream lacks `allow_atomic`;
  - the stream does not bind the pipeline's subjects plus `walle.offsets.<pipeline>.*`.
  The error names what is missing, and `walle check --connect` reports the same.
  - Implementation: the fatal `open` (Task 6) surfaces as `WorkerError::SinkOpen`, which stops the process.
  - Task 6 also checks that the stream binds the template's subject pattern (`subject_matches` against the stream's `subjects`), not only the marker subject.
  - Task 7 adds `e2e_nats_exactly_once_refuses_to_start_without_allow_atomic`, which asserts that walle exits with an error naming `allow_atomic`.
- **D5:** escaping illegal names in subjects is noted as a possible later item (HANDOFF deferred list).
- **D7:** the hand-written atomic protocol MUST be covered thoroughly by the transactional conformance suite (`eos_conformance`) plus the `atomic_` tests.

## Rulings

Ruling — why — cost if wrong. Decided during execution.

- **P1.** Test-only entry points (`publish_atomic`, the stop-after-N hook, stream and read helpers) are `pub` items in `walle_sink_nats::testing` (feature `testing`) wrapping the `pub(crate)` code. Why: integration tests cannot call `pub(crate)` items, and the feature is off in the binary. Cost if wrong: a slightly wider test API.
- **P2.** Sink metrics follow the pattern `walle_telemetry` already uses for instruments, with the names fixed by the plan. Why: one place for instrument names. Cost if wrong: a refactor of two counters.
- **P3.** The CI change is only a pull of `nats:2.15.3-alpine` in the existing docker job of `ci.yml`. Why: `main` changed `docker.yml` and `ci.yml` since the plan. Cost if wrong: none.
- **P4.** Models: opus implementers for T4, T5 and T6, sonnet for T1, T2, T3, T7 and T8; sonnet reviewers except opus for T4 to T7; opus final review. Why: the publish, atomic and open paths carry the correctness risk. Cost if wrong: review rework.
- **T1-a.** Ignore RUSTSEC-2026-0620 in `deny.toml` with a reason. Why: the affected AVX-512 backend of `curve25519-dalek` 4.1.3 compiles only on nightly, walle builds on stable, and `nkeys` only signs the server nonce with the operator's own seed (no attacker-chosen point). Cost if wrong: a silenced advisory the owner would rather handle by dropping nkey and creds auth.
- **T1-b.** No `websockets` feature: `servers` accepts only `nats://`, `tls://` or bare `host:port`. Why: YAGNI, keeps dependencies small. Cost if wrong: add the feature later.
- **T4-a.** Per-key stop-and-wait inside one `deliver`: a key's next change is published only after the previous one was acked Ok; different keys stay pipelined under `max_in_flight`; a failed or timed-out change stops its key (later ones are reported `EARLIER_KEY_FAILED`, not sent). Why: keeps D3 (`Nats-Msg-Id` dedup) and makes per-key order exact. Cost if wrong: a key with k changes in one batch takes k round trips (hot-key throughput, documented in the README); the alternative is dropping `Nats-Msg-Id` (reverting D3).
- **T4-b.** The raw `STREAM.NAMES` request with a subject is accepted (async-nats 0.53 has no API for it); the meter is passed to `NatsSinkFactory::new(&meter)`; testkit `Custom(String)` is accepted; installing `aws-lc-rs` as the rustls default is accepted when it is idempotent and ignores "already installed". Why: no cleaner option in 0.53. Cost if wrong: swap the raw request when the crate adds an API.
- **T5-a.** `NoResponders` on a commit is `Transport`. Why: a 503 means no stream received the commit, so nothing of the batch is stored and a staged batch is abandoned. Cost if wrong: a duplicate batch, caught by the marker fence.
- **F-a.** `stream_by_subject` `NotFound` on reopen stays `Fatal`. Why: D1 treats a missing stream as an operator error, and a reopen after `Unknown` is rare. Cost if wrong: a worker stop during a stream recreation, restarted by the supervisor.

## Deferred minors

(Filled in during execution.)
