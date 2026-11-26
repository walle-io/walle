# Plan 5a execution record: rulings and deferred minors

These are the decisions taken while executing [plan 5a](2026-11-27-kafka-sink.md). They were copied from the execution ledger before it was deleted. Test results and per-test wall times are in HANDOFF.md, "Kafka sink (plan 5a, 2026-11-27)".

The owner approved the plan as written, including:
- the 5b exactly_once design;
- the 5a/5b split;
- `lz4` as the default compression;
- the opaque binary record key;
- deferring MSK IAM;
- the `walle-offsets` topic;
- the documented offsets-retention fallback.

## Rulings

Each ruling ends with its cost if wrong.

- Pre-flight, Ruling P1: Task 4 may modify `crates/testkit/src/kafka.rs` to add `start_with_env`, which its own test needs. — Cost if wrong: none.
- Pre-flight, Ruling P2: for the Task 5 e2e ordering check, the implementer picks between the existing helper and a `PgLog` comparison; the reviewer judges how strong it is. The test ended up doing both, plus contiguous values per key. — Cost if wrong: a weaker assertion, caught at review.
- Pre-flight, Ruling P3 (models):
  - Implementers: sonnet for T1, T2 and T6; opus for T3, T4 and T5.
  - Reviewers: the same split.
  - Final review, the flake diagnosis and the fix wave: opus.
  - Cost if wrong: extra fix rounds.
- Task 3, Ruling T3-a (superseded by T3-c): the integration test target would use `required-features = ["testing"]` and CI `--all-features`. — Cost if wrong: a CI flag.
- Task 3, Ruling T3-b: in the per-key post-process, a later change keeps its own `Fatal` error. Otherwise, later changes of a failed key are `Retryable("not delivered: an earlier change of its key failed")`. The final review confirmed this is harmless, since the worker parks it behind its key's head. — Cost if wrong: message wording only.
- Task 3, Ruling T3-c: the crate dev-depends on itself with feature `testing`, the existing pattern in source-postgres and telemetry. CI is unchanged. — Cost if wrong: none.
- Task 3, Ruling T3-d: the SASL test broker uses the JVM image `apache/kafka:4.3.2`. The native image cannot run the SASL server (`Subject#doAs` is missing). The listener is named `CLIENT` because the image's startup script refuses `SASL_*` names without a JAAS file. — Cost if wrong: a ~691 MB image pull in CI and locally.
- Task 3, Ruling T3-e: the QueueFull livelock fix has two parts:
  - a config cross-check, `queue_max_kbytes × 1024 ≥ message_max_bytes`;
  - a `message_timeout_ms` deadline on the queue-full wait, after which the not-yet-enqueued rest of the batch is reported `Retryable`.
  - Cost if wrong: a little code.
- Task 6, Ruling T6-a: the flaky restart tests might hide real loss (an `Ok` outcome with the record absent), so they were diagnosed before review.
  - Root cause: the test harness. Stopping a container freed its IP, an overlapping test's container took it, and Docker Desktop's port forwarding then reached the wrong broker. The sink was correct.
  - Fix: the broker process is restarted inside a container that keeps running, and an in-process port allocator hands out ports in 20000..32000. A regression test covers it.
  - Cost if wrong: one extra dispatch.
- Task 6, Ruling T6-b: the stale HANDOFF verification numbers were resolved by the end-of-branch rerun, after the final fix wave. — Cost if wrong: none; the rerun was done.
- Final review, Ruling F-a: one fix wave.
  - Important 1: `topic.`-prefixed keys, aliases, `queuing.strategy`, and any key walle itself sets are rejected in `properties`.
  - Important 2: a README note that a client `message_max_bytes` above the topic's `max.message.bytes` makes the broker reject whole batches, so other changes are dead-parked (they can be redriven). The enqueue-path test was renamed and documented.
  - Minors: walle-set `ssl.*` keys without a `tls` block are rejected; a `message_timeout_ms > linger_ms` cross-check; a README note on the test build.
  - Then the full suite rerun.
  - Cost if wrong: none.
- Final, Ruling F-b (parked): a PG 19 `PortNotExposed` flake in `crates/testkit/src/pg.rs:74`. It is a pre-existing helper that this branch does not touch. It hit a different test in each of two PG 19 runs, and both tests pass alone. It is a follow-up, not fixed here. — Cost if wrong: an intermittent red PG 19 CI leg until it is fixed.

## Other recorded decisions

- Task 1: rdkafka 0.40.0 built cleanly, so the plan's 0.39.0 fallback was not needed.
- Task 3: beyond the plan, a change that fails at enqueue (encode error, illegal topic, local size check) stops later changes of its key from being sent at all, not only from being reported as failed. Readiness is probed with a raw `ApiVersions` request, so testkit does not depend on rdkafka.
- Task 4:
  - The rebuild is tested against a real librdkafka fatal state: the in-process mock broker injecting OUT_OF_ORDER_SEQUENCE.
  - `force_rebuild_for_test` is a `#[cfg(test)]` flag, since rdkafka has no safe way to force a fatal state.
  - Broker transport errors log at warn.
- Task 5: `example_kafka_pipeline_is_valid` checks that the commented block in `examples/walle.yaml` parses. The outage e2e test sets `retry.max: 2s`.
- Task 6: a container whose start fails is removed by its unique label (`walle.test.kafka=<pid>-<n>`).
- The two image pulls run in every PG leg of the CI matrix. This is a known CI cost and was not optimised.

## Deferred minors (not fixed unless marked)

The final review triaged every one of these "fine to defer".

- Task 1:
  - `KafkaConfig`'s `Debug` prints the free `properties` map, so a secret passed there (for example `ssl.key.password`) would show if the config were logged. It is never logged.
  - serde type and range errors for numeric fields and the untagged `brokers` value do not name the field.
  - Test gaps: `acks: leader` ignoring `max_in_flight`; numeric range rejections; a `sasl_*` protocol without a `sasl` block; an empty username.
  - Cosmetic: a test helper shadows `fatal`; the `""` sentinel in `OWNED`; hand-written `as_str` methods duplicate serde's names.
- Task 2:
  - There is no golden value test.
  - The escaped-braces test accepts a parse or render failure.
  - No cases for Message, Truncate, multi-byte names or an empty namespace.
- Task 3:
  - The SASL test does not check the error class or timing.
  - librdkafka's log level is read once, at build.
  - One topic `String` clone per in-flight record.
  - The Kafka tests and image pulls run in all five PG legs.
  - A residual port race (documented).
  - The codec test cannot prove a codec was applied.
  - The worst-case wait per change is about 2 × `message_timeout_ms`.
- Task 4:
  - A failed producer can still be dropped on a runtime worker by racing callers.
  - The fatal message is formatted in three places, and `{code}` reads wordy.
  - The producer is built under the write lock.
  - `eprintln!` in the outage test.
  - The unknown-topic test has no retry loop after `create_topic`.
  - The outage test always waits its 5 s read timeout.
- Task 5:
  - The e2e decoder does not check the source, origin or schema-version headers.
  - `read_topic` returns sorted-key JSON, a trap for positional decoding (documented).
  - The replay-tolerant helper's docstring overstates what it checks alone.
- Task 6:
  - The bindability check is weaker on macOS (`SO_REUSEADDR`) and has a check-then-release window (documented).
  - The process restart relies on the 4.3.2 image's `run` script exec'ing the broker (documented).
  - The regression test reads a capped record count.
  - Container cleanup uses the docker CLI, which may follow a different `DOCKER_HOST` than testcontainers.
  - A blocking `Command` runs on the failure path.
- Final re-review:
  - The hint for a walle-set `ssl.*` key without a `tls` block names `security.tls`.
  - The `Some("")` fallback (a walle-set key with no typed field) has no dedicated test.
