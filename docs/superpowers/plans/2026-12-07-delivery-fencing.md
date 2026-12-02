# walle Delivery Fencing (plan 12a-F) Implementation Plan

> **Owner decision (2026-12-07): "Yes, all of it."** Keep plan 12a on main and fix forward. Parts 1–4 below, with the coordinator's picks: a `Sink` trait method with a default (not a task-local), route-reserved fencing headers, an additive per-change `offset` in payload v1, a fencing receiver in the chaos test, and the site labelled experimental until the chaos test passes on PG 15/17/19.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** Close the zombie-delivery hole found by CI run 46774154053 as far as walle can, and give receivers a fencing token for the rest. A worker that loses its partition lease while a delivery is being written aborts the write if it is not complete; every delivery carries `walle-partition` and `walle-epoch`, and every change carries its log `offset`, so a receiver can reject stale deliveries exactly.

**Root cause (from the investigation, `plan-12a-zombie-delivery-report.md` in the session notes):** hyper writes a request on its connection task; dropping reqwest's `send()` future (what the guard race does on loss) cancels a request only before hyper starts writing it. A worker frozen mid-body for longer than the lease finished writing a stale batch on resume, after the new owner had redelivered newer changes. Every walle-side fence held (no commit, park or redelivery); the bytes were already owned by the HTTP client. Same class for at_least_once Kafka/NATS (client send buffers). exactly_once is unaffected.

**Architecture:** A new `walle_core::sink::Delivery<'a> { partition: u32, epoch: u64, offsets: &'a [u64], fence: &'a dyn DeliveryFence }` (`DeliveryFence::is_valid(&self) -> bool`; an always-valid fence for single mode and tests). `Sink::deliver_fenced(&self, batch, delivery) -> BatchOutcome` with a default that calls `deliver(batch)`; `SinkSession::write_fenced(&mut self, batch, delivery, commit) -> TxnOutcome` likewise defaulting to `write`. The worker always calls the fenced variants (both modes; static mode passes an always-valid fence and the process epoch; leased mode passes the partition guard and the partition epoch; offsets from the log entries or the parked entries). Payload v1 gains a per-change `offset` field (additive) when the sink has one; walle headers gain `walle-partition` and `walle-epoch`. The webhook sink streams its JSON body in chunks through a stream that checks the fence before yielding every chunk, the last included; on an invalid fence the stream errors and hyper aborts the request mid-body. Kafka and NATS at_least_once check the fence before each produce/publish.

**Tech Stack:** existing workspace; reqwest's streaming body (`reqwest::Body::wrap_stream`, needs the `stream` feature — check the workspace features; prefer an existing dependency such as `futures`/`bytes`; no new crate without a decision entry).

## Global Constraints

- Rust 1.100, MSRV 1.95, edition 2024, `unsafe_code` forbidden. `just ci` green after every task. Docker tests `#[ignore]` with `WALLE_TEST_PG`.
- Single mode and exactly_once semantics unchanged. Payload and record changes are additive (`offset`, two headers); existing golden tests change only where the new field/headers are intentionally added, and the config-digest golden test must not change.
- `walle-partition` and `walle-epoch` are reserved like the other `walle-` headers (routes cannot set them).
- The Kafka exactly_once record shape stays identical to at_least_once (`eos_record_shape_matches_at_least_once`), so EOS records carry the same headers and `offset`.
- The chaos test must still fail on genuine ordering bugs (keep and re-run the mutant check).
- Nothing is added to a source database. No benchmarks on CI. No push, merge, tag or version bump.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never reference other organizations or unrelated projects. Docs go to the site.

---

### Task 1: Label distributed mode experimental on the site

**Files:** `site/src/content/docs/concepts/scaling.md`, `deployment/kubernetes.mdx` (distributed section), `faq.md` (replicas answer), `limitations.md`.

- [ ] Add a short, visible note (Starlight `:::caution`) at the top of the distributed-mode content: "Distributed mode is experimental: under `at_least_once`, a worker that freezes mid-delivery can deliver one stale duplicate after a takeover (see Limitations). A fix is in progress." In `limitations.md` add the entry with the precise residual (from the report's docs wording).
- [ ] `just docs-check` (or the site check recipe) green. Commit `docs: mark distributed mode experimental`.

### Task 2: Core: `Delivery`, `DeliveryFence`, fenced sink methods, payload `offset`, fencing headers; worker passes them

**Files:** `crates/core/src/{sink.rs,payload.rs}`, `crates/worker/src/{partition.rs,partition/exactly_once.rs,lib.rs}`, `crates/testkit/src/{memory_txn_sink.rs,sink_conformance.rs}` and any test sinks, the reserved-header checks (rg `starts_with("walle-")`).

- Interfaces as in Architecture. `payload::HEADER_PARTITION = "walle-partition"`, `payload::HEADER_EPOCH = "walle-epoch"`. Payload v1 serialization takes an optional offset per change (`ChangeV1` with `offset: Option<u64>` serialized only when present, so callers without one produce today's bytes).
- Worker: build `Delivery` for every sink call on both the log path and the retry path, and for every exactly_once `write`; offsets come from `LogEntry.offset` / `Parked.log_offset`; the fence is the partition's guard (leased) or an always-valid fence (static). The worker's existing guard check and race stay.
- Tests: unit tests that the worker passes the right partition, epoch and offsets on both paths and modes (a recording test sink); payload golden test: unchanged without offset, new golden with offset; reserved-header test for the two new names; single-mode equivalence (a sink implementing only `deliver` behaves as before).
- [ ] TDD, `just ci`, commit `feat(core): delivery context with fence, partition, epoch and offsets`.

### Task 3: Webhook: fenced chunked body, headers, offset; the regression test

**Files:** `crates/sinks/webhook/src/lib.rs` (and a new module if large), `crates/sinks/webhook/tests/`, `crates/worker/tests/` or `crates/bin/walle/tests/` for the leased regression test.

- `deliver_fenced`: serialize the batch (payload v1 with offsets), send headers `walle-partition`, `walle-epoch` (plus the existing ones), and stream the body in chunks of 64 KiB through a stream that checks `delivery.fence.is_valid()` before yielding every chunk, the last included; on invalid, yield an error so hyper aborts the request. Set `Content-Length` (so a truncated body is detectably incomplete) if reqwest allows it with a streaming body; otherwise rely on chunked framing (an unterminated chunked body is never a complete request). A fence that fails mid-body is a retryable failure of the batch (the worker then sees the loss and stops as today).
- **Regression test (must fail on main before the fix):** a leased worker (memory log/leases, `ManualClock` guard) delivering a large batch through the real webhook sink to a TCP server that reads the headers and a first part of the body, then stops reading; expire the guard while the write is blocked; then let the server read again; assert the server never receives a complete request for that batch (and the worker stops the partition as lost). Capture RED on the pre-fix code.
- Tests also for: headers present, offsets in the body, a complete delivery with a valid fence unchanged, wiremock-based existing tests green.
- [ ] TDD, `just ci`, webhook Docker/e2e subset on PG 17, commit `fix(webhook): abort a delivery whose lease is lost mid-body`.

### Task 4: Kafka and NATS at_least_once: fence before each produce, headers and offset

**Files:** `crates/sinks/kafka/src/{lib.rs,record.rs,txn.rs}`, `crates/sinks/nats/src/{publish.rs,message.rs,txn.rs}`, their tests.

- `deliver_fenced`: check the fence before each produce/publish; stop producing the rest of the batch when it fails (retryable failure for the unsent changes). Records/messages carry `walle-partition`, `walle-epoch` and the payload's `offset`; exactly_once `write_fenced` carries the same headers and offsets (record shape equality test stays green; update its expectations to include the new headers).
- Document the residual in code docs: messages already handed to librdkafka / async-nats buffers before the loss can still be flushed after a resume.
- [ ] TDD (unit tests with test producers where available; Docker suites for Kafka and NATS on PG 17), `just ci`, commit `fix(sinks): fence kafka and nats at_least_once produces; fencing headers`.

### Task 5: Chaos test: a fencing receiver and separate stale-duplicate accounting

**Files:** `crates/bin/walle/tests/distributed_chaos.rs`, `tests/common/mod.rs`.

- The webhook receiver tracks the highest `walle-epoch` per `walle-partition` and answers 409 to a lower epoch (the delivery is not recorded as delivered). Count rejected stale deliveries separately and print them; they never fail the test. The D10 order check runs over accepted deliveries and must have zero violations; exactly_once checks unchanged.
- Add a second receiver mode used by one extra check: record everything (no fencing) and classify each out-of-run delivery as either a stale duplicate (a version already delivered, from a lower epoch than the partition's highest) or a genuine violation; genuine violations fail the test.
- Mutant check (local, uncommitted): remove the worker's self-fencing as in plan 12a Task 12; the test must fail with genuine violations. Record the result.
- [ ] Run 3 times on PG 17, commit `test: fencing receiver in the chaos test`.

### Task 6: Docs, verification, experimental label decision

**Files:** `site/src/content/docs/{concepts/delivery.md,concepts/scaling.md,sinks/webhook.md,sinks/kafka.md,sinks/nats.md,limitations.md,reference/...}`, `HANDOFF.md`, the plan 12a decisions file's execution record.

- [ ] Write the precise at_least_once guarantee and the receiver recipe (reject a lower `walle-epoch` per `walle-partition`, or apply a change only if its `offset` is greater than the last applied for its key), document the new headers and `offset`, the webhook mid-body abort and the Kafka/NATS client-buffer residual. HANDOFF section "Delivery fencing (plan 12a-F)".
- [ ] Verify: `just ci`, `cargo deny check advisories licenses sources`, `cargo +1.95 check --workspace --locked`, `just ui-check`, docs check; `cargo test --workspace --no-fail-fast -- --ignored` on PG 17, 15, 19 (one at a time); the chaos test looped 5 times on PG 15.
- [ ] Remove the experimental label only if the chaos test passed every run on PG 15, 17 and 19; otherwise keep it and report. Commit `docs: delivery fencing`.
