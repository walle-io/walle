# walle Built-in Transforms and the Output Model (plan 16a) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a pipeline can mask, hash, cast, compute, set, drop and explode fields declaratively in `walle.yaml`, and one
input change can become zero to N output changes without weakening per-key order, idempotency or exactly-once.

**Architecture:**
- `Change` gains a derived `output_index` (never stored).
  - `idempotency_key`, payload v1 and the Kafka/NATS headers carry it only when it is above 0, so unfanned changes
    stay byte-identical.
- The column rules of `crates/transform` gain shaping fields, applied in the existing `columns` stage with its
  per-(table, schema version) cache.
- New CEL entry points: `compute`, `drop_if` and `explode`. Plus a new variable, `out`: the change as it will be
  delivered, readable by `drop_if` and `route`.
- `Verdict::Deliver` carries one or more outputs.
- The worker treats each input's outputs as one unit, on the at-least-once, at-most-once and exactly-once paths and
  on their retry paths.

**Tech Stack:** the existing workspace, plus two direct dependencies that are already in `Cargo.lock` transitively:
`hmac 0.13` and `sha2 0.11` (RustCrypto). They add no new crate or license, so `deny.toml` and `about.toml` don't
change. Rust toolchain 1.100.0; MSRV raised to 1.100 (K1).

**Spec:** [`2026-12-14-transforms-decisions.md`](2026-12-14-transforms-decisions.md): T1–T7, B1–B3, O1 and K1 apply to
this plan. Read it first, then plan 6's rulings R1–R10 in [`2026-11-29-filters.md`](2026-11-29-filters.md). R2
(expressions see source names), R3 (key columns kept), R4 (re-run at redelivery), R7 (unknown schema) and R8 (routes
that split keys) all still hold.

Code to read:
- `crates/transform/src/{lib,config,columns,cel}.rs`
- `crates/worker/src/{lib,partition,recorder}.rs` and `crates/worker/src/partition/exactly_once.rs`
- `crates/core/src/{change,payload,sink}.rs`
- `crates/sinks/{kafka/src/record.rs,nats/src/message.rs}`
- `crates/bin/walle/src/{config,describe}.rs`
- `crates/api/src/catalog.rs`
- `crates/telemetry/src/instruments.rs`

## Global Constraints

- **Unfanned output is unchanged byte for byte.** A change with `output_index == 0` keeps today's idempotency key,
  payload v1 bytes and headers. Every existing golden test passes untouched.
- **YAML names, all under `pipelines[].columns[]` rules:**
  - `name`: a rule's metric label, default `columns[<i>]`;
  - `mask`, `hash`, `cast`, `compute`, `set`, `drop_if`, `explode`.
  - No other new pipeline field.
- **Order inside one rule:**
  1. `compute` (CEL, reads the change as read: R2);
  2. `cast`, `mask`, `hash` on source-named columns;
  3. `set`;
  4. `include`, `exclude` and `rename` (existing);
  5. `drop_if` (CEL, may read `out`);
  6. `explode` (CEL, may read `out`).
  - `route` is then evaluated **per output**: its existing variables keep R2, and `out` is that output.
- **Wire names:**
  - payload v1 field `output_index`, serialized after `offset`, only when above 0;
  - header `walle-output-index` (const `HEADER_OUTPUT_INDEX` in `walle_core::payload`), only when above 0;
  - Kafka route field `key`;
  - metric names `walle.transform.duration` (histogram, seconds, labels `pipeline`, `function`) and
    `walle.transform.outputs` (counter, same labels);
  - filter reasons `drop_if` and `explode_empty`;
  - stage `compute` (covers `compute`, `drop_if` and `explode` errors).
- **Hashing:** lowercase hex HMAC-SHA256 of the value's canonical text (Task 2). The key comes from `hash.key`, at
  least 16 bytes, normally `${NAME}`-interpolated. `walle describe`, the API catalog and errors show it as
  `<redacted>`, always.
- **No change** to `.github/workflows/*` beyond the MSRV line (K1), and none to `deny.toml` or `about.toml`.
- **Never weaken or delete an existing assertion.** A test changes only where its expected `Verdict` or `Stage` set
  gains the new shape.
- **No Docker test in the `walle` crate.** Worker-level tests use the in-memory log, parking store and sinks from
  `walle-testkit`.
- **Housekeeping:**
  - Build with `-p`. Run `just ci` once per task.
  - Keep `target/` under ~15 GB. Remove any containers you start.
  - Conventional commits ending in `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.
  - Docs make no performance claims.

## Review Focus

1. **A fanned-out input whose outputs partly fail.**
   - Under `at_least_once` the whole input is parked once, never once per output, and redelivery sends all N again.
   - Under `exactly_once` a `Rejected` index rejects all its siblings.
   - Pinned in Tasks 4 and 5.
2. **A key column under `mask`, `hash` or `cast`.**
   - The payload's `key`, `before` and `after` all show the shaped value.
   - The group key, partitioning and order still use the value as read.
   - Pinned in Task 2.
3. **`explode` on a delete or a truncate (no `after`), on a non-list, or on an empty list.**
   - No `after` → one output, unexploded.
   - Not a list → failure in stage `compute`.
   - Empty list → filtered `explode_empty`.
   - Pinned in Task 3.
4. **A redelivered change must give identical outputs** (T4): the same count, indexes, keys and payload bytes.
   Covers `hash`, `compute` with `now()`-free CEL, and `explode`. Pinned in Task 4 by delivering, parking,
   redelivering and comparing bytes.
5. **The hash key must never be shown.** It must never appear in `walle describe`, the API catalog, a compile error,
   a WARN or a `Debug` output. Pinned in Tasks 2 and 7.

---

### Task 1: Output index on the wire, and the MSRV

**Files:**
- Modify: `crates/core/src/change.rs` (field, `idempotency_key`)
- Modify: `crates/core/src/payload.rs` (`ChangeV1`, `HEADER_OUTPUT_INDEX`)
- Modify: `crates/core/src/sink.rs` (the `Delivery` doc contract)
- Modify: `crates/sinks/kafka/src/record.rs`, `crates/sinks/nats/src/message.rs` (header)
- Modify: `Cargo.toml` (`rust-version = "1.100"`), `.github/workflows/ci.yml:231-239` (MSRV job to 1.100)
- Modify: every `Change { .. }` literal the compiler flags (add `output_index: 0`)

**Interfaces:**
- Produces: `Change::output_index: u32` (`#[serde(skip)]`, default 0, never stored in the log or the parked store).
- Produces: `walle_core::payload::HEADER_OUTPUT_INDEX: &str = "walle-output-index"`.

- [ ] **Step 1: Write the failing tests** in `change.rs` and `payload.rs`:
  - `idempotency_key_ignores_output_index_zero`: a change's key equals the existing golden value.
  - `idempotency_key_differs_by_output_index`: indexes 1 and 2 give two distinct keys, both different from index 0.
    The index is hashed as a 4-byte little-endian length-prefixed field after the position, only when above 0.
  - `payload_v1_output_index_only_when_fanned`: index 0 gives the exact existing golden bytes; index 2 adds
    `"output_index":2` immediately after `offset` (or after `position` when there is no offset).
  - In `record.rs` and `message.rs`: `output_index_header_only_when_fanned`. Index 0 gives exactly today's header
    list; index 3 adds `("walle-output-index", "3")` after the fencing headers.
- [ ] **Step 2: Run** `cargo test -p walle-core -p walle-sink-kafka -p walle-sink-nats` and expect the new tests to
  FAIL. (Use the package names from each crate's `Cargo.toml`.)
- [ ] **Step 3: Implement the field, the hashing, the payload field and the headers.** Update the `Delivery` rustdoc
  to say that fenced receivers order by `(offset, output_index)` lexicographically, where an absent `output_index` is
  0 (T6). Bump the MSRV in `Cargo.toml` and in the CI job.
- [ ] **Step 4: Run** `just ci` and expect PASS, with no existing golden test changed.
- [ ] **Step 5: Commit** `feat(core): output index for fanned-out changes (plan 16a)`.

### Task 2: Shaping built-ins: compute, cast, mask, hash, set

**Files:**
- Modify: `crates/transform/src/config.rs` (`ColumnRule` fields)
- Create: `crates/transform/src/shape.rs` (value operations: canonical text, cast, mask, HMAC)
- Modify: `crates/transform/src/columns.rs` (compile; the `Projection` gains computed and set columns; apply)
- Modify: `crates/transform/src/cel.rs` (`Cel::compile_value` for `compute`: any result type)
- Modify: `crates/transform/Cargo.toml`, root `Cargo.toml` (`hmac`, `sha2` as workspace deps)
- Test: unit tests in `shape.rs` and `columns.rs`

**Interfaces:**
- Produces on `ColumnRule`:
  - `name: Option<String>`
  - `compute: BTreeMap<String, String>` (output column → CEL)
  - `cast: BTreeMap<String, CastType>`, where `CastType` is `text | int | float | decimal | bool | json`
  - `mask: BTreeMap<String, MaskSpec { keep_first: u8, keep_last: u8 }>` (both default 0)
  - `hash: Option<HashSpec { columns: Vec<String>, key: Secret }>`
  - `set: BTreeMap<String, serde_yaml::Value>` (scalars only)
- `Secret` is a newtype whose `Debug` and `Serialize` print `<redacted>`.
- Produces: `shape::canonical_text(&Value) -> Cow<str>`, used by mask, hash and `cast: text`.

- [ ] **Step 1: Write the failing tests.**
  - `canonical_text_forms`:
    - Text as-is; Int, Float and Decimal as decimal text; Bool as `true` or `false`.
    - UUID hyphenated lowercase; Date `YYYY-MM-DD`.
    - Timestamps RFC 3339 with microseconds and `Z` (TimestampTz) or no offset (Timestamp); infinities as
      `infinity` and `-infinity`.
    - JSON compact; Bytes as lowercase hex.
  - `mask_keeps_ends_and_hides_length`:
    - `"5551234567"` with `keep_last: 4` gives `"****4567"`.
    - `"ab"` with `keep_first: 1, keep_last: 4` gives `"****"`.
    - Null stays Null.
    - The result is always Text.
  - `hash_is_hmac_sha256_hex`: key `"aaaaaaaabbbbbbbb"`, value Text `"alice@example.com"`. Expected: the RFC 2104
    HMAC-SHA256 of that pair as lowercase hex, computed in the test with `hmac` directly. Null stays Null; bytes hash
    their raw bytes.
  - `cast_conversions_and_failures`:
    - Text `"42"` to int gives 42; Text `"x"` to int is an error naming the column and both types.
    - Int to text gives `"42"`; Json to text is compact text; Decimal to float.
    - Any value to json; Text `"true"` to bool.
  - `rule_order_compute_then_shape_then_project`. A rule on `public.users` with:
    - `compute: {email_domain: "after.email.split('@')[1]"}`
    - `mask: {phone: {keep_last: 4}}`
    - `hash: {columns: [email], key: "aaaaaaaabbbbbbbb"}`
    - `set: {region: "eu"}`
    - `exclude: [secret]`
    - `rename: {email: email_hash}`

    Expected: `after` holds `email_hash` (hex), the masked `phone` and `email_domain` computed from the clear email,
    plus `region = "eu"`, and no `secret`. `before` has the same mask and hash but no computed or set columns (T7).
    The derived schema lists computed and set columns after the source columns.
  - `key_column_shaped_in_payload_not_in_group_key` (Review Focus 2): hash the key column `id`. Assert that
    `key`, `before` and `after` show the hex, while `Change::group_key()` of the input, which the worker took before
    the transform, is unchanged.
  - `compile_errors`:
    - A column named in two of mask, hash and cast → "is shaped twice".
    - A `compute` or `set` name that collides with a source column or with another → "already a column".
    - `hash.key` shorter than 16 bytes → "hash.key must be at least 16 bytes".
    - A `set` value that is a map or a list → "set values must be scalars".
    - Field paths as `columns[i].mask.phone` and so on.
  - `hash_key_never_printed`: the `Debug` of the compiled `Transform`, every `CompileError` and every WARN captured
    in the test contain no byte sequence of the key.
- [ ] **Step 2: Run** `cargo test -p walle-transform` and expect FAIL.
- [ ] **Step 3: Implement** the config fields (with `///` docs, since the reference docs are generated from them),
  compilation, and `shape.rs`.
  - **`compute`:** evaluated once per change on the as-read change (R2). The result converts to a `Value`:
    bool, int, double and string to the same; uint to Int, with an error above `i64::MAX`; bytes to Bytes; null to
    Null; list and map to Json; timestamp to TimestampTz.
  - **Computed and set columns** join only `after` (T7). They are skipped when there is no `after`.
  - **Mask, hash and cast** apply to `key`, `before` and `after` wherever the column appears.
  - **Errors:** a cast or compute failure is a `TransformError`. `compute` errors use the new `Stage::Compute`, and
    cast errors use `Stage::Columns`.
- [ ] **Step 4: Run** `cargo test -p walle-transform` and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(transform): compute, cast, mask, hash and set column rules (plan 16a)`.

### Task 3: `out`, `drop_if`, per-output route and `explode`

**Files:**
- Modify: `crates/transform/src/cel.rs`: the variable `out`; split `apply` into `filter(&Change)` and
  `route(&Change /*as read*/, &Change /*output*/)`; compile `drop_if` and `explode`.
- Modify: `crates/transform/src/lib.rs`: `Verdict`, `FilterReason`, `Stage`, and `Runner::apply` order.
- Modify: `crates/transform/src/config.rs`: `drop_if: Option<String>`, `explode: Option<ExplodeSpec { expr: String,
  as: String }>`.
- Test: `crates/transform/src/lib.rs` and `cel.rs` tests.

**Interfaces:**
- Produces:
  - `Verdict::Deliver(Outputs)`, where `pub enum Outputs { One(Change), Many(Vec<Change>) }` (no allocation for one
    output, no new dependency) with `output_index` set to 0..N, and `Outputs::len`, `Outputs::into_iter`.
  - `FilterReason::{DropIf, ExplodeEmpty}`, as strings `drop_if` and `explode_empty`.
  - `Stage::Compute`.
  - `Transform::route_may_split_keys` is also true when any route expression reads `out`.
- `out` is a CEL map with the same keys as the top-level variables (`op`, `source`, `schema`, `table`, `key`, `before`,
  `after`, `changed`, `schema_version`, `txn`, `origin`). It is built from the output change with delivered column
  names, and converted only when read. It is a compile error in `filter` and `compute` ("`out` is only available in
  drop_if, explode and route").

- [ ] **Step 1: Write the failing tests.**
  - `drop_if_sees_out`: with `compute: {big: "after.total > 100"}` and `drop_if: "!out.after.big"`, a total of 50 is
    `Filtered(DropIf)` and 150 is delivered.
  - `route_reads_out_and_keeps_r2`. The rule renames `email` to `mail`.
    - `route: {topic: "after.email"}` still works, since R2 holds.
    - `route: {topic: "out.after.mail"}` works too.
    - `out.after.email` is a CEL "no such key" error in stage `route`.
  - `explode_fans_out_in_order`. The rule has `explode: {expr: "after.items", as: "item"}`, and `after.items` is the
    JSON `[{"sku":"a"},{"sku":"b"},{"sku":"c"}]`.
    - Three outputs with `output_index` 0, 1 and 2.
    - Each `after.item` is the element as Json, with the other columns intact.
    - Equal `key`, equal group key.
    - The route is evaluated per output: `topic: "'t-' + out.after.item.sku"` gives `t-a`, `t-b` and `t-c`.
  - `explode_edge_cases` (Review Focus 3):
    - A delete with no `after` gives one output, index 0, unexploded.
    - An expression that returns a non-list fails with `Stage::Compute`, message "explode returned <type>, not list".
    - An empty list gives `Filtered(ExplodeEmpty)`.
    - `as` colliding with a column is a compile error.
  - `filter_cannot_read_out`: the compile error above, with field `filter`.
  - `existing_runner_tests_hold`: every existing test in `lib.rs` and `cel.rs` passes with `Deliver` holding one
    output.
- [ ] **Step 2: Run** `cargo test -p walle-transform` and expect FAIL.
- [ ] **Step 3: Implement** the runner order: selection, `filter`, then the matching rule's shaping (Task 2), then
  `drop_if`, then `explode`, then `route` per output.
  - Clone the as-read change only when a route expression exists and either the rule shapes or explodes. With no
    route, or no rule, there is no clone (the identity short-circuit stays).
- [ ] **Step 4: Run** `cargo test -p walle-transform` and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(transform): out variable, drop_if, per-output route and explode (plan 16a)`.

### Task 4: Worker fan-out: at-least-once and at-most-once, log and retry paths

**Files:**
- Modify: `crates/worker/src/partition.rs` (`Plan`, `Prepared`, `Retried`, outcome mapping, `FILTER_REASONS`)
- Modify: `crates/worker/src/lib.rs` (module doc: the T6 unit rule)
- Test: `crates/worker/src/partition.rs` tests, or the existing in-memory worker test module

**Interfaces:**
- Consumes: `Verdict::Deliver(Outputs)` from Task 3.
- Produces: `Plan::Send { outputs: u32 }`.
  - `Prepared` and `Retried` keep their flat `changes`, `keys` and `offsets` vectors: an input's N outputs take N
    consecutive slots that share its offset and group key.
  - `BatchOutcome` maps back per input: the input's outcome is its first `Err` in output order, else `Ok`.

- [ ] **Step 1: Write the failing tests.** Use the in-memory sink with scripted per-message outcomes and a pipeline
  whose rule explodes `after.items`.
  - `fanout_delivers_outputs_in_slot`: the inputs are A (3 items), B (1) and C (2), with keys k1, k2 and k1. The sink
    sees A0 A1 A2 B0 C0 C1 in that order, and the fencing offsets repeat per input.
  - `fanout_partial_failure_parks_input_once` (Review Focus 1, `at_least_once`): A1 fails retryable.
    - Exactly one parked entry for A, at A's offset.
    - C (same key k1) is held behind it. B is unaffected.
    - At redelivery the sink receives A0 A1 A2 again, with the same idempotency keys as the first attempt.
  - `fanout_at_most_once_failure_tombstones_input`: A2 fails, and one tombstone is written for A.
  - `fanout_redelivery_is_byte_identical` (Review Focus 4): A's three payloads (with `hash`, `compute` and `explode`)
    are equal byte for byte across the first attempt and the redelivery.
  - `explode_empty_counts_filtered`: `walle.filtered{reason="explode_empty"}` is 1 and the batch commits past it.
- [ ] **Step 2: Run** `cargo test -p walle-worker` and expect FAIL.
- [ ] **Step 3: Implement.**
  - The outcome map keyed by offset (`outcome.extend(prepared.offsets…)`) must keep an input's first error rather
    than its last result.
  - The `per_message_outcome == false` path (all-or-nothing sinks) needs no change beyond the counts.
  - Extend `FILTER_REASONS` and `FilteredCount`, and update the module doc.
- [ ] **Step 4: Run** `cargo test -p walle-worker` and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(worker): deliver fanned-out changes as one unit (plan 16a)`.

### Task 5: Worker fan-out under exactly-once

**Files:**
- Modify: `crates/worker/src/partition/exactly_once.rs`
- Test: its test module, which uses `walle-testkit`'s `memory_txn_sink`

**Interfaces:**
- Consumes: Task 4's `Plan::Send { outputs }` and slot layout.

- [ ] **Step 1: Write the failing tests.**
  - `eos_rejected_output_rejects_siblings` (Review Focus 1): the transactional sink returns `Rejected([(1, fatal)])`
    for A1 of A0 A1 A2 B0. The worker drops A0, A1 and A2, handles A once per `exhausted`, as ruling R2 of
    `2026-11-28-exactly-once.md` handles any rejected change, and rewrites only B0, so the committed transaction holds B0 alone.
  - `eos_fanout_commit_offset_past_input`: after A0 A1 A2 B0 commits, the committed `SinkCommit` offset is past B,
    and a restart redelivers nothing.
  - `eos_retry_path_fanout`: a parked A redelivered on the retry path is written as A0 A1 A2 in one transaction.
- [ ] **Step 2: Run** `cargo test -p walle-worker exactly_once` and expect FAIL.
- [ ] **Step 3: Implement.** Expand each `Rejected` index to every index of the same input, dedupe, and sort
  ascending before the existing drop-and-rewrite logic.
- [ ] **Step 4: Run** `cargo test -p walle-worker` and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(worker): exactly-once treats an input's outputs as one unit (plan 16a)`.

### Task 6: Re-keying: the Kafka `key` route field

**Files:**
- Modify: `crates/sinks/kafka/src/sink.rs` (`route_fields` gains `key`, `RouteKind::Text`)
- Modify: `crates/sinks/kafka/src/record.rs` (the record key is the route's `key` when set, else the group key)
- Modify: `crates/bin/walle/src/config.rs` (the WARN at config load)

**Interfaces:**
- The Kafka record key is the UTF-8 bytes of `route.key` when set. `produce.rs`'s per-key ordering and failure
  logic keeps using `group_key()`: re-keying never changes walle's own order.

- [ ] **Step 1: Write the failing tests.**
  - `record_key_from_route`: with `route.key = "customer-42"`, the record key is `b"customer-42"`. Without it, the
    key equals `group_key()` (the existing test stays).
  - `produce_orders_by_group_key_not_record_key`: two changes of one source key with different route keys still
    fail and hold together.
  - In `config.rs`: `rekey_warns`. A Kafka pipeline with `route: {key: "string(after.customer_id)"}` loads with one
    WARN containing "re-keys records" and "order across source keys that share a new key is not guaranteed". It
    warns even when the expression reads only `key` (T3).
- [ ] **Step 2: Run** `cargo test -p walle-sink-kafka -p walle` (unit tests only) and expect FAIL.
- [ ] **Step 3: Implement** the route field, the record key and the WARN.
- [ ] **Step 4: Run** the same tests and expect PASS, then run `just ci`.
- [ ] **Step 5: Commit** `feat(kafka): key route field for re-keying records (plan 16a)`.

### Task 7: Per-rule metrics, walle.yaml wiring, describe, catalog, docs

**Files:**
- Modify: `crates/telemetry/src/instruments.rs`
  - `WorkerMetrics.transform_duration: Histogram<f64>` with `LATENCY_BOUNDARIES`;
  - `transform_outputs: Counter<u64>`.
- Modify: `crates/transform/src/lib.rs`: the runner accumulates per-rule elapsed time and output counts per batch;
  `Runner::take_rule_stats() -> Vec<(Arc<str>, Duration, u64)>`.
- Modify: `crates/worker/src/recorder.rs`: `STAGES` gains `Compute`; `transform_rule(name, elapsed, outputs)`
  records once per rule per batch.
- Modify: `crates/bin/walle/src/config.rs`: parse the new fields, with `${NAME}` interpolation as today.
- Modify: `crates/bin/walle/src/describe.rs`, `crates/api/src/catalog.rs`: show the new fields as written, with the
  hash key as `<redacted>`.
- Modify: the site docs page that documents `filter`, `route` and `columns` (under `site/src/content/docs/concepts`;
  `grep -rl on_transform_error site/src/content/docs` finds it). Add a "Transforms" section
  with one example per built-in, the fan-out and re-key ordering notes (T3, T6), and determinism (T4).
- Modify: `README.md`'s feature list, one line.
- Regenerate: reference docs and the changelog with the repo's `just` recipes (see the `justfile`).
- Modify: `docs/superpowers/plans/2026-12-14-transforms-decisions.md`: the status line and the execution record.

- [ ] **Step 1: Write the failing tests.**
  - `recorder.rs` `transform_rule_metrics`: two batches through a rule named `pii` record two histogram samples and
    the summed outputs, with `pipeline` and `function="pii"` attributes. An unnamed rule `i` is labelled
    `columns[i]`.
  - `config.rs` `parses_builtins`: a YAML pipeline using every new field round-trips into `TransformConfig`. A
    `${HASH_KEY}`-interpolated key is set.
  - `describe.rs` and `catalog.rs` `hash_key_redacted` (Review Focus 5): neither the output nor the JSON contains the
    key's value, and both contain `<redacted>`.
- [ ] **Step 2: Run** `cargo test -p walle-worker -p walle -p walle-api` (unit tests) and expect FAIL.
- [ ] **Step 3: Implement**, then write the docs and regenerate.
- [ ] **Step 4: Run** `just ci` and expect PASS. Check the generated reference lists every new field with its
  rustdoc text.
- [ ] **Step 5: Commit** `feat: built-in transform metrics, config and docs (plan 16a)`.
