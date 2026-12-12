# Plan 16 (transforms and enrichment): design and decisions

Companion to `2026-12-14-transforms.md` (plan 16a). This file is the design for all of plan 16: what is built, in
which plan, and why. Each entry gives the question, the choice and why. Entries marked **owner** were decided by the
owner in the brainstorm (2026-12-10 to 2026-12-12). The rest are calls within the brief and the standing rules:
reliability and consistency first, per-key order and the delivery guarantees hold, latency matters, minimal
infrastructure, nothing is written to the source DB, maintained libraries, no benchmarks on GitHub runners and no
performance claims in the docs, reference docs generated from code, every release is `0.1.0-alpha.N`.

Status: **Plan 16a executed (2026-12-12/13); awaiting coordinator verification and merge**
Clarifications made while writing plan 16a, from reading the code, are marked "(16a)": T3, T5, B1, B3 and K1.

## Intent

walle replaces Sequin for the owner's own pipelines and is heading for an open-source launch. Both need transforms:
the migration needs them to be correct, and the launch needs them to be feature complete (owner: "as long as what we
plan and build is feature complete, we are ok"). Sequin's function kinds are the yardstick: filter, transform, route
and enrich, plus anything Python can do.

**Goals.** Reshape, filter, route, fan out and enrich changes before the sink, at three levels: declarative YAML on CEL,
SQL enrichment, and typed Python. A user function that is wrong is rejected when it loads, never discovered at runtime.

**Non-goals.** Joins across changes or windows (stateful stream processing). Untrusted or multi-tenant code (the
process pool isolates crashes, it is not a sandbox). Hot reload. Free-threaded Python until Polars publishes the wheel.

**Anti-goals.** Anything that weakens per-key order or the delivery guarantees silently. Any write to the source DB.
A cache of source data inside walle (owner: "the in-memory copy is just room for errors"). A Python failure that takes
the whole pipeline down when only one function or table is affected.

## Facts the design rests on

- `crates/transform` already has table and op selection, the CEL `filter`, CEL `route` (fields declared by each
  sink's `route_fields`), column `include`/`exclude`/`rename`, and `on_transform_error: dead | skip`. It runs per
  change after schema resolution, on the log path and on the retry path. The parked store keeps changes as read from
  the log, so **the transform re-runs at every redelivery** (`crates/worker/src/lib.rs`, ruling R4).
- `Change::idempotency_key` is blake3 over source, namespace, table and position. Kafka's record key is the group key
  (source, namespace, table, primary key). Sinks receive `&[Change]`.
- Changes are row-wise: `Row(Vec<Value>)` with about 20 value types. An Arrow batch must be built from rows in Rust;
  only the hand-off from Rust to Python is copy-free.
- Batches are per partition, capped at `max_batch`, and mix tables.
- Postgres sends only key columns in `before` unless the table is `REPLICA IDENTITY FULL`, and omits unchanged TOASTed
  columns from an update's `after`; the source fills them with `Null` and they are told apart only by `changed_cols`
  (`partial_update_fills_missing_columns_with_null` in `sources/postgres/src/convert.rs`).
- `Delivery` (`crates/core/src/sink.rs`) tells fenced receivers to apply a change only when its offset is above the
  last applied for its key. Payload v1 (`crates/core/src/payload.rs`) is a public contract.
- The schema registry learns a table's schema only from the stream, so a quiet table may have none yet.
- `walle.yaml` is read once at start; there is no config reload.
- ty 1.0 is out (2026-12-01). Its checker is published on crates.io (`ty_python_semantic`, `ruff_db`,
  `ty_module_resolver`, `ty_vendored`, all `0.0.24`, MIT, Rust 1.98) and documented as internal and unstable.
- Polars 2.2.0 ships only `cp311-abi3` wheels. PR #30861 (merged 2026-11-21) builds a `cp315-abi3.abi3t` wheel for
  free-threaded Python 3.15+, but no `abi3t` file is on PyPI yet. PEP 803 offers no stable ABI for 3.14t.
  Python 3.15.3 is out; PyO3 0.30.1 supports `abi3t`.

## Decisions

### Output model

- **T1 (owner). One change in, zero to N changes out, in the input's slot.** The outputs of one input are delivered
  together and in order, where the input would have been, so per-key order holds. Alternatives: strictly 0 or 1 out
  (no fan-out); rejected as not feature complete.
- **T2. The output index joins the idempotency key.** An output of a fanned-out change carries `output_index` (0-based);
  `idempotency_key` hashes it after the position. A change that is not fanned out (exactly one output, index 0) keeps
  today's key byte for byte, so dedup ids of existing pipelines do not change across the upgrade.
- **T3 (owner). Re-keying is allowed, with a warning.** A function may set the key the sink uses (Kafka record key,
  NATS subject token, webhook idempotency grouping). Partitioning still follows the source key, so two source rows
  that map to one new key may be on different partitions, and their relative order is not guaranteed. Config check
  warns, exactly like `route_may_split_keys` (R8), and the docs say so. Not a hard ban.
  (16a) Concretely: a new Kafka route field `key` sets the record key. SQS and SNS already route `message_group_id`;
  webhook, NATS and Redis have no record key. walle's own per-key order and failure logic keep using the group key,
  so re-keying never changes the order walle delivers in. Any `key` route warns, even one that reads only `key`.
- **T4. Functions must be deterministic.** Same input change, same outputs (count, order, keys, payload) on every
  redelivery. Built-ins are pure by construction (CEL, keyed HMAC). Python's contract states it; walle cannot enforce
  it, so the docs explain the consequence: a non-deterministic output count can duplicate or drop an output on retry.
  Enrichment is the one documented exception (E5).

- **T5. Stage order** (call). Per change, after schema resolution:
  1. table and op selection (as today, before schema resolution);
  2. the CEL `filter`, on the raw change, so dropped changes cost no enrichment query;
  3. enrichment (16b), one query per batch for the changes still wanted;
  4. built-ins: column rules, mask, hash, cast, computed and static fields (16a);
  5. Python functions (16c), in the order the pipeline lists them, each seeing the previous one's outputs;
  6. `route`, evaluated **per output**, after everything else, so it can read computed and enriched fields.
  Python's `Out` may set route fields directly; an explicit `Out` value wins over the `route` expression. Python's
  generated types describe the change **as step 5 receives it**: renamed, masked, cast and computed columns, plus
  the enrichment fields. A filter on enriched or computed fields is written as a Python function or as a built-in
  `drop_if` CEL expression evaluated in step 4. The batch becomes the unit of steps 3 and 5; steps 2, 4 and 6 stay per
  change.
  (16a) Plan 6's ruling R2 ("expressions see source names") stays: existing `route` expressions keep reading the
  change as read, so no existing config changes meaning. Computed, enriched and renamed fields reach `route` and
  `drop_if` through a new variable `out`: the output as it will be delivered.
- **T6. Fan-out and the receiver contract** (call). Today `Delivery` tells fenced receivers to apply a change only when
  its offset is above the last one applied for its key. N outputs share one offset, so the ordering token becomes
  `(offset, output_index)`, compared lexicographically, and sinks expose `output_index` wherever they expose the offset
  (payload field, Kafka/NATS header). A change that is not fanned out has index 0 and behaves exactly as today.
  The outputs of one input are **one unit**: under `exactly_once` a rejection of any output rejects all of that input's
  outputs; under `at_least_once` a failed output parks the input, and redelivery sends all N again, the earlier ones
  deduplicated by their idempotency keys (T2).
- **T7. Wire placement** (call). Computed and static fields join `after` as extra columns of the derived schema,
  exactly as renamed columns do today (`columns.rs`); they are not added to `before`. Enrichment results go in a new
  optional top-level `enriched` object (`{"<name>": {...} | null}`), an additive field of payload v1 documented as
  such, and the same field in every sink's encoding. On a delete, `join_on` reads `before` (a key column, or any column
  under `REPLICA IDENTITY FULL`); a value that is absent yields `null`, with no query.

### Built-ins (plan 16a)

- **B1. On CEL, row by row.** New YAML transforms: `mask` (fixed or partial, e.g. keep last 4), `hash` (keyed
  HMAC-SHA256, key from a secret or environment variable, so it is deterministic and not reversible by brute force of
  low-entropy values), `cast` (between walle value types, failure follows `on_transform_error`), computed fields from
  CEL expressions, and static or environment values. They extend the existing column rules and run in the same stage.
  (16a) They are new fields of the existing `columns[]` rules, with an optional `name` used as the metric label.
  The hash is HMAC-SHA256 as lowercase hex, an interoperable standard, using `hmac` and `sha2`. Both are already in
  `Cargo.lock` transitively, so no new crate or license. The key must be at least 16 bytes and is never shown.
- **B3 (16a, call). A built-in fan-out: `explode`.** A CEL expression returning a list. Each element becomes one
  output, placed in a named column of `after`, in list order. An empty list filters the change (`explode_empty`). It
  is the first producer of T1's fan-out, which lets 16a test T6 end to end before Python exists. It also covers the
  common "one event per order line" case without Python.
- **B2. No columnar engine.** DataFusion or Polars for built-ins would mostly add Row-to-Arrow conversion on small,
  mixed batches. Decided now; plan 16c's measurement records the Row-to-Arrow cost so the call can be revisited.

### Enrichment (plan 16b)

- **E1 (owner). No in-memory copy of source data.** Each batch queries the database directly; the docs state that
  enrichment adds I/O latency.
- **E2. One query per batch.** The user writes a query with one array parameter, e.g.
  `SELECT id, name, plan FROM customers WHERE id = ANY($1)`, plus `key` (the result column) and `join_on` (the change
  field). walle binds the batch's distinct join values and attaches each matching row to its changes under the
  enrichment's `name`. Never one query per change.
- **E3. Read-only, enforced.** A dedicated small pool; every query runs in `BEGIN READ ONLY` with a
  `statement_timeout`. Queries are prepared at start, so a typo or missing column fails startup.
- **E4. Where it runs.** The source by default; an optional `dsn:` points at a read replica.
- **E5. Failures and freshness** (call, corrected after review). A connection error or timeout is handled **exactly
  like a retryable sink failure** under the pipeline's guarantee: under `at_least_once` the affected changes are
  parked as retryable behind their keys and other keys keep flowing; under `exactly_once` the batch is not committed
  and is retried; under `at_most_once` they are tombstoned `transform_failed`. No new worker behaviour. An unmatched
  key yields `null`; `required: true` fails the change under `on_transform_error` instead (dead-parked, or
  tombstoned under `at_most_once`). A redelivered change reads fresh data, so it may carry newer values than
  the first attempt. Enrichment only adds fields: it never filters or fans out by itself, so the output count is
  stable (T4).

### Python (plan 16c)

- **P1 (owner). CPython 3.15, embedded with PyO3.** Standard (GIL) build until Polars publishes free-threaded wheels on
  PyPI, then switch to 3.15t; that is a build change, not a design change. Plan 16c's first task re-checks PyPI.
- **P2 (owner). One contract, two runtimes.** `in_process` (PyO3) first and the default. `process_pool` (plan 16e):
  Python child processes that walle starts and supervises in the same container, over a Unix socket with Arrow IPC.
  The pool gives crash isolation and one interpreter lock per process without new infrastructure.
- **P3. Separate image.** The `python` cargo feature builds `walle:<ver>-python`. The default image does not change and
  keeps its 120 MB gate; the Python image gets its own size check.
- **P4. Two APIs.** Per change: the function receives one typed change and returns a list of outputs (T1). Per batch:
  the function receives a Polars `LazyFrame` per table and returns one; this is the fast path, since Polars
  expressions run in Rust and release the interpreter lock.
- **P5 (owner). Functions are fully typed and checked at load.**
  - walle generates a `TypedDict` per table from the schema registry: column types mapped to Python types
    (`int`, `Decimal`, `datetime`, `UUID`, `bytes`, JSON values), nullable columns `T | None`, TOAST-able columns
    `NotRequired` in update images, and `before` typed as the key-only dict unless the table is `REPLICA IDENTITY FULL`
    (read at load with a read-only catalog query).
  - Changes are `Insert[T]`, `Update[T]`, `Delete[T]` classes; the function's parameter type says which tables it
    handles, so there is no separate table list to drift.
  - **ty is embedded** (owner chose embedding over running the CLI): the published crates, pinned exactly, wrapped in
    one module behind the `python` feature. walle checks the user's source in memory against the generated types, the
    SDK and the image's site-packages. Warnings count as errors. walle also requires every parameter and the return to
    be annotated with SDK types. A function that fails never loads.
  - ty cannot see into Polars expressions (column names are strings), so a batch function is also dry-run at load on
    an empty `LazyFrame` with the table's exact schema, and `collect_schema()` must succeed and match the declared
    output.
  - **Unchanged TOAST columns are absent, not `None`** (call). The Postgres source fills them with `Null` and marks
    them through `changed_cols`; the conversion to Python and Arrow rebuilds the absence from `changed_cols`, so a
    user can never mistake "unchanged" for a real null. In Arrow they are a null plus a per-row
    `_walle_unchanged` list column.
  - **Where types come from at load** (call). The schema registry's latest version of each table the function
    handles; for a table the registry has not seen yet, a read-only catalog query on the source at start. If neither
    is available (source unreachable, table never seen), the function loads **unchecked** and is reported through the
    P6 degraded path until the table's first schema arrives and the check runs. An older schema version still in the
    log is just another version: P6 applies to it.
- **P4a. Batch lineage** (call). Every batch frame has a read-only `_walle_row` column (the input's position in the
  batch). Output rows must keep it; several rows with one `_walle_row` are a fan-out, in frame order, and walle
  re-sorts outputs stably by `_walle_row`, so T1's slot rule holds whatever the user's code does. The load-time dry
  run rejects a function whose output schema drops `_walle_row`. P7's one-change-at-a-time retry uses it to find the
  failing input.
- **P6 (owner). A schema change that breaks a function does not stop the pipeline.** On a new schema version for a
  table a function handles, walle regenerates the types and re-runs the check. If it fails, the function keeps
  running; its runtime errors follow `on_transform_error`. The failure is loud: a
  `walle.transform.typecheck.failed` gauge (pipeline, function) held at 1 while stale, the pipeline shown as degraded
  with ty's diagnostics in the UI and API, and an ERROR log with the diagnostics, at most once a minute while stale.
- **P7. Python failures.** Per-change API: an exception fails that change under `on_transform_error`. Batch API: an
  exception retries the batch one change at a time to find the failing change(s), which follow `on_transform_error`;
  the rest are delivered. Timeouts: in-process Python cannot be interrupted safely mid-call, so a timeout fails the
  attempt and is reported; the process pool (16e) kills the stuck call, and a change that repeatedly kills its worker
  is parked.
- **P8. SDK on PyPI as `walle-sdk`, imported as `walle`.** Holds the change classes, `Out`, value types, decorators
  and the pytest harness. Per-table types are not in the package: `walle types generate --pipeline <name>` writes them
  from the live schema with the same generator walle uses at load. The name `walle` was rejected by PyPI as too
  similar to `wall-e`. **Done (owner, 2026-12-12):** a pending trusted publisher for `walle-sdk` is registered on the
  owner's PyPI account: `walle-io/walle`, workflow `release.yml`, environment `pypi`. The name is not reserved until
  the first upload. Versions map `0.1.0-alpha.N` to `0.1.0aN`.
- **P9. No hot reload.** Functions load at start like the rest of `walle.yaml`. The fast loop is plan 16d.

### Developer loop (plan 16d)

- **D1.** An API endpoint and UI action that runs a pipeline's transforms (built-ins, enrichment and Python) against
  the last N real changes from the log and shows the outputs and errors, delivering nothing.
- **D2.** Export of recorded changes as JSON Lines for the SDK's pytest harness.

### Observability (all plans)

- **O1.** Per function: a latency histogram (`walle.transform.duration`, labels pipeline and function, buckets that
  make p99 visible, not only the median), invocation and output counts, and errors by kind. Enrichment adds query
  latency and rows matched. Existing `walle.transform.errors` and `walle.filtered` keep their meaning.

### Build and toolchain

- **K1 (owner). The minimum Rust version may rise.** ty's crates need 1.98; the owner also prefers shipping the newest
  stable Rust generally. Plan 16a raises the workspace MSRV and CI's toolchain accordingly.
  (16a) The toolchain is already 1.100.0, the newest stable today. The MSRV goes from 1.95 to 1.100, and the CI MSRV
  job checks 1.100.
- **K2 (owner). CI changes for this work are approved** (MSRV, the Python image and its size check, the PyPI release
  step). deny.toml and about.toml additions for the ty and PyO3 dependency trees go to the owner in plan 16c's
  report before they are committed.

## Plans

| Plan | Scope | Depends on |
|---|---|---|
| 16a | Output model (T1–T7), built-ins (B1, B3), per-function metrics (O1), MSRV (K1) | — |
| 16b | SQL enrichment (E1–E5) | — |
| 16c | In-process Python, SDK, embedded ty, `-python` image, PyPI step (P1, P3–P9) | 16a |
| 16d | Developer loop (D1, D2) | 16c |
| 16e | Process-pool runtime (P2, P7 timeouts) | 16c |

16a and 16b are independent. Each plan starts with what it must measure locally (16c: Row-to-Arrow cost, per-change
and batch call cost on real payload sizes, interpreter-lock contention across partitions, import time); results go in
the plan's ledger, never in the docs as claims. New Docker tests go in non-`walle` crates where possible, and each plan
reports CI timings.

## Left to the builder

The exact YAML shape of each built-in; the internal bookkeeping that maps outputs back to source offsets for parking
(T6 fixes the semantics); the CEL type of computed fields; the TypedDict naming scheme for tables in several schemas;
the Arrow layout of a change beyond `_walle_row` and `_walle_unchanged`.

## Plan 16a execution record

Controller rulings made while executing plan 16a (2026-12-12/13):

- **R1.** `Stage::Compute` arrives with the first task that uses it, and the worker recorder's stage arrays grow in the same commit.
- **R2.** `Verdict` and `FilterReason` change in Task 3 and the workspace keeps compiling: the worker maps the new reasons, and a fan-out is a transform error until Task 4 delivers it.
- **R3.** Redis entries mirror Kafka headers, so they carry a `walle-output-index` field too, only when above 0.
- **R4.** `mask` or `hash` on a column the schema lacks fails the change (fail closed). `cast` on a missing column only warns.
- **R5.** Computed and `set` columns are appended after `include`, `exclude` and `rename`, which never touch them.
- **R6.** A `compute` or `set` name that collides with a source column fails the change at runtime. Collisions among compute, set and rename targets are compile errors.
- **R7.** `set` values are `serde_json::Value`, scalars only (no `serde_yaml` dependency).
- **R8.** Task 3's narrower clone rule is accepted: the as-read change is cloned only when a rule matched and an expression reads `key`, `before`, `after` or `changed`.
- **R9.** A route that does not read `out` is evaluated once before shaping and its `Arc<Route>` is shared across outputs, so an existing config pays no per-change clone (Task 3b).
- **R10.** Budgets count inputs. An exactly-once transaction is capped at `max_batch` outputs and cut at input boundaries. An input whose own fan-out exceeds `max_batch` fails under `on_transform_error`.
- **R11.** Task 7 was split: 7a (per-rule metrics, a lazy exactly-once transform, Task 5's test gaps) and 7b (walle.yaml tests, redaction, docs, this record).
- **R12.** CHANGELOG.md is not regenerated on this branch: CI only checks that the git-cliff config parses (D9), and the coordinator regenerates it after the squash merge, as after plan 15.
- **R13.** Shaping a key column reshapes `change.key`, so `group_key()` and the Kafka record key. A `mask` on a key column fails the change ("mask on key column <name> would merge distinct keys; use hash"). A `cast` on a key column WARNs once per (table, version) that it re-keys records. A `hash` on a key column stays allowed.
- **R14.** Only a rule with a transform step (`compute`, `cast`, `mask`, `hash`, `set`, `drop_if` or `explode`) reads the clock and records a `walle.transform.duration` sample. A projection-only rule (`include`, `exclude`, `rename`) reads no clock; its runs and outputs are still counted.
- **R15.** An empty Kafka route `key` ("") is a Fatal error for that message ("route key is empty"), not a zero-length key.

Deferred minors that remain:

- `change` in `mark_rejected_dead` holds a `Vec<Change>` and should be named `outputs`. No crash/restart test sits between two R10 cut writes.
- Tail event ids are shared across a fan-out. If resume is added, suffix them with `-<index>`.
- Doc comment reflows in `entry.rs:49` and `record.rs:171`. The Redis parity test `fields_match_kafka_headers` compares the entry with itself.
- `rename` or `exclude` naming a computed column logs a misleading WARN. The JSON schema does not express scalar-only `set`. The default display is inconsistent in the reference.
- The "known:" list of unknown-variable errors omits `out`. One compile error message reads "a array value".
- `transform_rule` allocates a `String` per rule per batch. The exactly-once retry path still transforms eagerly (bounded by `max_batch` inputs). The exactly-4-samples metrics assertion is tick-sensitive.
- A rule's outputs are counted in `walle.transform.outputs` even when the change then fails R10 or its route. The docs say the counter means "produced by the rule".
