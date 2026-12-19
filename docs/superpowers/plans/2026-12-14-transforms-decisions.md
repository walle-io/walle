# Plan 16 (transforms and enrichment): design and decisions

Companion to `2026-12-14-transforms.md` (plan 16a). This file is the design for all of plan 16: what is built, in
which plan, and why. Each entry gives the question, the choice and why. Entries marked **owner** were decided by the
owner in the brainstorm (2026-12-10 to 2026-12-12). The rest are calls within the brief and the standing rules:
reliability and consistency first, per-key order and the delivery guarantees hold, latency matters, minimal
infrastructure, nothing is written to the source DB, maintained libraries, no benchmarks on GitHub runners and no
performance claims in the docs, reference docs generated from code, every release is `0.1.0-alpha.N`.

Status: **Plan 16a merged (76b5acc). Plan 16b merged (6f8cf8f). Plan 16c merged (f223102). Plan 16d executed (2026-12-18); awaiting coordinator verification and merge**
Clarifications made while writing plan 16a, from reading the code, are marked "(16a)": T3, T5, B1, B3 and K1.
Notes from plan 16c's first task (the PyPI re-check, the toolchain check and the measurements) are marked "(16c)":
P1, P10 to P16 and "Plan 16c measurements".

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
  such, and the same field in every sink's encoding. On a delete, `join_on` reads a key column from `key`, or any column
  from `before` under `REPLICA IDENTITY FULL` (see R15); a value that is absent yields `null`, with no query.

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

- **E2 (16b).** The query takes one parameter, `$1`, bound as `text[]` holding the batch's distinct join values in
  their canonical text; the user casts it (`id = ANY($1::int8[])`). walle wraps the query as
  `SELECT (q.<key>)::text, to_jsonb(q) FROM (<query>) AS q`, so the row reaches walle as JSON. A row matches the
  changes whose join value's canonical text equals the key's text exactly (no normalisation). Join values must be
  Int, Text, Uuid, Decimal or Bool; any other type fails the change. A null join value means no lookup and `null`.
  With several rows for one key the first in result order wins.
- **E3 (16b).** One pool per distinct DSN per process, sized by the largest `max_connections` of the enrichments that
  share it, with `application_name` `walle_enrich`. Every query runs in `BEGIN READ ONLY` with
  `SET LOCAL statement_timeout`. **Startup scope (owner):** walle refuses to start only when an enrichment query is
  invalid: prepare fails on syntax, an unknown table or column, a type error, a parameter count other than 1, or a
  missing `key` column. An unreachable enrichment database at start is not fatal: walle retries with the same
  backoff as its other connections and reports it through health/readiness and metrics.
- **E6 (16b). The `enriched` variable and field.** CEL gets `enriched`, a map of enrichment name to the row (a map)
  or null, readable in `compute`, `drop_if`, `explode`, every `route` expression and `out.enriched`; it is a compile
  error in `filter` and `join_on`. Payload v1 gains `enriched` right after `after`, only for a change that has an
  enrichment map, so every other change keeps its bytes.
- **E7 (owner). Point-in-time semantics.** Enrichment reads the row as of delivery time, not as of the change's LSN,
  so a retry or redelivery can see different data. Under `exactly_once` the enriched output can therefore differ
  between a failed attempt and its redelivery, while the idempotency keys stay the same.

### Python (plan 16c)

- **P1 (owner). CPython 3.15, embedded with PyO3.** Standard (GIL) build until Polars publishes free-threaded wheels on
  PyPI, then switch to 3.15t; that is a build change, not a design change. Plan 16c's first task re-checks PyPI.
  (16c) Re-checked 2026-12-14: `polars`, `polars-runtime-32`, `polars-runtime-64` and `polars-runtime-compat` are at
  2.2.0, and no release of any of them has an `abi3t`, `cp315t`, `cp314t` or `cp313t` file; every runtime wheel is
  `cp311-abi3`. Plan 16c builds the GIL variant.
- **P2 (owner). One contract, two runtimes.** `in_process` (PyO3) first and the default. `process_pool` (plan 16e):
  Python child processes that walle starts and supervises in the same container, over a Unix socket with Arrow IPC.
  The pool gives crash isolation and one interpreter lock per process without new infrastructure.
- **P3. Separate image.** The `python` cargo feature builds `walle:<ver>-python`. The default image does not change and
  keeps its 120 MB gate; the Python image gets its own size check.
- **P4. Two APIs.** Per change: the function receives one typed change and returns a list of outputs (T1). Per batch:
  the function receives a Polars `LazyFrame` per table and returns one; this is the fast path, since Polars
  expressions run in Rust and release the interpreter lock.
  (16c, R27) Batch functions must be row-independent: each input row's outputs depend only on that row. Batches
  are arbitrary groupings (`max_batch`, the exactly-once cut, redelivery), so logic across rows is unsupported; the
  SDK's `batch_transform` docstring says so, and the user docs (Task 9) will.
- **P5 (owner). Functions are fully typed and checked at load.**
  - walle generates a `TypedDict` per table from the schema registry: column types mapped to Python types
    (`int`, `Decimal`, `datetime`, `UUID`, `bytes`, JSON values), nullable columns `T | None`, TOAST-able columns
    `T | Unchanged` in update images (R9), and `before` typed as the key-only dict unless the table is `REPLICA IDENTITY FULL`
    (read at load with a read-only catalog query).
  - Changes are `Insert[A, K]`, `Read[A, K]`, `Update[A, K, B]` and `Delete[K, B]` classes, filled per table by the
    generated stubs (P12); the function's parameter type says which tables it handles, so there is no separate
    table list to drift.
  - **ty is embedded** (owner chose embedding over running the CLI): the published crates, pinned exactly, wrapped in
    one module behind the `python` feature. walle checks the user's source in memory against the generated types, the
    SDK and the image's site-packages. Warnings count as errors. walle also requires every parameter and the return to
    be annotated with SDK types. A function that fails never loads.
  - ty cannot see into Polars expressions (column names are strings), so a batch function is also dry-run at load on
    an empty `LazyFrame` with the table's exact schema, and `collect_schema()` must succeed and match the declared
    output.
  - **Unchanged TOAST columns are `walle.UNCHANGED`, not `None`** (16c, supersedes the absent-key call; R9). The
    Postgres source fills them with `Null` and marks them through `changed_cols`; the conversion to Python rebuilds
    them from `changed_cols` as the value `walle.UNCHANGED`, the single member of `class Unchanged(enum.Enum):
    UNCHANGED = "unchanged"`. The column is present in the dict (ty 1.x cannot flag reading a `NotRequired` key
    that is absent, so absence would not be checked). The `<Name>Update` TypedDict types such a column as
    `T | Unchanged`, so ty flags any use without a narrowing (`if v is not UNCHANGED:` or `isinstance`), and a user
    can never mistake "unchanged" for a real null. In an output a column whose value is `UNCHANGED` stays
    unchanged: it is delivered exactly as an unchanged TOAST column is today. In Arrow, and so in batch frames, they
    are a null plus a per-row `_walle_unchanged` list column, as before.
  - **Where types come from at load** (call). The schema registry's latest version of each table the function
    handles; for a table the registry has not seen yet, a read-only catalog query on the source at start. If neither
    is available (source unreachable, table never seen), the function loads **unchecked** and is reported through the
    P6 degraded path until the table's first schema arrives and the check runs. An older schema version still in the
    log is just another version: P6 applies to it.
- **P4a. Batch lineage** (call). Every batch frame has a read-only `_walle_row` column (the input's position in the
  batch). Output rows must keep it; several rows with one `_walle_row` are a fan-out, in frame order, and walle
  re-sorts outputs stably by `_walle_row`, so T1's slot rule holds whatever the user's code does. The load-time dry
  run rejects a function whose output schema drops `_walle_row` (16c: or another meta column). P7's bisection (R27) finds the
  failing input.
- **P6 (owner). A schema change that breaks a function does not stop the pipeline.** On a new schema version for a
  table a function handles, walle regenerates the types and re-runs the check. If it fails, the function keeps
  running; its runtime errors follow `on_transform_error`. The failure is loud: a
  `walle.transform.typecheck.failed` gauge (pipeline, function) held at 1 while stale, the pipeline shown as degraded
  with ty's diagnostics in the UI and API, and an ERROR log with the diagnostics, at most once a minute while stale.
- **P7. Python failures.** Per-change API: an exception fails that change under `on_transform_error`. Batch API: an
  exception retries the batch one change at a time to find the failing change(s), which follow `on_transform_error`;
  the rest are delivered. (16c, R27, replacing one change at a time) The worker bisects: a raising call's changes are
  called again in halves, recursively, so a change that still raises alone fails (stage `python`), and k failing rows
  cost O(k·log n) calls. Every bisection call has the function's timeout and the stuck rules. After 64 bisection
  calls for one failure, the changes not yet isolated fail retryably (as a timeout, never dead). Timeouts: in-process Python cannot be interrupted safely mid-call, so a timeout fails the
  attempt and is reported; the process pool (16e) kills the stuck call, and a change that repeatedly kills its worker
  is parked.
  (16c, owner) Ruling R2 replaces the in-process timeout above. On timeout walle stops waiting (a tokio timeout on
  the `spawn_blocking` handle) and never uses a late result. The changes fail retryably: under `at_least_once` they
  are parked Retrying behind their keys, under `exactly_once` the batch returns `Interrupt::Retry` with K kept, and
  under `at_most_once` they are tombstoned `transform_failed`. An abandoned call stays counted until its thread
  returns. While a pipeline's count of stuck calls is at its cap (`python.max_stuck_calls`, default 1), the pipeline
  halts as degraded, and it resumes by itself when the call returns. Visibility: the gauge
  `walle.python.stuck_calls{pipeline}`, the counter `walle.python.timeouts{pipeline,function}`, the degraded reason
  "python function <f> is stuck (call abandoned after <timeout>)", and an ERROR log once a minute. The docs explain
  the interpreter lock: a pure-Python loop yields it every 5 ms but slows all Python in the process, and a C extension
  that holds it blocks every pipeline's Python; they point to 16e for risky code.
  (16c, R34) Progress on Python retries. The bisection runs depth first, left half first, so a budget that runs out
  has always resolved a prefix of the call's changes (at least the first, for up to 2^63 changes). Under
  `exactly_once` a retryable Python failure (an abandoned call, a bisection out of budget) cuts the write at its
  change, as the R10 cut does: the resolved prefix is written, dead-parked poison rows included, and the read
  resumes at the first unresolved change; with nothing resolved before it the write is a retry. A whole-batch
  timeout (a pipeline with a batch function, where an abandoned call leaves no input with a result) of more than
  one change charges no change and halves the partition's Python batch size for the next attempt, down to one
  change per run, where a timeout is charged to that change exactly as a per-change function's timeout is under
  each guarantee; the size goes back to `max_batch` once a run completes. Batch calls group changes by table and
  schema shape (the version and the exact column list), never the version alone: a per-change function's output
  or an `undeclared: pass` change can carry a derived schema under the same version.
- **P8. SDK on PyPI as `walle-sdk`, imported as `walle`.** Holds the change classes, `Out`, value types, decorators
  and the pytest harness. Per-table types are not in the package: `walle types generate --pipeline <name>` writes them
  from the live schema with the same generator walle uses at load. The name `walle` was rejected by PyPI as too
  similar to `wall-e`. **Done (owner, 2026-12-12):** a pending trusted publisher for `walle-sdk` is registered on the
  owner's PyPI account: `walle-io/walle`, workflow `release.yml`, environment `pypi`. The name is not reserved until
  the first upload. Versions map `0.1.0-alpha.N` to `0.1.0aN`.
- **P9. No hot reload.** Functions load at start like the rest of `walle.yaml`. The fast loop is plan 16d.
- **P10 (16c). Crate layout and the `python` feature.** A workspace member `crates/python` (`walle-python`) with:
  - `stubs`: the per-table TypedDict generator. No pyo3, so it builds with default features and serves
    `walle types generate`.
  - `check` (crate feature `check`): embedded ty (`ty_python_semantic`, `ruff_db`, `ty_module_resolver`,
    `ty_vendored`, `ruff_python_parser`, all `=0.0.24`) plus the annotation pass.
  - `runtime` (crate feature `runtime`): `pyo3 0.30.1` without `auto-initialize`. walle initialises the interpreter
    itself (`Python::initialize`, pyo3 0.30's name for `prepare_freethreaded_python`), imports modules, converts
    values (P13) and calls.
  - `arrow` (with `runtime`): rows to Arrow and back, and the Polars hand-off (P15).
  - `step`: `PyStep`, implementing a `PythonStep` trait defined in `walle-core`, so the worker needs no pyo3.

  The bin's feature is `python = ["walle-python/check", "walle-python/runtime"]`. Without it nothing from pyo3 or ty
  is in the default graph (`cargo tree -p walle -e normal | grep -c pyo3` prints 0; Task 9 makes that a step of
  `just ci`), and a config with `functions` fails load (P11). `just ci` builds and tests the default features;
  `just ci-python` builds and tests with `python` and needs Python 3.15 (`PYO3_PYTHON`, locally
  `uv python find 3.15`). The crate also has a `bench` feature that only `examples/bench.rs` (this plan's
  measurement harness) uses. `deny.toml` checks every feature, so from Task 1 on `cargo deny check licenses` flags
  two crates of these trees: `target-lexicon` (Apache-2.0 WITH LLVM-exception, a build dependency of every pyo3
  build) and `tiny-keccak` (CC0-1.0, through arrow's `ahash` and `const-random`). The owner allowed both (R4), and
  the ty tree's `colored` (MPL-2.0) and `ruff_unicode_names2` (Unicode-DFS-2016) as crate-scoped exceptions (R10).
  Threads: one interpreter per process (GIL build, P1) shared by all partitions; every call runs on
  `tokio::task::spawn_blocking`, attached to the interpreter only while it calls, and never across an `await`;
  modules are imported once per process, at load.
- **P11 (16c). The `functions` config.** `pipelines[].functions[]`, each with `path` (a `.py` file), `function` (a
  name in it) and `timeout` (humantime, default `1s`, 1ms to 60s). Functions run after the built-ins (T5 step 5).
  Chaining (call, R3): functions chain in list order. Each receives the previous function's outputs; a fan-out
  gives the next one N inputs, which still form one unit per original input. A pipeline with `functions` in a
  binary built without `python` fails config load: "pipelines[i].functions needs the walle python image
  (walle:<ver>-python)". A function that breaks the contract (P4, P5: exactly one parameter, an annotated
  return, an SDK decorator and SDK types) fails load with `pipelines[i].functions[j]: <reason>`. On timeout walle
  stops waiting and never uses a late result; the changes fail retryably, a pipeline at its
  `python.max_stuck_calls` cap (default 1) halts as degraded until the call returns, and `walle.python.timeouts`
  and `walle.python.stuck_calls` count it (P7, ruling R2).
  (16c Task 9) Each entry also has `undeclared: pass | drop` (R6; no default) and `specials: reject | allow`
  (R26; default `reject`); `python: { max_stuck_calls }` is top-level (at least 1). With `python`, config load also
  refuses two source ids whose types modules (`walle_types.<source>`, R30) are one, when a pipeline has functions.
- **P12 (16c). The SDK's layout and build.** `python/walle-sdk`, distribution `walle-sdk`, import `walle`,
  `requires-python >=3.15`, depending on `polars>=2.2,<3`, built with hatchling through uv and fully typed
  (`py.typed`; `uv run ty check` passes with no ignores). `just sdk-check` runs `uv run pytest` and
  `uv run ty check`. The version follows the workspace's: `0.1.0-alpha.N` becomes `0.1.0aN` (until the first
  alpha it is the workspace's `0.0.1`). `release.yml` builds it with `uv build` and publishes it through the
  trusted publisher of P8. Per-table types are not in the package: they are generated (`walle types generate`),
  one module per source, `walle_types.<source>` (R30), with one `<Name>`, `<Name>Key` and `<Name>Update`
  TypedDict per table, `<Name>` being the PascalCase of `<namespace><table>` with `public` left out.
  (16c, R30, coordinator; supersedes Task 3's numeric suffix on collisions) Types are namespaced per source:
  `<source>` is the source id with every character other than an ASCII letter, digit or `_` replaced by `_`
  (a leading digit or an empty id gets a leading `_`, a Python keyword a trailing `_`), so two sources'
  `public.orders` never collide. A function imports only its pipeline's source's module (`from
  walle_types.<source> import ...`); the annotation pass refuses another source's module, or the bare
  `walle_types` package (for `from walle_types import <Name>`: "import it from `walle_types.<source>`"), at
  any depth (`match` cases included), with `pipelines[i].functions[j]`, and ty never sees another source's
  module. Two tables of one source that take one Python name (`a_b.c` and `a.b_c` are both `ABC`, or a
  table and another's `<Name>Key`) are refused, by `walle types generate` and at load
  (`pipelines[i].functions: tables a.b_c and a_b.c both take ...`), naming both; nothing is renamed, so a
  type's name never depends on which tables a pipeline selects. At runtime walle registers each source's
  module as `walle_types.<source>` in a `walle_types` package it owns. A function file is imported once per
  process, binding its source's types, so one file serves pipelines of one source only: naming it in a
  pipeline of another source fails that load ("... already serves a pipeline of another source ...; copy
  it"). `walle types generate` writes a source's module for the union of the tables of every pipeline on
  that source, so pipelines never overwrite each other's types; `--out <dir>` writes it to
  `<dir>/walle_types/<source>.py` (and the package's `__init__.py`). At load each pipeline's functions are
  still checked against stubs of that pipeline's own tables (a function cannot receive another table's
  changes, so naming one fails its load).
  (16c, R31, coordinator) Generated modules never take names from the user's tables: they import every
  SDK, `typing` and standard library name under a `_` alias (`from walle import Update as _Update`, `from
  decimal import Decimal as _Decimal`, `TypedDict as _TypedDict`), so `public.update`, `public.read` or
  `public.json` are just the classes `Update`, `Read` and `Json`, and a function can use the SDK's `Update`
  beside them (`import walle_types.<source> as t`, then `t.Update`). Only the keywords `None`, `True` and
  `False` cannot be class names: they get a trailing `_` (`public.none` is `None_`), which does not depend
  on the selection. Refusal is left for true table-against-table collisions only.
  (Task 2) The exact API, which the Rust side (loader, conversion) relies on:
  - `changes`: `Insert[A, K]`, `Read[A, K]`, `Update[A, K, B]` and `Delete[K, B]` are frozen, slotted,
    keyword-only dataclasses whose type parameters the generated stubs fill, with no runtime discriminator
    (there is no `Key[T]`). `A` is the after-image TypedDict (for an `Update`, the table's `<Name>Update` with the
    TOAST-able columns typed `T | Unchanged`), `K` the key-only TypedDict, `B` the before-image TypedDict: the full row
    under `REPLICA IDENTITY FULL`, otherwise the key-only one. Common fields `table: str`, `namespace: str`,
    `key: K`, `commit_ts: datetime | None` (an aware UTC datetime, `None` outside a transaction) and
    `output_index: int`. `Insert` and `Read` add `after: A`; `Update` adds `after: A` and `before: B | None`;
    `Delete` has `before: B | None`. `Read` is a row read by a backfill or snapshot (op `read`). The stubs define
    `<Name>Change = Insert[Order, OrderKey] | Read[Order, OrderKey] | Update[OrderUpdate, OrderKey, OrderKey] |
    Delete[OrderKey, <B>]` (a PEP 695 `type` alias). `Change` (no parameters) is the union of the four classes
    over `Any`. Rust builds these with keyword arguments; keys and before images are plain dicts. `before` is
    `None` when the change has no before image; walle never builds one from the new key (R19). Otherwise it
    matches the stub type: the full row under `REPLICA IDENTITY FULL`, else the old row's key columns. The
    identity comes from the `TableStub`s the function's stubs were generated from (`Loaded::set_tables`, Task 8);
    a table whose identity is unknown is key-only, as the stubs type it. A ty test
    proves `change.key["id"]` is `int`, that a key-only `before` rejects a non-key column, and that
    `u["bio"].upper()` on a `str | Unchanged` column is an error unless narrowed by `is not UNCHANGED` or
    `isinstance` (ty 1.x has no rule for reading an absent `NotRequired` key, hence R9).
  - `values`/`__init__` also export `Unchanged` and `UNCHANGED` (R9). In batch frames an `UNCHANGED` cell becomes a null
    plus its column's name in `_walle_unchanged`, and back to `UNCHANGED` on return. `Unchanged.__bool__` raises `TypeError("UNCHANGED has no truth value; test it
    with `is UNCHANGED`")`, so `if row["bio"]:` cannot treat it as a value. `testing.run` also resolves string
    annotations (`from __future__ import annotations`, quoted names) through the function's module globals.
  - `values`/`__init__` also export `EndOfDay` and `END_OF_DAY` (R22, superseding R8's failure): a frozen,
    hashable value type with one optional field `utcoffset: timedelta | None`, and `END_OF_DAY = EndOfDay(None)`;
    its `__bool__` raises. Postgres time 24:00:00 is `END_OF_DAY`, timetz 24:00:00 with offset `o` is
    `EndOfDay(timedelta(seconds=o))`, per array element too, and each maps back exactly. The stubs type time and
    timetz columns `time | EndOfDay`, so ty demands a narrowing before time arithmetic; misuse (`.hour` on it)
    is a Python exception, which fails the change at stage `python`. The runtime accepts `EndOfDay` only in time
    and timetz columns, with an offset only in timetz.
  - `values`/`__init__` also export `JsonNull` and `JSON_NULL` (R16): a single-member enum like `Unchanged`, whose
    `__bool__` raises. A json or jsonb column (or json array element) holding JSON `null` is `JSON_NULL`; `None`
    there is SQL NULL. Nulls nested inside a JSON object or array stay `None`. The stubs type a nullable json
    column `Json | JsonNull`, a NOT NULL one `JsonValue | JsonNull` (`JsonValue` is `Json` without a top-level
    `None`, so ty rejects SQL NULL there), and json arrays `list[Json | JsonNull]`. In batch frames a `JSON_NULL` cell is the JSON
    text `null`, and back to `JSON_NULL` on return.
  - `out`: `Out` is a frozen keyword-only dataclass `Out(change, after, route, key)`; `change` is the input change,
    `after: dict[str, Any] | None` (`None` keeps the input's `after`), `route: dict[str, str | dict[str, str]] |
    None` (text fields, or the headers map), `key: str | None` (the Kafka record key; `str` only, R15).
    `Out.of(change, *, after=None, route=None, key=None)` shallow-copies the input's row and the given `route` (so
    editing the copy never changes the input), and `after` given replaces the row. For a `Delete`, `after` is `None`
    and giving one raises `ValueError`.
  - `decorators`: `transform` and `batch_transform` return the function itself after setting the attribute
    `__walle_kind__` to `"transform"` or `"batch"`; `walle.kind_of(fn)` reads it. A non-function (not a
    `types.FunctionType`: a class, a builtin, a partial, a method object), an `async def` function or generator,
    or an already decorated function (by either decorator) raises `TypeError` at decoration, so at import.
  - `batch`: `Batch[T]` is a frozen dataclass with one field, `frame: pl.LazyFrame`; a batch function returns a
    `pl.LazyFrame`. The frame has the table's columns plus `_walle_row` (UInt32), `_walle_op` (String: `insert`,
    `read`, `update` or `delete`), `_walle_unchanged` (`List[String]`) and `_walle_special`
    (`List[Struct{column: String, value: String}]`, R24 to R26), named by the constants `ROW_COLUMN`, `OP_COLUMN`,
    `UNCHANGED_COLUMN` and `SPECIAL_COLUMN`. Rules for the returned frame, which the Rust side enforces too (R14;
    a bad row fails its change, a bad frame every change of it): it keeps all four meta columns (the load-time dry
    run checks it); `_walle_row` is a non-null integer in `[0, input rows)` (a row that breaks this cannot be traced
    to its input, so it fails the call, which the worker bisects like an exception, R27); `_walle_op` is unchanged;
    `_walle_unchanged` and `_walle_special` are non-null lists in every row (else `ValueError`; a null list would
    silently turn unchanged columns into nulls); a column still listed in a row's `_walle_unchanged` must stay
    null (the cell is then delivered unchanged), and a value written into one is
    `ValueError("column <c> is unchanged; drop it from _walle_unchanged to set it")`; each table column keeps its
    dtype below (a `Decimal(38, s)` numeric column any `Decimal`), with no null in a NOT NULL or key column; a new column has a
    dtype walle delivers (Boolean, integers, floats, Decimal, String, Binary, Datetime, Date, Time and Lists of
    them). Polars may return String as a view and lists with large offsets; both are read.
  - Specials (R24 to R26, owner: "Reject by default"; R29 acknowledges numeric NaN/±Infinity as specials and the
    `cleared` marker). ±infinity (date, timestamp, timestamptz, numeric), numeric
    NaN and time/timetz 24:00:00 have no cell a frame can carry safely (Polars arithmetic on a physical extreme
    silently gives garbage). Each batch function has `specials: reject | allow` (default `reject`, carried by
    `walle_core::Specials` through `PythonFunction`; the YAML field is Task 9's). Under `reject`, a change whose
    frame row holds one in any column fails before the call ("<function>: column <c> holds <±infinity|NaN|24:00>;
    use a per-change function or set specials: allow"), and the rest of the batch runs. Under `allow`, the cell is
    null and listed in `_walle_special` with the value `infinity`, `-infinity`, `nan`, `end_of_day` or
    `end_of_day±HH:MM:SS`; a cell that comes back null and still listed is restored exactly. A non-null value in a
    listed cell, or a listed entry that disappears, fails the change, naming the column and its kind; the SDK's
    `walle.batch.clear_special(frame, column)` is the only way to take such a cell over: it sets the entry's value
    to `cleared` (so walle can tell it from a lost entry), after which the cell is the function's, a null there
    being SQL NULL (R29). Known limit: walle cannot trace Polars lineage, so a new column computed from a special cell is
    null. Inside an array a special cannot be listed: such a change fails in both modes ("... in an array, which a
    batch frame cannot carry; use a per-change function").
  - Frame dtypes (R28, coordinator): walle never infers a frame dtype from data. Each table column's dtype comes
    from its schema entry alone (`stubs::FrameType`), the same for every batch, so a row gets the same frame, outcome
    and delivered bytes whatever its batch-mates hold: bool Boolean; int Int64; float Float64; text and every type
    walle delivers as text String; bytes Binary; a numeric whose typmod (`Column.source["typmod"]`) fixes a
    precision of at most 38 `Decimal(38, typmod scale)` (a value that does not fit it fails its change); an
    unconstrained or wider numeric String holding the exact decimal text; json String holding the JSON text (a
    top-level JSON null is the text `null`); uuid String (hyphenated lowercase); timestamp `Datetime(us)`;
    timestamptz `Datetime(us, UTC)`; date Date; time `Time` (24:00 is a special, R24); timetz
    `Struct{time: Time, offset_secs: Int32}`; an array a one-dimensional `List` of its element's dtype (a
    multi-dimensional value fails its change). A column with no type (computed, positional `unknown`, a built-in's
    `array` or `null`) is a FIXED String holding the payload v1 typed value's JSON (`{"t":..,"v":..}`), decoded back
    exactly (serde_json's `float_roundtrip`, enabled only by walle-python's `runtime` feature, so a float the function writes
    there is read back bit for bit; a NaN's payload bits are canonicalised, its wire form being the string `NaN`).
    Returned rows are checked against these expectations only. A returned JSON, wire or decimal cell equal
    to the input's keeps the input's exact value. The load-time dry run checks the returned layout against them
    (meta columns, table column dtypes, new column dtypes, key columns), so such mistakes fail at load. The stubs
    record each table's frame types in `__walle_frames__` (`<Name>` to column to `int`, `decimal:2`,
    `decimal_text`, `list:text`, `wire`, ...; the harness raises on a name it does not know); `walle.testing` builds its frames from `Batch[T]` by them, so local
    tests match production; for a hand-written TypedDict it uses the annotations that name one frame type (`int`,
    `float`, `bool`, `str`, `bytes`, `UUID`, `date`, `Decimal` as exact text, `Json`, `list[...]`) and the wire
    fallback otherwise (`datetime` and `time` do not say whether they have a time zone), and its column set is the
    annotation's plus the rows' (walle's is the schema's). The harness cannot tell a
    JSON array from a Postgres array in the wire fallback (a Python list is an array). `walle.testing.run(fn,
    changes, specials="reject" | "allow")` mirrors the setting; under `reject` it raises walle's message. A delete
    passes through untouched, so a value its frame cannot hold is just a null cell there, never a failure.
  - `values`: `from_wire(typed_value)` maps a payload v1 `{"t", "v"}` value to its Python value (P13). A malformed
    value (wrong type, missing `v`, bad base64, uuid or decimal, out of range) raises `ValueError` naming the tag; a
    decimal parse error is "invalid decimal" and an out-of-range one "out of range". `time` and `time_tz` at
    24:00:00 (`micros == 86_400_000_000`) are `END_OF_DAY` and `EndOfDay(offset)` (R22) and never wrap to 00:00;
    other values outside `[0, 86_400_000_000)` raise "out of range". Floats are always `float`.
    The reverse mapping is the Rust side's. `time_tz`'s `micros` is read as the wall-clock time in its own offset.
  - `testing`: `load_changes(path)` reads payload v1 JSON Lines (`insert`, `read`, `update`, `delete`; other ops
    raise `ValueError`); every per-line error names its line. `changed` is non-null only for a partial update, as
    the Postgres source writes it, so an update's columns that `changed` leaves out are `walle.UNCHANGED` in `after`; a full
    image keeps its real nulls. `enriched` is ignored. `run(fn, changes, *, table=None)` returns `list[Out]` and
    fails closed: a per-change function is called for the changes whose class its parameter's type names, resolved
    through PEP 695 aliases, generic aliases and unions; a member that is not one of the four classes (`None`, an
    unresolvable alias, another type) raises `TypeError` ("not a change class"), mirroring the loader's contract
    error. Undefined names inside a class's type arguments (a table type not generated yet) are tolerated. Without
    `table`, `run` does no table selection; with it, only that table's changes reach the function. A batch
    function's parameter must be a `Batch[...]` (else `TypeError`); it is called once with every selected change as
    one `Batch`, and rows come back as `Out`s ordered stably by `_walle_row`, a delete passed through as a delete.

- **P13 (16c). The value mapping**, Rust `Value` to Python and back:

  | walle `Value` | Python |
  |---|---|
  | Null | None |
  | Bool | bool |
  | Int | int |
  | Float | float |
  | Decimal | `decimal.Decimal` |
  | Text | str |
  | Bytes | bytes |
  | Json | dict, list, str, int, float, bool or None (from JSON); a top-level JSON `null` is `walle.JSON_NULL` (R16) |
  | Timestamp | naive `datetime`; ±infinity is `walle.INFINITY`/`NEG_INFINITY` (R23) |
  | TimestampTz | aware UTC `datetime`; ±infinity as Timestamp (R23) |
  | Date | `date`; ±infinity as Timestamp (R23) |
  | Time | `time`; 24:00:00 is `walle.END_OF_DAY` (R22) |
  | TimeTz | aware `time`; 24:00:00 is `walle.EndOfDay(offset)` (R22) |
  | Uuid | `uuid.UUID` |
  | Array | list |

  ±infinity timestamps and dates are `walle.INFINITY` and `walle.NEG_INFINITY` (the members `POSITIVE` and
  `NEGATIVE` of the enum `walle.Infinity`, whose `__bool__` raises) and map back exactly (16c, owner-accepted correction, R23; it replaces the
  `datetime.max`/`min` mapping, which turned the valid values 9999-12-31, 9999-12-31 23:59:59.999999 and
  0001-01-01 into infinity). `datetime.max`/`min` and `date.max`/`min` are ordinary values. The stubs type timestamp
  columns `datetime | Infinity` and date columns `date | Infinity`; the runtime accepts an infinity only in date
  and timestamp(tz) columns (and an untyped column whose input held a date or timestamp). Float NaN and ±infinity
  round-trip bit for bit. `EndOfDay`'s offset, like any timetz offset, must be within Postgres' ±15:59:59. A Python value of an unsupported type in an output fails the change at stage
  `python`: "cannot deliver <type> in column <name>". Unchanged TOAST columns are present in the dict with the value
  `walle.UNCHANGED`, never `None` (P5, R9): the conversion rebuilds them from `changed_cols`, and an output value of
  `UNCHANGED` is delivered as unchanged.
  (16c Task 5) Outputs are checked at runtime before delivery (R14), against the column's type: a column of a type
  walle has no kind for (an enum, a domain, citext, hstore, the reg* types, int2vector) arrives as text, so it
  takes a `str` (a list of `str` for its array, R17), and the stubs type it `str` (`list[str | None]`) to match
  (R20). A column new in the output takes any supported value, a list there a flat array of one type. An input
  column with no type to check (`computed`, or `unknown` in the worker's positional fallback schema) takes any
  supported value by its Python type; a dict or list there is JSON (as CEL's computed lists and maps are),
  unless the input held an array in that column (a positional Postgres array), when a list is an array again. `int2`, `int4` and `oid` columns check their
  range, a `Decimal` must fit Postgres numeric (131072 digits before the point, 16383 after). In an output,
  `JSON_NULL` in a json column is `Json(null)`, and `None` is SQL NULL (nullable columns only). An output's
  `route` may set only the sink's route fields, a text field to a `str` and a map field to a `dict[str, str]`
  (R18).
- **P14 (16c). The `Out` contract.** A per-change function returns `list[walle.Out]`.
  `Out.of(change, *, after=None, route=None, key=None)` copies the input. `after`, given, replaces the row: a dict
  whose keys become the delivered columns, in insertion order. `route` sets route fields, and an explicit `route`
  wins over the pipeline's `route` expression for that field (T5). `key` sets the Kafka record key: re-keying, with
  the T3 WARN at load for any function that may set it (a ty-visible use of `key=`). Returning `[]` filters the
  change (reason `python`); several outputs are a fan-out with 16a's unit semantics unchanged (T1, T2, T6). An
  exception fails that change under `on_transform_error`, stage `python`, message
  `<function>: <ExceptionType>: <message>`; the traceback goes to the WARN log, never to `last_error` (P7).
- **P15 (16c). Arrow via `pyo3-arrow`.** The batch API converts the batch's rows to one Arrow `RecordBatch` per table
  (`arrow-array`/`arrow-schema` 60, Apache-2.0), wraps it in `pyo3_arrow::PyTable` (0.21, for pyo3 0.30), which is a
  Python object with `__arrow_c_stream__`, and builds the frame with `polars.DataFrame(table).lazy()`. The result
  comes back through `LazyFrame.collect()`, `DataFrame.__arrow_c_stream__()` and
  `PyTable::from_arrow_pycapsule`. Neither pyarrow nor arro3 is needed at runtime (the harness runs this way with
  only polars installed). Beside the table's columns the frame has `_walle_row: UInt32` (P4a), `_walle_op: Utf8`,
  `_walle_unchanged: List<Utf8>` (P5) and `_walle_special: List<Struct{column, value}>` (R24); the per-type layout
  and the specials are P12's (Task 7). Arrow side: Time is `Time64(ns)`, Datetime `Timestamp(µs[, "UTC"])`, Date
  `Date32`, a typmod'd numeric `Decimal128(38, s)` (R28). Polars exports the Null dtype with a buffer arrow-rs refuses, so before the
  frame crosses back walle casts Null (at any depth) to Boolean and treats those columns as all-null. Reading a frame back must accept the layouts Polars exports, which differ from the ones
  sent: polars 2.2 returned text (and `_walle_op`) as Utf8View and `_walle_unchanged` as `LargeList<Utf8View>`;
  Int64, Decimal128(38, 2), Timestamp(µs, "UTC") and UInt32 came back as sent.
- **P16 (16c). The image.** `walle:<ver>-python` comes from a new `python` Dockerfile target: built with
  `--features python` against Wolfi `python-3.15-dev` (`PYO3_PYTHON=/usr/bin/python3.15`), run on Wolfi
  `python-3.15-base` with a venv at `/opt/walle/venv` holding `polars==2.2.*` and the repo's `walle-sdk`
  (`WALLE_PYTHON_VENV=/opt/walle/venv`), as user 65532. Its size gate is set in Task 9 at the measured size plus 15%
  and recorded here; the default image is unchanged and keeps its 120 MB gate.
  (16c Task 9) Measured 463.8 MB (`docker image inspect` `.Size`, linux/arm64, Docker Desktop 29.9) on Wolfi base
  plus `python-3.15-base` (62 MB layer), the venv (172 MB layer, 152 MB of it Polars' runtime) and the binary
  (88 MB with the interpreter bindings and ty): the gate is 535 MB (`just docker-python-smoke`, docker.yml). The
  image also sets `PYTHONNOUSERSITE=1` and `PYTHONSAFEPATH=1`, and its build fails if a `sitecustomize` or
  `usercustomize` module is in the venv or the standard library. The default image measured 99.26 MB at Task 9's
  HEAD (99.25 MB at 2ac5433), under its 120 MB gate.
  Toolchain check (2026-12-14): on macOS, pyo3 0.30.1 builds and links against uv's 3.15.2
  (`PYO3_PYTHON=$(uv python find 3.15)`; the binary links that install's `libpython3.15.dylib`, and no
  `PYTHONHOME` is needed). In a `cgr.dev/chainguard/wolfi-base` container (aarch64), `apk add python-3.15-dev rust
  build-base` gave Python 3.15.3 (`python-3.15-dev-3.15.3_git20261211-r0`) with `/usr/bin/python3.15-config` and
  `/usr/lib/libpython3.15.so.1.0`, and Rust 1.100.1. A pyo3 0.30.1 hello-world built there, ran, imported
  `decimal`, and still ran after the dev packages were removed and only `python-3.15-base` was left.

#### Plan 16c measurements (16c)

Measured locally on 2026-12-14 for the design, never a claim for the docs. Machine: Apple M2 Pro (10 cores, 32 GB),
macOS 15.7.2, Rust 1.100.0, release build, Python 3.15.2 from uv, polars 2.2.0. Harness:
`crates/python/examples/bench.rs` (its doc comment has the command). Payload: a 12-column `public.orders` insert
(two int8, four text with one nullable, two numeric, two timestamptz, two jsonb of about 150 and 120 bytes). The
per-change function copies `after` and adds `total_cents`; the batch function adds the same column with one Polars
expression. The Python side stands in for the SDK with frozen slotted dataclasses. Each line is 300 timed runs after
20 warm-up; the contention lines are 8 × 38 calls (one call is a batch of 100, through `spawn_blocking`, each
sample is its wall time including the wait for the lock); the import lines are 200 fresh processes.

| case | batch | median | p99 | median per change |
|---|---|---|---|---|
| rows to Arrow | 1 | 7.2 µs | 11.3 µs | 7.2 µs |
| Arrow to rows | 1 | 0.7 µs | 0.8 µs | 0.7 µs |
| per-change call (dicts both ways) | 1 | 6.3 µs | 8.3 µs | 6.3 µs |
| batch call (LazyFrame, one expression) | 1 | 157.7 µs | 220.1 µs | 157.7 µs |
| rows to Arrow | 100 | 64.3 µs | 92.3 µs | 0.6 µs |
| Arrow to rows | 100 | 59.8 µs | 77.2 µs | 0.6 µs |
| per-change call (dicts both ways) | 100 | 605.7 µs | 686.0 µs | 6.1 µs |
| batch call (LazyFrame, one expression) | 100 | 531.0 µs | 734.3 µs | 5.3 µs |
| rows to Arrow | 500 | 315.2 µs | 445.4 µs | 0.6 µs |
| Arrow to rows | 500 | 264.1 µs | 311.4 µs | 0.5 µs |
| per-change call (dicts both ways) | 500 | 3.13 ms | 3.58 ms | 6.3 µs |
| batch call (LazyFrame, one expression) | 500 | 974.4 µs | 1.16 ms | 1.9 µs |
| per-change call, 1 task | 100 | 604.8 µs | 659.5 µs | 6.0 µs |
| per-change call, 8 tasks at once | 100 | 4.88 ms | 5.28 ms | 48.8 µs |
| batch call, 1 task | 100 | 487.6 µs | 619.5 µs | 4.9 µs |
| batch call, 8 tasks at once | 100 | 2.38 ms | 3.81 ms | 23.8 µs |
| import polars (fresh interpreter) | — | 438.28 ms | 508.79 ms | — |
| import the user module (after polars) | — | 897.0 µs | 1.13 ms | — |

The batch call includes both Arrow conversions. A second run, taken while unrelated processes kept the machine's
load average near 10, gave medians up to 4× and p99s up to 20× higher; the table is the quiet run.

What the design takes from it:
- Rows to Arrow and back cost about 0.6 µs per change each way at 100 and 500 rows. B2 stands: a columnar engine for
  the built-ins would add about 1.2 µs per change of conversion alone.
- A per-change call costs about 6 µs per change whatever the batch size, almost all of it the dict conversion both
  ways. The batch call has a fixed cost of about 150 µs, is on par with the per-change API at 100 rows, and costs
  about a third of it per change at 500.
- With 8 tasks calling at once, per-change calls take turns on the interpreter lock: each call waits for the others
  (about 8× its wall time), so the process still completes about one call per 0.6 ms. Batch calls overlap partly
  (about 4.9× the wall time, so about 1.6× the throughput of one task), as Polars releases the lock while it runs.
  This is P1's GIL limit, and why P2's process pool exists.
- `import polars` is about 0.44 s, once per process at load (P11); a user module after it, about 1 ms.

### Developer loop (plan 16d)

- **D1.** An API endpoint and UI action that runs a pipeline's transforms (built-ins, enrichment and Python) against
  the last N real changes from the log and shows the outputs and errors, delivering nothing.
- **D2.** Export of recorded changes as JSON Lines for the SDK's pytest harness.

Plan 16d's decisions (2026-12-17). D3 and D4 are the owner's; the rest are calls within the brief, for owner approval with the plan.

- **D3 (owner). Sample source.**
  - The log deletes delivered changes after `log.retention.keep`, which defaults to 0. So the dev loop takes the newest changes the log still retains for the pipeline, newest first.
  - When it finds fewer than N, it waits for new ones up to a `wait` deadline: default 10s, at most 20s through the API and 10min from the CLI.
  - No new storage is added and nothing is added to the delivery path. The docs point at `log.retention.keep` as the way to keep history to try against.
- **D4 (owner). Which code runs.**
  - The API and UI dry-run the **deployed** pipeline: the transforms and functions the server loaded at start.
  - A local `walle dev run` runs the **edited** `walle.yaml` and function files against the same samples, reading the log and the sources read-only.
  - The server never accepts code.
- **D5. Where a server dry run executes.**
  - In the API role's process. When the binary has the `python` feature and the pipeline has functions, the API role loads its **own** `PyStep` per pipeline through the worker's load path, and its own enricher, separate from the worker's.
  - Dry-run Python calls go through the worker's chain code (`python::run`) with a **separate** stuck-call budget, `python.max_stuck_calls`. A dry run therefore never counts toward, halts or degrades a live pipeline. At its cap a dry run answers 503, "dry runs are busy (stuck calls)".
  - In a process that also runs workers, the interpreter lock is shared. The docs say so.
  - Without the `python` feature, a pipeline with functions cannot be configured at all (16c), so the case does not arise.
- **D6. Same semantics as delivery.**
  - The dry run uses the worker's code for each stage: `Runner` select, filter and built-ins; the enrichment lookup grouping (extracted from `PartitionWorker::enrich` into one shared helper); `python::run`; and `Runner::route`.
  - It does not re-implement them. A test runs the same inputs through a worker and through the dry run and compares the outputs.
  - A dry run parks nothing, retries nothing and commits nothing. A retryable outcome (an enrichment lookup error, a Python timeout or the R27 budget) is reported as `would_retry: <reason>`.
- **D7. What a dry run shows, per sample.**
  - Its partition and offset.
  - The change **as step 5 receives it**: after enrichment and the built-ins, so masks and hashes are already applied.
  - The outcome: `delivered` (the outputs with their routes), `filtered` (the reason), `failed` (the stage and message) or `would_retry`.
  - The raw log row is **never** returned, so a dry run reveals no more than delivery would.
  - The response also gives the number of samples found in the log, the number that arrived while waiting, and a hint when the log held none ("set `log.retention.keep` to keep delivered changes to try against").
- **D8. Export format (D2).**
  - JSON Lines, one payload-v1 object (`ChangeV1`) per line, of the change as step 5 receives it: the same shape and stage as D7, after the built-ins, before Python.
  - This is the input of `walle.testing.load_changes`.
  - A change the built-ins filter is not exported. A built-in fan-out (`explode`) exports each output.
- **D9. Access.**
  - Dry run: `POST /api/v1/pipelines/{pipeline}/dry-run`, action `DryRunPipeline`. It needs Operator plus DataRead, because it runs code and queries and returns row data.
  - Export: `GET /api/v1/pipelines/{pipeline}/samples`, action `ExportSamples`, as `application/jsonl`. It needs Viewer plus DataRead, like the tail.
  - Both are recorded in the audit log, with parameters only (limit, table, op, wait) and never row data, and both count against the mutation rate limit: bulk row data leaving walle is auditable.
- **D10. Limits.**
  - `limit` is 1 to 200 for the API and up to 10,000 for the CLI.
  - A dry run scans at most 50,000 log entries looking for matches.
  - One dry run at a time per pipeline per process; a second answers 409.
  - The whole request finishes within 25s, under the API's 30s request timeout. A function timeout inside it still applies per call.
- **D11. Metrics.**
  - Dry runs record nothing under the pipeline's `walle.transform.*` or delivery metrics.
  - They record `walle.devloop.runs{pipeline, kind=dry_run|export, outcome=ok|error|busy}`.

### Process pool (plan 16e)

Plan 16e's design (2026-12-19). W1, W3, W4 and W9's fresh-child rule are the owner's; the rest are calls the owner approved in the
brainstorm ("looks right"), marked (call) where they were not discussed.

**Intent.** P2 promised two runtimes behind one contract. `in_process` runs every pipeline's Python in walle's own
interpreter: one interpreter lock for all pipelines, a timed-out call can only be abandoned (R2), and a crash in
native code (a segfault, an abort) kills walle. `process_pool` moves the calls into child processes that walle
starts and supervises in the same container. A child that crashes, hangs or grows too large is killed and replaced.
Each child has its own interpreter lock. No new infrastructure is needed.

**Goals.** Crash isolation, killable timeouts, Python parallelism across partitions, the same contract and results
as `in_process`. **Non-goals.** A sandbox for untrusted or multi-tenant code (the pool isolates crashes; it does
not confine code). Per-function runtimes. Pools shared between pipelines. Windows. **Anti-goal.** A Python failure
that takes walle, or other pipelines, down when only one function or table is at fault; problems show as a metric,
a UI error and a log (the owner's 16c rule).

**Approaches considered (owner picked A).**
- **A. The child is walle, started again** as a hidden `walle python-worker` command, running the same embedded
  interpreter and the same `crates/python` code as `in_process`. One implementation of the contract; parent and
  child are one binary, so they never disagree on types, TypedDicts or the SDK; the `-python` image is unchanged.
- **B. The child is a Python program** (`python -m walle.worker` in walle-sdk). Rejected: it re-implements in Python
  the value conversion 16c wrote in Rust (two implementations that drift), needs a standalone interpreter and
  pyarrow in the image, and a version handshake with the installed SDK.
- **C. Fork from a pre-warmed child.** Rejected: Polars starts threads on import, and forking a threaded process is
  unsafe, the kind of crash the pool exists to contain.

- **W1 (owner). One pool per pipeline.** A pipeline in `process_pool` mode has its own children. A function that
  crash-loops slows only its own pipeline, matching the per-pipeline failure accounting. Each child costs an
  interpreter plus the user's imports (Polars measured about 0.44 s and tens of MB at import, 16c).
- **W2. Choosing the runtime.** `pipelines[i].python: { runtime: in_process | process_pool, pool: { size,
  max_memory } }`. `runtime` defaults to `in_process`, so existing configs behave as before. `pool.size` defaults
  to 2 (1 to 64); `pool.max_memory` (a byte size such as `512MiB`) is unset by default (call: no default fits every
  workload; the docs recommend setting it). `pool` with `runtime: in_process` fails config load
  (`pipelines[i].python.pool needs runtime: process_pool`). The top-level `python.max_stuck_calls` applies to
  `in_process` pipelines only. A pipeline without `functions` may not set `pipelines[i].python`.
- **W3 (owner). The child.** `walle python-worker` is a hidden subcommand of the same binary, built only with the
  `python` feature. The parent passes one end of a Unix `socketpair` as the child's stdin-like fd; nothing is
  created on disk. The child exits when the socket closes (and, on Linux, on its parent's death through
  `PR_SET_PDEATHSIG`). Its stdout and stderr go to walle's log with the pipeline and child as fields, so `print`
  and tracebacks are visible.
- **W4 (owner). Repeated kills poison a change.** A call whose child is killed (timeout, crash, or `max_memory`)
  fails that change retryably, as a timeout does today (R2's per-guarantee handling: Retrying behind its key under
  `at_least_once`, `Interrupt::Retry` under `exactly_once`, tombstoned `transform_failed` under `at_most_once`). The
  third kill of the same change fails it as a function exception does: it follows `on_transform_error` (dead-parked
  or skipped), with the message `function <f> killed its worker 3 times (last: <timeout|crash|memory>)`. A batch
  call killed by a crash or `max_memory` is bisected (R27) like one that raised; a batch call killed by its timeout
  halves the batch (R34) as today, and does not count toward any change's kills until the batch is down to one
  change (call, builder check). Only single-change calls count toward a change's kills, so only the change that
  kills alone is poisoned and the rest are delivered. A killed per-change call is a retryable failure of that input
  only (the worker's `Chained::Retry`): the job goes on with the batch's later inputs, so other keys keep
  delivering under `at_least_once` (call, builder check). The count is the parent's, in memory, keyed by the change's partition and log
  position, removed when the change completes, bounded (call: 10,000 entries, oldest dropped); a walle restart
  resets it (call: at most 3 more kills per change after a restart, documented).
- **W5. Who runs what.** No user Python runs in the walle process for a `process_pool` pipeline: not imports, not
  calls, not a batch function's load-time dry run. The parent keeps everything that needs no interpreter: the
  config, ty and the annotation checks (P4, P5), the table snapshot and stubs, `functions`, `declares`,
  `degraded_reasons` and the P6 re-check's ty half. Children do the rest: `provide_types`, imports, `set_tables`,
  the batch dry run, `call` and `call_batch`. On a schema change the parent re-checks with ty and sends the new
  stubs and tables to every child before that table's next call; a batch dry run runs in one child and its verdict
  comes back to the parent. Calls never wait for a re-check's verdict, as in `in_process` (call, builder check). (Builder: split `PyStep` along this line rather than running a full `PyStep` with its
  own ty in every child.)
- **W6. Timeouts and the worker.** `PythonStep` gains `fn kills_on_timeout(&self) -> bool` (default `false`). For
  the pool step it is `true`: the pool enforces each function's `timeout` itself, measured from when a child takes
  the call (time waiting for a free child is not charged), kills the child at the deadline and returns the
  retryable kill error. The worker then waits for the call without its own timeout and its stuck machinery (R2)
  is not used, so a `process_pool` pipeline never halts on stuck calls.
- **W7. Dispatch.** Each call goes to a free child; a partition with no free child waits. A partition sends its
  next call only after the previous one returns, so key order holds. Up to `pool.size` partitions run Python at
  once, each in its own process.
- **W8. Starting and restarting.** At process start, where `in_process` loads every pipeline's step today
  (`run.rs`), walle starts one child per `process_pool` pipeline to load the functions; its load result is the
  load result: an import error or a contract violation fails startup with the same
  `pipelines[i].functions[j]: <reason>` as `in_process`. The pool's children run only while this process holds a
  partition of the pipeline (call, builder check): in single mode that is from start to stop; in
  `cluster.mode: distributed` the pool starts at the member's first lease of the pipeline and stops after its last
  lease is lost, so a member with no partitions of a pipeline keeps no children for it. The pool never runs more
  children than the partitions this process holds. Later, a child that dies is replaced. Children that
  die during startup (an import that now fails, a crash at load) are retried with backoff from 1 s doubling to
  30 s, reset once a child stays up 60 s (call). While a pipeline has no live child it is degraded,
  `python pool: no live worker (<last reason>)`, and its partitions wait; other pipelines and walle keep running.
  On pipeline stop the parent closes the sockets, sends SIGTERM, and SIGKILL after 5 s (call).
- **W9. Memory.** With `pool.max_memory` set, the parent samples each child's resident memory once a second
  (Linux `/proc/<pid>/statm`, macOS `proc_pidinfo`) and kills a child over the limit; that is a kill with reason
  `memory` (W4). The reason: when a container runs out of memory, the kernel may kill walle itself rather than the
  child that grew.
  (owner, builder check) Memory is sampled, so a child that leaked over many calls can cross the limit on an
  innocent change. A memory kill therefore counts toward W4's three kills only when the killed child was fresh:
  it had handled no call before the one it was killed on. A change whose call is killed for memory in a used
  child is retried in a newly started child (the dispatcher holds it for the replacement). A leak only shows as
  restarts and kills; a row that exceeds the limit alone is poisoned after three fresh tries. Killing an idle
  child for memory charges no change; it counts as a kill with no function (`function=""`) and a restart.
- **W10. Wire.** Length-prefixed frames over the socketpair. The first frame is a handshake: binary version and
  protocol version, refused on mismatch (they are one binary, so a mismatch is a bug). Batch inputs and outputs are
  Arrow IPC, as P2 says, reusing 16c's Arrow layout. Per-change calls and control messages use a serde encoding of
  walle's own types (call: both ends are the same binary, so a second Arrow conversion for one row buys nothing).
- **W11. Dev loop and CLI.** Dry runs and `walle dev run` use the pipeline's runtime, so a crash that would happen
  in delivery shows in the Try tab. The API role's dry-run step (D5) for a `process_pool` pipeline is its own pool
  of one child, never the live pool, started at the first dry run and stopped after 5 minutes without one (call,
  builder check: the start fits the 25 s budget; no resident child per pipeline in every API process). A dry-run kill is reported as `would_retry: <reason>`; a dry run keeps no
  kill counts.
- **W12. Visibility.** Gauge `walle.python.pool.workers{pipeline}` (live children); counters
  `walle.python.pool.kills{pipeline,function,reason}` (reason `timeout`, `crash` or `memory`) and
  `walle.python.pool.restarts{pipeline}`. Each kill logs a WARN with the pipeline, function, reason and the
  child's exit status or signal; a poisoned change appears like any transform failure (UI, DLQ, logs,
  `walle.transform.errors`). `walle.transform.duration` keeps its meaning (the call as the worker sees it).
- **W13. Proof.** Tests run real children with functions that segfault (`ctypes.string_at(0)`), sleep past the
  timeout, allocate past `max_memory`, raise, and work; they check the kill reasons, the poison on the third kill,
  bisection isolating the killing row, restart backoff, that other pipelines keep flowing, and that `in_process`
  and `process_pool` give the same outputs for the same inputs. These tests live in `crates/python` or
  `crates/worker`, not the `walle` crate. `just docker-python-smoke` gains a `process_pool` pipeline. The plan
  measures the per-call cost of the socket hop and child startup locally; results go in the ledger, never in the
  docs.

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
- **R33 (owner, 16c Task 9).** The `-python` image's 535 MB size gate (463.8 MB measured plus 15%, P16) is
  approved. PyPI keeps a human gate: release.yml's `pypi` job, the only job that publishes to PyPI, runs in the
  GitHub `pypi` environment, and the owner sets required reviewers on that environment, so every upload waits
  for the owner's approval there.

## Plans

| Plan | Scope | Depends on |
|---|---|---|
| 16a | Output model (T1–T7), built-ins (B1, B3), per-function metrics (O1), MSRV (K1) | — |
| 16b | SQL enrichment (E1–E5) | — |
| 16c | In-process Python, SDK, embedded ty, `-python` image, PyPI step (P1, P3–P9) | 16a |
| 16d | Developer loop (D1–D11) | 16c |
| 16e | Process-pool runtime (P2, P7 timeouts; W1–W13) | 16c |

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

## Plan 16b execution record

Controller rulings made while executing plan 16b (2026-12-13):

- **R1.** Task 3 adds `Stage::Enrich` and grows the worker recorder's stage arrays in the same commit.
- **R2.** A failed lookup under `at_most_once` tombstones with reason `transform_failed` (the constraint), not the sink's `at_most_once_failed`.
- **R3 (owner).** Point-in-time semantics: enrichment reads the row as of delivery time, not as of the change's LSN, so a retry or redelivery can see different data. Recorded as E7, and stated in the enrichment docs (routing.md, "Point in time") and the exactly-once docs (exactly-once.md: the enriched output can differ between a failed attempt and its redelivery, while the idempotency keys stay the same).
- **R4 (owner).** Startup scope: only an invalid query (prepare fails on syntax, an unknown table or column, a type error, a parameter count other than 1, a missing `key` column) stops the start. An unreachable enrichment database does not: the workers start, walle retries the prepare with the infra backoff (100 ms to 30 s), and reports it through readiness (`enrich:<pipeline>/<name>`), the `walle.enrich.ready` gauge and a rate-limited WARN; `walle check` warns. A query found invalid only after the start is logged as an ERROR and keeps failing its lookups as retryable (Task 5's call: it never stops a running process).
- **R5.** A data-modifying CTE cannot sit inside the wrapper's subquery, so Postgres rejects it at prepare and it is `Invalid` at start, stronger than a runtime read-only error.
- **R6.** `Invalid` is an allow-list: SQLSTATE classes 42 (except 42501), 22 and 0A, plus walle's own parameter-count, key-column and NUL-key checks. Everything else, 42501 included, is `Unreachable` (retried and reported).
- **R7.** `join_on` uses normal CEL null semantics. (Its documented delete form was corrected by R15.)
- **R8.** In `join_on`, only a plain select chain on a null row or a missing key gives null (a missing key WARNs once a minute per enrichment); every other error, `has()` on null included, fails the change at stage `enrich`.
- **R9.** Under `exactly_once` a failed lookup waits the backoff of a sink `TxnOutcome::Retry` (100 ms to 30 s), not `on_failure.retry`.
- **R10.** The `cast_on_key_column_warns_once` flake was root-caused (tracing's interest cache with per-test subscribers) and fixed with one global capture subscriber.
- **R12.** The start never blocks on an enrichment database: the first prepare waits at most 2 s per entry (and overall), and not past shutdown; an entry with no answer is unreachable and retried. A background attempt in flight never holds back the stop.
- **R13.** `walle.enrich.ready` means "query prepared": it stays 1 through a later outage (which shows in `walle.enrich.errors`).
- **R14.** Hiding a database message that quotes an interpolated value ignores value words under 4 characters; the interpolation mask still hides a short value that is a whole token.
- **R15.** R8 stays. Under the default `REPLICA IDENTITY` a delete has neither `before` nor `after` (its key columns are only in `key`), so the old documented form `after != null ? after.customer_id : before.customer_id` failed every such delete. The docs recommend a plain `after.customer_id` (a delete gives null: no lookup, no error), `key.<col>` to join on a key column, and, to enrich deletes under `REPLICA IDENTITY FULL`, `after != null ? after.customer_id : (before != null ? before.customer_id : null)`.
- **R16.** Every lookup (acquire, `BEGIN`, the query and `COMMIT`), and the lazy prepare inside a lookup, is bounded client-side by the pool's acquire timeout + `timeout` + 1 s; past it the lookup fails with `timeout`, and its connection is closed, never returned to the pool. The enrichment pool logs no statements (a slow lookup would WARN with the query's text).
- **Final fix wave.** Under `exactly_once`, once the R10 budget is full, a change whose lookup failed ends the prefix (like an overflowing `Deliver`), so a failure only changes past the cut needed never holds the prefix back. A start cut short by shutdown logs no "cannot reach" WARN. Hiding a database message splits value words on Unicode letters and digits, not only ASCII. Tests capture logs through one shared helper, `walle_testkit::logs` (R11).
- **Task 5.** Lookup error messages pass through the shown-as-written sanitiser in the binary's per-pipeline enricher, so `last_error` and the worker's WARN never quote an interpolated value or the `dsn`. One enricher per process; enrichment names are scoped `<pipeline>/<name>` inside it (names are unique only within a pipeline), so enrichments on one DSN share one pool across pipelines. The catalog's pipeline description gains `enrich` (left out when empty, so existing digests do not change); the API's pipeline status does not show enrichments yet.

Deferred minors that remain:

- Pool recovery after a database restart can fail up to `max_connections - 1` lookups (retryable). TLS error text may include the server hostname (as for the source).
- The `enrich: enrich <name>: ...` repetition in a dead change's `last_error` (the constraint's message under the stage prefix).

## Plan 16c execution record

Controller rulings made while executing plan 16c (2026-12-14), as numbered in its ledger; R2, R4, R10, R11 and the
owner's acceptance of R23 are the owner's:

- **R1.** The stub generator (`walle types generate`) builds in the default feature set without pyo3; `just ci`
  checks that walle's dependency graph (default features and none) has no pyo3 and no ty crate.
- **R2 (owner).** A timeout abandons the call and never uses its result; the changes fail retryably; a pipeline at
  `python.max_stuck_calls` stuck calls halts degraded until one returns (P7).
- **R3.** Functions chain in list order; a fan-out stays one unit per original input (P11).
- **R4, R10 (owner).** Licences: `Apache-2.0 WITH LLVM-exception` and `CC0-1.0` allowed; `colored` (MPL-2.0) and
  `ruff_unicode_names2` (Unicode-DFS-2016) as crate-scoped exceptions.
- **R5, R6.** Backfill rows are `Read` changes; a per-change function declares every row op of its tables or sets
  `undeclared: pass | drop` (fail closed, no default).
- **R7.** `Insert[A, K]`, `Read[A, K]`, `Update[A, K, B]`, `Delete[K, B]`, filled by the stubs, with no runtime
  discriminator.
- **R8, R22, R23 (owner-accepted correction).** Time 24:00 is `walle.END_OF_DAY`/`EndOfDay(offset)`, ±infinity is
  `walle.INFINITY`/`NEG_INFINITY`; both round-trip exactly (P13).
- **R9.** Unchanged TOAST columns are present as `walle.UNCHANGED`, never absent or `None`.
- **R11 (owner).** The embedded ty's binary growth is accepted, in the `-python` image only.
- **R12.** `indexmap` and `toml_parser` stay at the versions the ty crates need (semver-compatible).
- **R13, R14.** Suppression comments and `no_type_check` are refused; ty is an early-error aid, and runtime output
  validation before delivery is the safety boundary.
- **R15 to R20.** `Out.key` is `str`; `walle.JSON_NULL` is JSON null; types walle does not model are text; route
  values are validated against the sink's route fields; `before` only when the change has one.
- **R21.** Identity round-trip property tests, per change and per batch.
- **R24 to R26, R29 (R26 owner).** Batch "specials" (±infinity, NaN, 24:00): `specials: reject` (default) fails such
  a change before the call; `allow` passes a listed null, restored on return, `clear_special` to take it over.
- **R27.** Batch functions must be row-independent; a raising batch is bisected, at most 64 calls per failure.
- **R28.** Frame dtypes come from the schema alone, never from data.
- **R30, R31.** Types are per source (`walle_types.<source>`); table-vs-table name collisions are refused; generated
  modules alias their own names, and the keywords `None`, `True`, `False` get a trailing `_`.
- **R34.** Python retries make progress: depth-first bisection, the `exactly_once` cut at the first unresolved
  change, and a Python batch that halves after each whole-batch timeout, down to one change (P7).
- **Final review (I2).** The types a function is checked against at load, its batch dry run and its runtime type
  hints are derived through the pipeline's `columns` rules (rename, exclude, cast, mask, compute), with the same
  projection the worker applies before step 5 (T5), so a function is typed against the change as it receives it.
  Re-checks still key on the source's schema version.
- **Final review (M1).** A function that changes a key column's value in `after` re-keys the change; it is
  documented next to the `key=` WARN, not detected.
- **Final review (M5).** The config digest members compare includes a SHA-256 of each function file's contents.

Task 9 calls:

- `walle check` loads the functions as `walle run` does. Without `--connect` only the tables `tables.include` names
  exactly are known, without a schema, so the functions load unchecked (a warning); with it the tables come from the
  schema registry and the source's catalog. A catalog-only table is typed from the catalog as version 0, so the
  first registered version supersedes it (P6).
- `walle run` loads every pipeline's functions one at a time on a blocking thread, after the system DB is open and
  before the cluster, readers and workers start; any load error fails the start.
- The worker's `route_fields`, `python` and `python_max_stuck_calls` are set only in a `python` build, so the
  default build's run path is unchanged.
- A function whose body passes `key=` to the SDK's `Out` or `Out.of` gets the T3 re-keying WARN at load and in
  `walle check` (`check::sets_record_key`, on the ruff AST of the named function only).
- The default release binary at Task 9's HEAD and at 2ac5433 (both without `python`, built by the Dockerfile on
  linux/arm64) are the same file size, 57,629,312 bytes, but not byte-identical: the new config and describe code
  shift codegen (`.text` −33,408 bytes, other sections +3,224; allocated sections −30,184 bytes in all).

Deferred minors that remain:

- `just licenses` (default features) still warns "config found for a crate not present in the graph" for the two
  crate-scoped exceptions (R10): those crates are only in the `python` graph. The `-python` image's licence page,
  built with `--features python`, does not warn. Silencing it needs an about.toml change (owner).
- Polars and the SDK's own licences are not in the image's licence page (it lists Rust crates and the UI's
  JavaScript).
- The `-python` image keeps wolfi-base's busybox shell (apk is removed), unlike the default distroless image.
- `.github/dependabot.yml` tracks only Docker digests and GitHub Actions, so nothing keeps
  `python/walle-sdk/uv.lock` or `build-constraints.txt` fresh; both are regenerated by hand.

Task 9 fix round 1:

- **R32 (coordinator).** The `-python` image has the default image's supply-chain treatment: the same grype gate
  in docker.yml, edge.yml and release.yml (in release.yml before the push), provenance and SBOM attestations and a
  cosign signature in release.yml's `sign` and edge.yml's `sign-python`, an `:edge-python` / `:sha-<7>-python`
  build in edge.yml, and Wolfi package revisions pinned in the Dockerfile.
- The `pypi` job runs last (after every artifact job, `sign` and the draft `release`), only for a release tag
  push. The SDK's version check (`scripts/sdk-version-check.sh`) runs in release.yml's `version` job and in
  `just sdk-check`.
- The image's venv installs the SDK's dependencies from `uv.lock` with `--require-hashes`; the final stage
  refuses `sitecustomize`, `usercustomize` and any `.pth` file and removes apk.
- The start-time catalog read is bounded (10 s per source); past it walle WARNs and types from the registry.

Task 9 fix round 2:

- The SDK's build backend is pinned: `[build-system] requires = ["hatchling==1.33.0"]`, and
  `python/walle-sdk/build-constraints.txt` (hatchling and its dependencies, with hashes, from `uv pip compile
  --generate-hashes`) is passed as `--build-constraints ... --require-hashes` to `uv build` in the Dockerfile
  (the image installs the built wheel) and in release.yml's `pypi` job. A wrong hash fails the build (checked).
- `check::sets_record_key` also follows `from walle import Out as <alias>`.

## Plan 16d execution record

Plan 16d (the developer loop, D1 to D11) was built in eight tasks on `claude/plan-16d-devloop` (2026-12-17 to
2026-12-18), then a fix wave after the final review. Controller rulings P1 to P16 are numbered as in its ledger;
P10 to P16 were made by the coordinator.

What was built:

- **Chain** (`walle-worker`): the dry run's chain, which reuses the worker's stages (`Runner` select, filter and
  built-ins; the extracted `enrich_changes`; `python::run`; `Runner::route`) and delivers nothing. It reports
  `delivered`, `filtered`, `failed` or `would_retry`, and `walle.devloop.*` metrics labelled by pipeline. A test
  compares it with a worker on the same inputs.
- **Samples** (`walle-api`): `samples::latest`, which scans the log newest first for a pipeline's changes, with a
  bounded scan and a wait for new changes through a pluggable `Waiter`.
- **API routes**: `POST /api/v1/pipelines/{pipeline}/dry-run` and `GET /api/v1/pipelines/{pipeline}/samples`
  (`application/jsonl`), the `DryRunPipeline` and `ExportSamples` actions, audit with parameters only, the mutation
  rate limit, one busy flag per pipeline, a 25 s deadline, and `walle.devloop.runs{pipeline, kind, outcome}`.
- **Api-role wiring**: in an api-only process the API role loads its own `PyStep` per pipeline; in a combined
  process it shares the workers' steps, with its own `Chain` and stuck-call budget. It always has its own capped
  enrichment pool, and an api-only process opens no dry-run connection at start.
- **CLI**: `walle dev run` and `walle dev export` on the edited config, read-only, with `--wait` up to 10 minutes
  and `--last` up to 10,000.
- **SDK export test**: the pytest harness reads a golden export (`crates/bin/walle/tests/golden`), so the export
  format and `walle.testing.load_changes` cannot drift apart.
- **UI**: the Try tab on a pipeline's page, with the results, a partial-export warning and a confirmed download,
  and its screenshots (`try-*-{light,dark}.png`).
- **Docs**: `site/src/content/docs/guides/developing-transforms.md`, and a pointer from `concepts/python.md`.

Rulings:

- **P1.** The CLI waits through a pluggable waiter: `latest_with(.., waiter)`, a hub-based waiter for the API and a
  `LogStore::wait_for`-polling waiter for the CLI, so the scan is not written twice.
- **P2.** `Chain::new` takes `pipeline: &str` and labels the `walle.devloop.*` instruments with it, as several
  chains share one meter.
- **P3.** A dry run does not chunk Python inputs by `max_batch`. R34's halving handles timeouts. No delivery
  guarantee applies, and batch functions are row-independent (R27).
- **P4.** Task 2's interface changes are accepted: a `pipeline` parameter (the backfill-origin rule),
  `SampleQuery.table: Option<(String, String)>`, `&mut dyn Waiter` with `arm()` before the ends are read (no missed
  append), and a scan bound that covers entries read while waiting.
- **P5.** Rows without a transaction are ranked round-robin by their per-partition position, so they never starve
  CDC rows.
- **P6.** One busy flag per pipeline covers a dry run and an export: either one running answers 409 to the other.
  It also bounds the hub subscriptions of waiting requests.
- **P7.** An unknown schema version takes positional names, as in the worker (D6). The `schema` stage appears only
  when the registry errors. `op` is a string parsed by the tail's `parse_op`. The export is oldest first (the replay
  order for pytest) and the dry run newest first. A run past its deadline is not cancelled: it holds the busy flag
  until the chain returns, which function timeouts bound.
- **P8.** An export reports what it skipped, as a `walle-skipped` count header and a `walle-skipped-reason` first
  reason; `Chain::staged` returns the skipped changes.
- **P9.** A partial export cannot silently become a fixture. `walle dev export` prints "N changes skipped:
  <reason>" on stderr, still writes the file and exits 3 unless `--allow-partial`. The UI downloads through the
  page so it can read the headers, shows the warning and asks to confirm saving a partial file.
- **P10.** The devloop has its own enricher pool (at most 2 connections, opened lazily), never the live
  enricher's, in every process. Python steps are still shared in combined processes. A Docker test holds the
  devloop's connections with `pg_sleep` and shows a live lookup still completes in its normal bound.
- **P11.** The api-only startup deviation is accepted and documented: an invalid enrichment query shows at the
  first dry run, and `walle check --connect` prepares the devloop enricher's queries.
- **P12.** In a dry run, an enrichment lookup of kind `Query` (an invalid query) is `failed` at `enrich`, not
  `would_retry`, because a worker would refuse it at start.
- **P13.** The devloop pool is shared per enrichment database (cap 2), not per pipeline, to keep the source
  database's footprint small. A step shared with a worker (combined process) means a dry run can re-run a
  function's type check earlier than the worker would, and so its verdict can move.
- **P14.** An export holds row changes only (insert, update, delete, read), because Python functions and
  `walle.testing.load_changes` take only those. `Chain::staged` leaves out truncate and message changes without
  counting them as skipped, an export with `op=truncate|message` is a 400 (API) and an error (CLI), and a dry run
  still takes all six ops. An export also samples row changes only (`SampleQuery::rows_only`), so its `limit`
  counts the changes it can hold.
- **P15.** An api-only process whose pipeline's functions fail to load still starts, by the owner's rule that a
  function problem must not take the system down (and the UI is most needed when functions break). That pipeline
  gets no dev loop: one ERROR at start, and its dry run and export answer 503, "dry runs are unavailable:
  functions failed to load: <reason>". The other pipelines' dry runs work. Workers keep 16c's fatal load. The
  api-only load uses a no-op meter, so the process records none of the pipelines' `walle.transform.*` series
  (D11), and its type check messages start with `dry run: `.
- **P16.** An empty export does not overwrite anything (the P9 risk again): `walle dev export` writes nothing,
  leaves `--out` as it was, prints why on stderr and exits 4; the UI shows "Nothing to download" with the reason;
  the API answers 200 with an empty body and a `walle-hint` header.

Other calls:

- The Try tab shows routes and outputs only when they say something: no empty route, and an output equal to the
  staged change is collapsed. The built-ins change the staged change, so a delivered output only differs from it
  with Python or a route.
- The CLI shows zero samples for an empty or never-started log instead of creating it, and a hint for a source
  with no namespace yet. Its `--op` takes the same values as the API's.
- `walle dev run` exits 0 whatever the outcomes; exit code 1 is a config or connect error, 3 a partial export
  and 4 an export with nothing to write (P16).

Final-review fix wave:

- `walle dev` hung when another thread logged (the Python load, the type check thread): `main` held the stderr
  lock across the command. It now passes an unlocked `stderr`; a binary-level test runs `walle dev run` while
  SQLite's connection threads log.
- `walle-skipped-reason` carries only the stage form, `<stage> failed` or `would_retry`, never the message
  (`Skipped::kind`); the CLI's stderr and a dry run keep the full reason.
- `walle.devloop.runs` counts every 400 as `outcome=error`, the export's op refusal included.
- The CLI refuses an export's non-row `--op` before it connects.
- The guide promises only that the dry runs' stuck-call budget never affects the live pipeline, and states that
  in a combined process a dry run can surface a newer schema's type check result on the live pipeline earlier.
  The Try tab and its download need the operator role and `data:read`; a viewer exports through the API only.
- The deferred minor from Task 6 is done: the export golden test asserts `!out.contains("tok-")`.
- No CI, `deny.toml` or `about.toml` change and no new dependency. The default build stays Python-free.

## Plan 16e execution record

Plan 16e (the process-pool runtime, W1 to W13) was built in nine tasks on `claude/plan-16e-process-pool`
(2026-12-19), each reviewed. Rulings PL1 to PL6 were made while planning and R1 to R8 during execution, numbered
as in its ledger. The per-call and start-up measurements the plan asked for were taken locally and are kept in the
ledger, not in the docs.

What was built:

- **Config** (`walle`): `pipelines[].python: { runtime, pool: { size, max_memory } }`, with the three config
  errors of W2 and the generated reference.
- **Pool** (`walle-python`, `runtime` feature): the wire (`rmp-serde` frames over a socketpair, with a handshake),
  the child (`serve`), `ChildProc` (spawn, send, kill, stop), restart backoff, memory sampling, and `PoolStep`
  with the kill counts, the poison on the third kill and the dry-run pool of one child.
- **Contract split** (`walle-python`, `check` feature): `Checks` (ty and the annotation checks, with no
  interpreter), `LoadSpec` and `Regenerated`, so a child loads what the parent checked.
- **Worker** (`walle-worker`): `PythonStep::kills_on_timeout`, the per-input retry of a killed single-change call,
  `walle.python.timeouts` for pool kills, and `hold` so a pool runs only while the member holds partitions.
- **Bin**: the hidden `walle python-worker` command, the pool wiring in `run.rs`, and the three
  `walle.python.pool.*` metrics.
- **Proof**: a failure suite with real children (segfault, sleep past the timeout, allocate past `max_memory`,
  raise), run through the real worker, in `crates/python/tests`. No Docker test in the `walle` crate.
- **Docs**: the "Process pool" section of `concepts/python.md` and the three metrics in `operations/monitoring.md`.

Planning rulings:

- **PL1 (W3). No death signal.** `PR_SET_PDEATHSIG` needs `libc`. The child reads its socket on a thread of its
  own and exits on EOF, even while the main thread is inside a Python call. The kernel closes the parent's end when
  the parent dies, however it dies. A test kills the parent's end and checks the child is gone within 2 s.
- **PL2 (W3). The socket is the child's stdin.** The parent passes one end as the child's stdin; the child takes it
  back from there. No fd numbers are passed and no `pre_exec` is used.
- **PL3 (W8). Stop.** The parent closes the socket (the child exits by PL1), waits 5 s, then kills it. No SIGTERM,
  which would need `libc`.
- **PL4 (W10). No Arrow on the wire.** The child runs the same `Loaded::call_batch` as in process, which already
  builds the Arrow frame from `&[Change]`. The wire carries walle's own types for every call. Arrow IPC would need
  a new dependency and a second conversion on each side. This replaces the "batch frames are Arrow IPC" part of W10.
- **PL5 (W9). Memory on macOS.** macOS (development only) reads resident memory with `ps -o rss= -p <pid>`; Linux
  reads `/proc/<pid>/statm`. Both are std only.
- **PL6. Kill identity.** One pipeline has one source, so a change is keyed by its position and output index in the
  pipeline.

Execution rulings:

- **R1.** A `call_batch` of exactly one change killed by a timeout is a per-input retry (counted as a single-change
  kill), never a stop of the run. Only a batch of more than one change halves, since a batch cannot halve below one
  change (R34).
- **R2.** Pool metrics are optional: dry-run and `walle dev` pools record none (D11).
- **R3.** `Checks` may use `tracing` and `walle-telemetry`, so those existing workspace dependencies join the
  `check` feature. No new crates.
- **R4.** The Docker image builds (`docker-python`, `docker-python-smoke`) moved to the final verification, because
  of disk space.
- **R5.** A child's first exchange (hello and load) has a 60 s deadline. Past it the child is killed and the start
  fails with `python worker did not load within 60s`, so a hanging import cannot block a start forever.
- **R6.** A child started after a schema change loads the newest checks. A load-time dry-run failure there is the
  function's stale or degraded verdict (as P6 in process), never a crash loop at load.
- **R7.** At the start of a shutdown, static or leased, the worker calls `hold(0)` before it joins its partition tasks. The pool then wakes
  every caller waiting for a child. They fail with a crash-kind error that is not counted toward poisoning or the
  kill metrics, and the change is retried after the restart. With partitions held and no live child, callers keep
  waiting (W8).
- **R8.** A dry-run pool keeps no kill counts (W11 gap): a kill there always reports `would_retry` and never
  poisons.

Other calls:

- Only a failed start backs off. A child killed in a call is replaced at once.
- The kill key includes the function, so two functions of one chain do not share a count.
- A pool pipeline's functions are claimed in walle (R30) although it never imports them: the same rule as in
  process.
- The top-level `python.max_stuck_calls` applies to `in_process` pipelines only.

Left for later: a lost lease while other partitions are still held does not release a waiting call (R7 covers
shutdown); the leased start can spawn a child before the first `hold`.
