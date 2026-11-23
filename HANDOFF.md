# Handoff: walle — open-source Sequin replacement (Rust CDC platform)

You are continuing a design conversation from a chat session. Nothing has been coded yet —
this repo (github.com/omer9564/walle, private) is empty apart from this file.
Before writing code, VERIFY the claims marked [verify] against current upstream sources
(GitHub repos, docs, release notes) and tell me what changed or was wrong. Then propose
any design corrections, and only then start on the scaffold tasks at the bottom.

## Goal
Open-source (fully OSS) replacement for Sequin (sequinstream/sequin, Postgres CDC → sinks),
built in Rust on top of supabase/etl. Monorepo. Mostly feature parity with Sequin, but
horizontally scalable, with Python functions instead of Elixir, a UI, config.yaml,
a Terraform provider later (not day 1), and other sources besides Postgres later.

## Sequin parity targets
Postgres CDC with backfills at any time, filters, transforms, routing, enrichment (SQL against source),
message grouping (per-key ordering), at-least-once delivery with retries/DLQ, change retention/replay,
YAML config, management API, web console, Prometheus metrics, pull-based HTTP stream with consumer groups.
Sinks: webhook, Kafka, NATS, SQS, Redis Streams, GCP Pub/Sub, Kinesis, Event Hubs, RabbitMQ,
Elasticsearch/Typesense/Meilisearch. [verify current Sequin sink list + feature set]

## Sequin problems to design against
- Single stateful node does everything; can't scale out
- Slow sink → slot not advanced → WAL bloat on source
- Elixir functions (niche language)
- Heavy deps just to run (own Postgres + Redis) [verify]
- YAML vs UI config drift
- Idle-DB slot WAL growth

## Core architecture (agreed direction)
Postgres → Reader (exactly 1 per slot, lease-elected) → durable Internal Log (partitioned by
source/table/key-hash) → Workers (N, scalable: CEL filter → Python transform → route → sink delivery,
retries, DLQ, per-key ordering). Backfillers (N) write PK-range chunks into the same log.
Control plane: API (axum) + reconciler + config store (SQLite in single mode / Postgres in multi) + static UI.

Key points:
- Hard limit: one slot = one walsender decoding serially. Opening more slots doesn't scale one source
  (each slot decodes the full WAL on the primary). Scale = delivery/transform/sinks + many sources spread
  across reader nodes (multi-tenant: thousands of DBs).
- Reader acks the LSN only after a durable append to the internal log → slow sinks never hold the slot.
- Reader election: a slot allows only one active connection (active_pid) = natural mutex; plus a lease
  epoch in the control DB, stamped on every log append (fencing against split-brain).
- Heartbeat via pg_logical_emit_message for idle DBs; alert near max_slot_wal_keep_size.
- Backfills: DBLog watermark algorithm (low/high watermarks via pg_logical_emit_message, PK-range chunks,
  drop chunk rows that conflict with streamed events). Lock-free, resumable, parallel, any time.
- Source HA: PG17 failover slots (failover = true) [verify]; later logical decoding on standby (PG16+).

## Internal log: `LogStore` trait
- Embedded segment log (e.g., fjall or custom segments) for single-container mode
- NATS JetStream as the distributed default: subject-mapping partitioning
  `cdc.<src>.<table>.{{partition(N,pk)}}` for per-key ordering [verify syntax]; KV/object store for state/snapshots
- Kafka/Redpanda as an optional second backend
OPEN: JetStream required in distributed mode, or Kafka a first-class equal?

## Canonical envelope (source-agnostic; future MySQL/Mongo readers)
source_id, namespace, table, op{insert|update|delete|truncate|message}, key, before?, after,
changed_cols?, schema_version, position (opaque bytes + per-source comparator; PG = LSN + txn idx),
txn{id, commit_ts, seq, last?}, idempotency_key = hash(source, position).
Internal schema registry, versioned on DDL/relation messages. No Postgres types leak past the reader.
Delivery: at-least-once, per-group-key ordering (PK default, overridable); per group: block on failure or skip to DLQ.

## Functions
- Tier 0: CEL (cel-interpreter crate) for filters/routing. Sandboxed, µs-fast, no Python needed for ~80% of cases.
- Tier 1: in-process PyO3, batch API `def transform(batch: list[Change]) -> list[Out]` (one FFI crossing per batch).
  Target free-threaded CPython 3.13t/3.14t [verify PyO3 free-threaded support status]. No isolation → self-hosted only.
- Tier 2: Python sidecar process pool over UDS/gRPC with Arrow IPC batches; per-function venvs/pip deps; scales separately.
  Required if code is ever untrusted/hosted.
- Same function contract for both Python runtimes. Kinds: filter, transform, route, enrich (enrich = batched SQL against source).
- Python SDK package: typed Change stubs + local pytest harness on recorded envelopes. UI: "test against last N real changes".

## supabase/etl usage
Use its replication + table-copy layers; own the pipeline orchestration (its model is reader→destination,
ours is reader→log→workers). Pin a git commit, wrap it behind our own traits, contribute upstream.
Bonus: BigQuery + Iceberg destinations come almost free.
[verify: crates.io release status, current crate split, v2 architecture, which Postgres versions are supported,
how initial copy works (per-table slots?), Destination/state-store trait shapes, replication client (rust-postgres fork?)]

## Deployment: one binary with roles
`walle --roles=all` (single container: SQLite + embedded log + embedded UI via rust-embed)
`walle --roles=api,ui | reader | worker | backfiller`, plus a py-runtime sidecar image.
docker-compose + Helm; maybe an operator later.

## Control plane (makes Terraform cheap later)
Resources: Source, Slot/Publication, Pipeline, Function, Sink, Backfill, Secret.
Stable IDs, idempotent PUT, /plan diff endpoint, OpenAPI as the source of truth → generate the TS client (UI),
the Go client (Terraform plugin framework), and the CLI (apply/plan/export).
Resources marked managed_by: yaml|terraform are read-only in the UI (no drift).
Reconciler: desired → actual (slot leases, partition assignment, publication create/drop).

## Sink priority
1) webhook, Kafka, NATS, SQS, Redis Streams, pull HTTP stream  2) Pub/Sub, Kinesis, Event Hubs, RabbitMQ
3) ES/Typesense/Meilisearch  4) BigQuery/Iceberg via etl.
`Sink` trait: batch, ack, retryable-vs-fatal error classification. WASM plugin sinks later.

## Observability/UI
Metrics: slot lag bytes, commit→deliver p99 per sink, DLQ depth, backfill progress, Python time per batch.
OpenTelemetry + Prometheus. UI: pipeline graph, live tail, per-message trace across stages,
function editor with replay, slot health.

## Monorepo layout
crates/ core · source-postgres · log{,-embedded,-nats,-kafka} · runtime-{cel,python} · sinks/* ·
        control-plane · worker · backfill · cli · bin/walle
ui/ (React/Vite, generated TS client) · sdk/python/ · terraform-provider/ (Go) ·
deploy/ (docker, compose, helm) · docs/ · bench/ (reproducible throughput harness)
Cargo workspace + pnpm workspace; just or moon as the task runner.

## Phasing
v0.1 single binary, PG reader, embedded log, webhook/Kafka/NATS sinks, CEL, PyO3 transforms, YAML plan/apply, basic UI + metrics
v0.2 DBLog backfills, distributed mode on JetStream, role split, Helm
v0.3 Python sidecar, enrichment, pull stream, more sinks
v1.0 reader HA with failover slots, Terraform provider, published benchmarks
later: MySQL source

## Decisions
- Project name: walle (decided)
- Open — ask me before locking these in:
  1. JetStream required vs Kafka first-class (default if no answer: JetStream behind the LogStore trait)
  2. Hosted/multi-tenant ambitions (decides whether Python sandboxing is mandatory)
  3. License: Apache-2.0 (matches etl; default) vs AGPL/BSL
  4. Target SLOs (rows/s per source, p99 latency) → batch sizes, how far Arrow goes

## First tasks (after verification + my answers)
1. Report the [verify] results and any design corrections; update this file with them.
2. Scaffold the monorepo: Cargo workspace, crate skeletons, the `core` envelope types,
   `Source`/`LogStore`/`Sink` traits, `walle` binary with `--roles` parsing, CI (fmt, clippy, test).
3. Spike: a Postgres reader on supabase/etl → embedded log → stdout sink, with LSN ack after durable append.
   Integration test against Postgres 17 in docker.

---

## Verification results (2026-11-22)

### Sequin (v0.14.6, 2026-02-18; MIT; no commits since 2026-02-23)
- Team joined Notion (Notion blog post, 2026-01-09). Repo not archived, but effectively stalled ~9 months → strengthens the case for walle.
- Sinks (16 + pull stream): Azure Event Hubs, GCP Pub/Sub, Elasticsearch, Kafka, Kinesis, Meilisearch, NATS, RabbitMQ,
  Redis Stream, **Redis String**, **S2**, **SNS**, SQS, Typesense, Webhook, Sequin Stream (HTTP pull). Our list was missing SNS, Redis String, S2.
- Functions: Elixir (restricted stdlib) for filter/transform/route; enrichment is batched SQL against the source (`$1` = PK array, 0–1 row per message → `metadata.enrichment`).
- Retries: exp. backoff capped at 3 min, infinite by default; `max_retry_count` *discards*. **No true DLQ** → walle DLQ is a real differentiator.
- Change retention = writes changes into a table in the *source* DB (pg_cron/pg_partman cleanup); replay = backfill from that table. walle keeps retention in its internal log instead.
- Pull stream: one consumer group per sink; receive/ack/nack, 30s visibility timeout, max-ack-pending, max-waiting (429).
- Self-host deps: own Postgres **and** persistent Redis (also used for locking/leader election) — claim confirmed. Sources must be PG14+.
- Scaling: active-passive only (one node runs all sinks; others hot standby). Vertical scale only. Benchmark claim: 50k ops/s, p99 253 ms.
- README claims "exactly-once processing" via idempotency keys (really at-least-once + idempotency key).

### supabase/etl (HEAD bb1eec63, 2026-11-20; Apache-2.0)
- **Not on crates.io** (the `etl` name belongs to an unrelated 2017 crate). Git-only, all crates 0.1.0, README says pin a `rev`. Must copy its `[patch.crates-io]` sqlx fork entries. Edition 2024, **MSRV 1.95**.
- Crates: `etl` (engine), `etl-postgres`, `etl-destinations`, `etl-config`, `etl-replicator` (bin), `etl-maintenance`, `etl-telemetry`.
- No "v2" redesign; model = 1 apply worker + N table-sync workers, single process, no disk spool.
- PG 14–19 supported (row filters/column lists 15+, standby decoding 16+).
- Initial copy: **one temporary slot per table** (`CREATE_REPLICATION_SLOT ... (SNAPSHOT 'use')`), intra-table parallel via `pg_export_snapshot` + ctid ranges. Handoff mirrors PG's tablesync state machine (Init → DataSync → FinishedCopy → SyncWait → Catchup → SyncDone → Ready).
- `Destination` trait (native async fn): `write_table_rows`, `write_events(events, durability, AsyncResult)`, `drop_table_for_copy`, startup/shutdown. **Destination controls LSN ack**: complete with `Accepted` vs `Durable`; flush LSN only advances past a commit once a cumulative `Durable` covers it. ✅ "ack only after durable append" works natively.
- Stores: `StateStore`, `SchemaStore` (+ `DestinationStore`), in-memory and Postgres impls.
- Replication client: supabase/rust-postgres fork (tokio-postgres + postgres-replication).
- Destinations: ClickHouse, BigQuery, DuckLake, Snowflake. **Iceberg was removed.**
- pgoutput **proto_version 1** → no in-progress txn streaming (large txns arrive only after commit).
- **`pg_logical_emit_message` is NOT surfaced**: only its own `supabase_etl_ddl` prefix is handled; other prefixes are logged and dropped. `Event` enum has no Message variant.
- Internals (`replication`, `runtime`, `postgres` modules) are crate-private: usable as `Pipeline::new(config, store, destination)` only.

### Other claims
- NATS (v2.15.3): `{{partition(N, a, b, ...)}}` takes one or more *wildcard token indexes* — the key must be a subject token. Keep the key token, e.g. `cdc.{{wildcard(1)}}.{{wildcard(2)}}.{{partition(16,3)}}.{{wildcard(3)}}`. Works as stream-level `subject_transform`. Practical subject cap = `max_control_line` (4 KB) → hash/encode PKs (no dots/whitespace). Changing N reshuffles keys; transform edits only apply to new messages.
- PyO3 (latest 0.30.1): free-threaded default since 0.28; **0.29 dropped 3.13t** → target **3.14t** (PEP 779: officially supported, optional). Embedding: `Python::attach`/`detach` (renamed from `with_gil`), pyclasses must be `Send + Sync`.
- PG failover slots: confirmed (`failover` param, `sync_replication_slots`, `synchronized_standby_slots`, `hot_standby_feedback`, physical slot via `primary_slot_name`; only `synced = true` slots usable after promotion). Standby decoding PG16+ confirmed. **PG19.0 released 2026-11-19**. PG18 added `idle_replication_slot_timeout`, publishing generated columns.
- CEL: use **`cel`** (0.16.0, cel-rust/cel-rust), not `cel-interpreter` (stalled at 0.10.0).
- fjall 3.1.13 stable. Append-only log crates (okaywal, commitlog) are stale → custom segment log or fjall.
- `pg_logical_emit_message`: pgoutput needs `messages 'true'`; emitting alone doesn't advance the slot — it gives the client an LSN to confirm (standard heartbeat pattern). Must be emitted in the slot's DB.
- `pg_replication_slots.wal_status` (reserved/extended/unreserved/lost) + `safe_wal_size` → alert on these.

## Design corrections (proposed)
1. **Watermarks and heartbeats can't use `pg_logical_emit_message` through etl.** Options: (a) upstream PR adding `Event::Message` (small, likely welcome); (b) meanwhile use a `walle.watermark` / `walle.heartbeat` table in the source, included in the publication — this is actually the original DBLog paper design and works on any source. Plan: do (b) now, propose (a) upstream, switch when merged.
2. **Backfills are ours, not etl's.** etl's table copy is initial-sync only (per-table temp slots, tablesync state machine). walle's "backfill any time" = own DBLog backfiller using plain SQL connections (keyset PK chunks), not etl slots. Use etl's initial copy only optionally, or skip it entirely and make "initial snapshot" just a backfill.
3. **Slot budget:** if we use etl's initial copy, it opens 1 extra slot per table being synced → counts against `max_replication_slots`. Another reason to prefer (2).
4. **No large-txn streaming (proto v1):** reader memory for huge txns must be bounded → spill to the internal log per txn chunk, with the `txn.last` marker; workers only emit after commit. Upstream: proto v2 streaming support.
5. **"BigQuery + Iceberg almost free" → "BigQuery, ClickHouse, Snowflake, DuckLake via etl destinations"**, but those take etl's `Destination` shape, not our `Sink` — needs an adapter, so "almost free" is optimistic.
6. **Wrap etl hard:** Git dep with pinned rev + its sqlx patch; MSRV 1.95 → our toolchain pinned to ≥1.95 via rust-toolchain.toml.
7. Sink list: add SNS, Redis String, S2 to parity targets.
8. Python: target 3.14t (not 3.13t); PyO3 ≥0.30.
9. CEL crate: `cel`.
10. Test matrix: PG 14–19 (primary target 17/18; failover-slot tests on 17+).
11. NATS subjects carry a hashed key token (fixed-length, base32) — partition count fixed at stream creation; repartitioning = new stream + migration.

## Project goals (from owner, 2026-11-22)
- Highly scalable · high throughput · minimal latency
- Highly configurable — sources, destinations, and the system itself
- Monitorable via OpenTelemetry
- Minimal infra requirements for walle itself (resources AND databases)
- Multiple deployment strategies (single binary → role-split → distributed)

## Decisions round 2 (2026-11-22)
- **Watermarks/heartbeats:** can't piggyback on etl's `supabase_etl_ddl` prefix — etl requires those messages
  to be transactional (non-transactional → pipeline error), parses the payload as its `SchemaChangeMessage`
  (anything else → pipeline error), and consumes it internally to update schema (never forwarded).
  (`crates/etl/src/replication/apply/mod.rs::handle_message`.) Plan stands: watermark/heartbeat tables now,
  upstream `Event::Message` PR in parallel.
- **etl source-DB footprint:** `Pipeline::start` installs an `etl` schema + DDL event trigger in the source
  (creating event triggers needs superuser / rds_superuser). Can be disabled but then DDL tracking is lost.
  Conflicts with "minimal DB requirements" → walle makes it opt-in, with relation-message-based schema
  tracking as the default fallback.
- **Backfills:** fully walle-owned. Backfillers write straight into the internal log (bypassing the reader),
  same as the CDC path — workers can't tell the difference except for the `backfill` origin marker.
- **Parity, not compatibility:** names/interfaces/protocols may differ from Sequin; migration guides or a
  compat layer can come later.
- **Python:** minimum 3.14 (free-threaded build), PyO3 ≥0.30. Ships as an image anyway.
- **Postgres test matrix:** every non-EOL major. As of 2026-11-22: **15, 16, 17, 18, 19** (PG14 EOL 2026-11-12).
  Version-gated features (failover slots 17+, standby decoding 16+) are tested only where available.
- **Sinks:** start small, plan big — v0.1 ships webhook + one more (stdout for dev). The `Sink` trait,
  config schema, registry, conformance test suite and metrics must make adding a sink a single-crate job.
  Sequin's full list (incl. SNS, Redis String, S2) stays as the long-term parity target.

## Internal transport (reader/backfiller → workers)
Requirements: durable before LSN ack · partitioned by group key (per-key ordering) · consumer groups with
rebalancing · retention + replay · ms-level latency · minimal extra infra.

`LogStore` trait, three implementations, chosen by deployment mode:
| Mode | Transport | Extra infra | Notes |
|---|---|---|---|
| single (`--roles=all`) | embedded segment log (fjall or custom segments) | none | in-process, fsync'd before ack |
| distributed (default) | NATS JetStream (R3) | one small Go binary | subject partitioning for key order; KV for leases/offsets → can replace the control-plane Postgres too |
| distributed (alt) | Kafka / Redpanda | existing cluster | for shops that already run Kafka |

Recommendation: JetStream is the distributed default because it keeps infra minimal (walle + NATS, no
Postgres/Redis required for walle itself), has ms-level latency, and gives us KV + consumer groups. Kafka is a
supported adapter behind the same trait, not a co-equal default.
Considered and rejected as default: Postgres-as-queue (throughput/latency ceiling), object-storage logs
(S3/S2-style; 100ms+ latency), built-in Raft log (large engineering cost — maybe later as "no external infra"
distributed mode).
Optional per pipeline: `transport: direct` (reader → worker, no log) for lowest latency, accepting that a slow
sink holds the slot.

## Decisions round 3 (2026-11-22) — zero footprint in the source DB, no external broker
Rule: **walle never creates tables, triggers or schemas in the user's source database.** The source needs only
a publication, a slot, and a role with REPLICATION + SELECT.

- **Heartbeats: not needed.** etl already confirms the keepalive `wal_end` to Postgres whenever nothing is in
  flight (`checkpoint_lsn()` → `last_received_lsn` when quiescent, `replication/apply/mod.rs`). So an idle
  database in a busy cluster lets its slot advance without any writes. walle only adds monitoring
  (`wal_status`, `safe_wal_size`, confirmed-LSN age) plus an alert.
- **Backfill watermarks without tables: snapshot-based DBLog.** Each chunk runs `SELECT pg_current_snapshot()`
  + the PK-range `SELECT` in one REPEATABLE READ transaction. Stream events carry the txn xid (etl
  `BeginEvent.xid`, u32 → widen with epoch). Rules: an event whose txn is visible in the chunk snapshot is already
  reflected in the chunk; an event whose txn is not visible and touches a chunk key evicts that key from the chunk.
  Emit the chunk once the stream passes the snapshot's `xmax` (all in-flight txns resolved).
  Needs nothing in the source DB, and no `pg_logical_emit_message` → no etl fork needed.
  `pg_logical_emit_message` support upstream remains a nice-to-have, not a dependency.
- **Schema tracking:** out of scope for now. When needed, derive it from pgoutput RELATION messages (built in).
  etl's source migrations (`etl` schema + DDL event trigger) stay **disabled**.

### Internal transport v0.1: the system's own database (`log-sql`)
One `LogStore` implementation over SQL, two dialects:
- `--roles=all` single container → **SQLite** (WAL mode) as both config store and log.
- Scaled deployment (role split, N workers) → **Postgres** as both config store and log. Infra = walle + one
  Postgres (same as Sequin minus Redis, but workers scale out).
- JetStream / Kafka adapters: later, behind the same trait, only when someone needs >1 Postgres can carry.

Postgres log design:
- `log_segments` table, append-only, natively partitioned by time (daily/hourly) → retention = `DROP PARTITION`
  (no DELETE, no vacuum churn).
- One row = one *batch* of envelopes for one log partition (compressed bytes: zstd + our binary format), so a
  single INSERT carries 100s–1000s of changes. Throughput comes from batching, not row count.
- Gap-free ordered offsets per log partition: in the same txn, `UPDATE log_heads SET next = next + 1 WHERE
  partition = $1 RETURNING next` (row lock serializes writers per partition — reader and backfillers can share
  partitions safely).
- Reader commits the batch, then reports it `Durable` to etl → LSN ack.
- Workers: lease log partitions (lease table + epoch fencing), store committed offsets in `consumer_offsets`,
  wake on `LISTEN/NOTIFY` (channel per partition group) with a polling fallback.
- DLQ = its own table, same shape.
- Caveat to document: putting walle's DB in the *same cluster* as the source means log writes are decoded by
  the walsender too (cluster-wide WAL) → roughly doubles WAL to decode. Fine for small setups; use a separate
  instance for heavy ones.
- SQLite variant: same schema minus partitioning (retention = batched DELETE by offset + incremental vacuum),
  in-process notify instead of LISTEN/NOTIFY.
- Benchmark harness (`bench/`) lands with the spike so we know the Postgres ceiling early.

## Scaffold notes (2026-11-22, branch feat/scaffold)
Built: `walle-core` (envelope, `LogStore`, `Sink` + registry, `Emitter`/`LogEmitter`, `Source`), `walle-testkit`
(in-memory log, log + sink conformance suites), `walle-sink-stdout`, `walle` binary (`--roles`).
Decisions made during build/review:
- **Group key** = canonical versioned binary encoding of (source_id, namespace, table, typed PK values)
  — not JSON. Golden-tested; changing it reshuffles every key → bump the version byte instead.
- **Fencing** is per *writer identity* (`"reader:<src>"`, `"backfill:<id>"`), across all partitions; lease
  grantor must issue strictly increasing epochs.
- **Sink ordering contract:** after a retryable failure, later same-group messages in the batch are not delivered.
- Log conformance suite takes async factories (SQL backends connect/migrate per store).

Open items for the spike plan (from the final review):
- `LogStore` needs `end(partition)` (high watermark), earliest retained offset, and a wakeup hook (LISTEN/NOTIFY).
- Decide `Emitter` concurrency: one in-flight emit per emitter vs. pipelined (affects per-key order on SQL).
- Consumer offset commits: add a consumer lease/epoch or compare-and-set (stale worker can move offsets back).
- `Value` gaps before the PG reader lands: time, timetz, interval, timestamptz vs timestamp, PG ±infinity.
- Sink input type for transformed output (payload + original idempotency_key + group key).
- Compute the partition once at the reader instead of allocating `group_key()` per hop.

## Bench v0 (2026-11-22, Apple M2 Pro 10 cores, 32 GB, macOS 15.7.2, Docker Desktop 29.9.3 with 10 CPUs / 7.6 GB)
Postgres 17 in two containers (source, system DB), receiver and walle in one release process on the same
host, 1,000,000 rows into one table (~100 byte payload), 8 writers, 1000 rows/txn, 16 log partitions, memory
backpressure off. Run command:
`cargo run -p walle-bench --release -- --rows 1000000 --writers 8 --batch 1000 --partitions 16 [--rate 50000]`
(`bench/README.md` explains the metrics and caveats). Docker Desktop runs containers in a VM on a Mac, so absolute
numbers differ on native Linux.

| metric | target | actual: paced 50k rows/s | actual: unpaced burst |
|---|---|---|---|
| rows/s into the log | >= 50,000 | 49,899 (input held at 50,000) | 122,832 |
| rows/s delivered | (not targeted) | 49,814 | 120,675 |
| commit->deliver p50 / p95 / p99 / max | p99 <= 150 ms | 114 / 179 / **325** / 446 ms | 3,740 / 6,582 / 6,881 / 6,918 ms |
| peak slot lag | <= 1 s | 4.9 MiB = 0.42 s at 11.6 MiB/s WAL | 209 MiB = 1.20 s at 174 MiB/s WAL |

Other runs: `--copy` unpaced 1M rows: 123,222 rows/s into the log, 122,496 delivered; `--rate 100000`: 99,138 into
the log, 98,244 delivered, p99 377 ms, lag 0.36 s.

Reading: the log ceiling on this machine is ~120k changes/s, 2.4x the target, and slot lag stays under 1 s while
input is paced (the unpaced burst, which writes at 700k+ rows/s, reaches 1.2 s). The burst latency is queueing, not
a steady-state figure. The target miss is **p99 commit->deliver at the sustained 50k rows/s: 325 ms vs 150 ms
(2.2x)**; p50 is already 114 ms.

Open items (suspects, not profiled and not optimized here; measure before acting):
1. Latency floor: p50 is ~114 ms at 50k rows/s even with 100-row transactions (`--batch 100`, 500k rows paced at
   50k/s: p50 115 / p95 246 / p99 342 ms), so transaction size is not the cause. Candidates: the etl batch fill
   window (`DEFAULT_BATCH_MAX_FILL_MS` = 50) and the worker's notify/poll hop.
2. PgLog serializes one writer's appends across partitions via the `writer_epochs` row lock.
3. `pg_notify` takes a database-wide commit lock, so all non-empty appends commit serially.
4. PgLog pool is the sqlx default of 10 connections.
5. The etl destination emits inline in `write_events`, so receiving the next WAL batch waits on the log append.
6. The log payload is JSON (CPU on encode, decode in the worker and the webhook body, plus WAL size on the system DB).

## Spike known limitations (2026-11-23)

Full list with details: README, "Known limitations (spike)".
- walle must run under a restart policy; it exits non-zero on fatal errors.
- DDL on a published table makes walle exit; the restart re-reads every table's schema and resumes
  (drop/rename of a column can fail again while pre-DDL changes are unacknowledged).
- No initial snapshot of existing rows.
- Changes to a table added to the publication are lost until walle restarts.
- TRUNCATE is not ordered with row changes of its table in other partitions.
- A primary-key-changing UPDATE carries the new key only.
- Webhook rows are positional (no column names yet).
- A publication including schemas `walle`/`etl` is refused at start.

## Failure handling & delivery guarantees (decided 2026-11-23, plan 3a)
Informed by reading Sequin's source (v0.14.x): per-group head-of-line blocking, 1 s→10 min backoff, infinite
retries by default; `max_retry_count` deletes messages (only a 1,000-entry Redis tail remains — no real DLQ);
memory cap → pause replication (WAL grows); operator skip/redeliver only in the console; idempotency key in
payload, used natively only by SQS/SNS FIFO.

walle design:
- **Per-key parking (delivery side, per pipeline):** a failed message and every later message of the same group
  key are parked in a `ParkingStore` (new core trait; Postgres impl in log-sql, in-memory in testkit, own
  conformance suite); the worker commits past them so other keys and the log keep flowing. Not part of
  `LogStore`/`LogEmitter` (ingest side).
- Parked rows are `retrying` (durable retry queue, redelivered per key in order with jittered exponential backoff)
  or `dead` (the DLQ, kept with its error until an operator acts).
- `on_failure.exhausted`: `block` (default — key stays parked behind its dead head) | `skip` (dead, key moves on).
- `on_failure.limits` {max_messages, max_bytes, max_age (dead only)} + `discard` (NATS semantics):
  `block` (default — stop accepting new parked entries and stop advancing: backpressure) | `old` (purge oldest
  entries; every purge counted, logged, and tombstoned: key, offset, reason, no payload).
- Operator: `walle dlq list|retry|skip|discard` against the system DB now; same ops in the API later.
- **No replayed duplicates in the log:** each log partition remembers the last source position appended per writer;
  re-emitted changes at or below it are skipped. Duplicates then only come from the sink hop (idempotency_key).
- **Delivery guarantees declared by sinks:** `SinkFactory::capabilities() -> SinkCapabilities { guarantees,
  per_message_outcome }`; pipeline `sink.delivery: at_most_once | at_least_once (default) | exactly_once`,
  validated at config load. Worker protocol: at_most_once = commit then deliver, no retry/parking;
  at_least_once = deliver then commit, park on failure; exactly_once = needs a `TransactionalSink` that writes
  batch + offsets atomically and reports its committed offset on start (Kafka txn, Postgres sink) — defined
  later; rejected by validation until such a sink exists.
