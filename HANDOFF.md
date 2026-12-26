> This is walle's design log, written while building it: decisions, measurements and handoff
> notes between work sessions, kept as history. User documentation is at
> https://walle-io.github.io/walle/.

# Handoff: walle — open-source Sequin replacement (Rust CDC platform)

You are continuing a design conversation from a chat session. Nothing has been coded yet —
this repo (github.com/walle-io/walle, private) is empty apart from this file.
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
The version labels below are roadmap milestones, not release numbers: every release is `0.1.0-alpha.N`
(tags `v0.1.0-alpha.N`) until the owner decides otherwise, whichever milestones it contains (owner, 2026-11-28).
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

## Bench v1 — stage breakdown (2026-11-24)
Machine: Apple M2 Pro 10 cores, 32 GB, macOS 15.7.2, Docker Desktop 29.9.3 with 10 CPUs / 7.6 GB; same two-container
Postgres 17 setup as Bench v0. Commands (`--stages` records walle's own histograms through an in-memory capture and
prints them next to the receiver's):
`cargo run -p walle-bench --release -- --rows 1000000 --writers 8 --batch 1000 --partitions 16 --rate 50000 --stages`
and `--rows 500000 --batch 100` otherwise identical. Both runs held the 50k rows/s input (50,044 and 49,995 rows/s) and
delivered every row. Caveats: the machine was not idle (load average ~6 before the runs; Cursor, a Spotlight/storage
indexer and six unrelated Docker containers were running), the capture adds some recording overhead, and these are
single runs, so the differences from Bench v0 (p50 114 -> 139 ms, p99 325 -> 230 ms) are not a regression or an
improvement claim. Stage percentiles are bucket-interpolated (bounds 1, 2.5, 5, 10, 25, 50, 75, 100, 150, 200, 300, 500,
750 ms, 1, 2.5, 5, 10, 30 s), so they are good to the bucket width (up to 100 ms above 200 ms); the receiver-side
row is exact (hdrhistogram). All `latency` stages are measured from the source commit time (`txn.commit_ts`), the
`duration` stages time one operation; `n` for `duration` stages counts operations (batches, appends, deliver calls),
for `latency` stages changes.

Run A: 1,000,000 rows, 1000 rows/txn (rows/s into the log 49,748, delivered 49,669, peak slot lag 2.8 MiB = 0.24 s):

| stage (ms) | p50 | p95 | p99 | n |
|---|---|---|---|---|
| walle.source.receive.latency (commit -> reader has the batch) | 80.2 | 145.0 | 169.1 | 1,000,000 |
| walle.source.batch.duration (destination handles one etl batch, emit inline) | 82.6 | 99.4 | 135.1 | 149 |
| walle.log.append.duration (one partition append) | 33.1 | 73.6 | 94.7 | 2,384 |
| walle.worker.read.latency (commit -> worker reads it from the log) | 138.8 | 228.6 | 285.7 | 1,000,000 |
| walle.delivery.duration (one webhook call) | 0.6 | 1.9 | 2.4 | 2,481 |
| walle.delivery.latency (commit -> delivered) | 139.7 | 231.5 | 286.3 | 1,000,000 |
| receiver commit -> deliver (exact) | 138.8 | 207.7 | 230.1 | 1,000,000 |

Run B: 500,000 rows, 100 rows/txn (into the log 49,396/s, delivered 49,255/s, peak slot lag 2.8 MiB = 0.24 s):

| stage (ms) | p50 | p95 | p99 | n |
|---|---|---|---|---|
| walle.source.receive.latency | 76.7 | 144.7 | 168.7 | 500,000 |
| walle.source.batch.duration | 88.3 | 124.3 | 144.9 | 72 |
| walle.log.append.duration | 35.0 | 85.1 | 97.4 | 1,152 |
| walle.worker.read.latency | 140.3 | 247.7 | 289.5 | 500,000 |
| walle.delivery.duration | 0.6 | 2.0 | 2.4 | 1,204 |
| walle.delivery.latency | 141.1 | 249.8 | 290.0 | 500,000 |
| receiver commit -> deliver (exact) | 141.1 | 212.0 | 232.4 | 500,000 |

Where the ~140 ms p50 goes (latency stages are cumulative from commit, so read them as steps; the steps below are
differences of two p50s, not the p50 of a difference, and each p50 is only good to its bucket width: 25 ms at ~80 ms,
50 ms at ~140 ms, so a difference is good to tens of ms):
- commit -> reader has the batch (`source.receive.latency` p50): 80.2 ms (A) / 76.7 ms (B), ~57% / ~55% of the end-to-end
  p50.
- reader has the batch -> worker read (`worker.read.latency` minus `source.receive.latency`): 58.6 ms (A) / 63.6 ms (B),
  ~43% / ~45%.
- worker read -> delivered: not resolvable from the latency histograms (their difference, ~1 ms, is below the bucket
  width and is an interpolation artefact); the per-call `delivery.duration` is the real figure, 0.6 ms p50 / 2.4 ms p99.

Bench v0 suspects, ranked by what the measurements can support (all percentages approximate, from p50 x count rather
than means):
1. **Pre-log block: etl fill window + WAL decode + waiting behind the inline emit (suspects 1 first half and 5), not
   separable with the current instruments.** `source.receive.latency` is ~80 / 77 ms p50 and the same at 100-row and
   1000-row transactions. The destination emits inline, so a batch that arrives while the previous `write_events` is still
   running waits for it, and that wait is inside this number. The fill window's own share (50 ms is only its upper
   bound) is unmeasured. The inline emit itself is measured by `source.batch.duration`: p50 82.6 / 88.3 ms, p99 135 / 145 ms,
   149 / 72 batches in 20.1 / 10.2 s, so the destination is busy roughly 61% / 62% of the time (149 x 82.6 ms / 20.1 s;
   72 x 88.3 ms / 10.2 s), which makes queueing behind it plausible. Needed: a stage for etl batch-ready -> destination
   entered.
2. **Log append cost** (suspects 2, 3, 4: `writer_epochs` lock, `pg_notify` commit lock, pool of 10).
   `log.append.duration` p50 33.1 / 35.0 ms, p99 94.7 / 97.4 ms, 2,384 / 1,152 appends = 16 per batch (one per partition).
   16 x 33 ms = ~530 ms of append time per batch against an 83 ms `batch.duration`, so the appends overlap (at least
   ~6 on average); they are not run one after another. Consequences: one append (33 ms p50) is at most ~40% of
   `batch.duration`, and that share is only valid because of the overlap. The data cannot show whether the locks hurt:
   the overlap means the `writer_epochs` row lock and the `pg_notify` commit lock are not serialising this
   writer's appends end to end (that would take at least 16 x their hold time, and the batch is far shorter than 16 x
   33 ms), but either lock could still be what makes each append take 33 ms, as could pool acquire (16 appends on a pool of
   10). `append.duration` includes any lock or pool wait, so the three cannot be told apart without separate probes.
3. **Worker notify/poll hop** (suspect 1, second half): not isolated. 59-64 ms is the whole reader-to-worker step and
   contains the emit and appends above; there is no append-commit -> worker-read stage, so the hop's own share is
   unknown (anywhere from ~0 up to that step minus the emit time).
4. **JSON log payload** (suspect 6): not isolated. Encode cost is inside `batch.duration` and decode inside the
   worker step; neither is split out, and nothing here attributes any part of `batch.duration` to encoding.
5. **Delivery / webhook sink**: measured and negligible (`delivery.duration` 0.6 ms p50, 2.4 ms p99), so it is not a
   target.

Reading: at 50k rows/s the commit -> deliver p99 is 230 / 232 ms exact (286 / 290 ms bucket-interpolated). The measured
time sits before the log write completes: roughly 57% before the reader has the batch and ~43% between that and the
worker read, while delivery is negligible. Within that, the data supports only these statements: the destination's
inline emit is busy ~60% of the time, one partition append takes ~33 ms p50, and the appends of a batch overlap. It
does not separate the fill window, WAL decode, queueing behind the emit, the log locks, the notify/poll hop or JSON
cost. Plan 3c should add the missing probes (etl batch-ready -> destination entered, append commit -> worker read,
lock/pool waits) before choosing between them.

## Bench v2 (2026-11-25) — latency pass
Plan 3c, Task 3: measured baseline and ranking of the latency candidates. Measurement only, no product code changed
(branch at 33440f0: Task 1 probes, Task 2 knobs). Raw outputs: `.superpowers/sdd/2026-11-25-latency/bench/t3-*.txt`.

### Baseline
Machine: Apple M2 Pro, 10 cores, 32 GB, macOS 15.7.2, Docker Desktop 29.9.3 with 10 CPUs / 7.6 GB; Postgres 17 in two
containers (source, system DB), receiver and walle in one release process. Command (every run, plus the knob flags named):
`cargo run -q -p walle-bench --release -- --rows 1000000 --writers 8 --batch 1000 --partitions 16 --rate 50000 --stages --repeat 3`.
Every number below is the median over the 3 repeats of that run's per-repeat figure, with min-max of the 3 in brackets
(a median of three p99s, not a pooled p99).

The machine was not idle and this is the main caveat of the whole section. Six unrelated Docker containers (TimescaleDB,
RabbitMQ, Redis) were up for the whole session; macOS Storage/Spotlight indexers, Chrome and Cursor were running; swap was
2.7 of 3 GB in use. During the session other tool sessions on the same Mac ran heavy `cargo`/`clang` builds: two runs
(pools 32/40, first attempt; `--sampler 1s`, first three attempts) collapsed under a 1-minute load of 30-280 and were thrown
away (kept as `*-CONTAMINATED*.txt`), then rerun in a quieter window. The "load average" the bench prints before repeats 2
and 3 largely contains the previous repeat's own work, so the ~8-10 below is mostly the bench itself; only the first
repeat's figure of the first run is an outside baseline (session start, `t3-env.txt`: 4.89 / 6.96 / 8.37 for 1 / 5 / 15 min).
The six unrelated containers belong to other sessions; I did not try to stop them and left them running. Load before each repeat (1m):

| run | repeat 1 / 2 / 3 |
|---|---|
| (a) pools 10/10, fill 50 | 4.58 / 5.40 / 5.95 |
| (b) pools 20/24, fill 50 (defaults) | 7.71 / 8.53 / 9.40 |
| fill 20 | 9.08 / 8.84 / 8.78 |
| fill 10 | 8.20 / 9.55 / 9.23 |
| fill 5 | 9.35 / 9.89 / 9.88 |
| pools 32/40 | 24.99 / 20.00 / 16.39 (elevated: tail of an external build; indicative only) |
| `--sampler 1s` | 9.02 / 8.68 / 8.47 |

Baselines: (a) `--reader-pool 10 --worker-pool 10` reproduces `main`'s single pool of 10 as closely as two pools can;
(b) the Task 2 defaults (fill 50, pools 20/24). Both held the 50k rows/s input (about 50,040 rows/s) and delivered every
row; (a) into the log 49,806 rows/s [49,636-49,824], delivered 49,688 [49,526-49,692], peak slot lag 0.5 s [0.4-0.5];
(b) into the log 49,875 [49,777-49,963], delivered 49,672 [49,509-49,692], peak slot lag 0.6 s [0.4-0.9].
Receiver (exact), ms:

| | p50 | p95 | p99 |
|---|---|---|---|
| (a) 10/10 | 174.3 [152.1-179.8] | 296.7 [271.4-373.8] | 381.2 [374.5-525.3] |
| (b) 20/24 | 182.0 [174.2-207.2] | 452.9 [335.4-579.6] | 571.4 [423.4-812.0] |

(a) and (b) are not distinguishable: the p50 and p99 ranges overlap. The larger pools did not improve latency (see
Ranking, "pool"); (b)'s p99 is noisy (423-812 ms across three repeats of the same configuration), so a p99 difference under
~400 ms between single runs of anything in this section is not a finding.

Stage and probe lines (ms, bucket-interpolated, so good to the bucket width: 1-25 ms steps up to 100 ms, then 25-250 ms;
the bounds are listed in `bench/README.md`). `n` per run is about 1.0 M changes for latency lines, 1,552-2,032 appends and
97-127 batches (across the (a) and (b) repeats), ~4,800 worker ticks. **1 ms floor:** the first histogram bound is 1 ms, so any
value below 1 ms is interpolated to ~0.5 ms (p50) / ~1.0 ms (p95, p99) whatever its true size. `encode`, `head`, `notify`,
`commit`, `expire`, `resolve` and `park` are pinned at that floor; the figures in those rows are upper bounds, and any sum made from
them below is an upper bound too:

| line (ms) | (a) 10/10 p50 | (a) p99 | (b) 20/24 p50 | (b) p99 |
|---|---|---|---|---|
| source.receive.latency | 102.6 [91.2-107.3] | 274.5 [261.1-390.4] | 109.8 [101.2-118.5] | 399.6 [286.6-679.6] |
| source.batch.duration | 116.4 [96.0-117.8] | 244.0 [236.5-372.7] | 120.0 [114.4-132.8] | 298.2 [297.0-380.6] |
| log.append.duration | 56.8 [47.9-57.1] | 173.6 [138.9-259.1] | 60.8 [56.6-64.3] | 219.4 [217.9-329.5] |
| worker.read.latency | 173.4 [151.4-179.5] | 392.0 [383.0-554.6] | 181.9 [173.2-205.4] | 662.6 [441.6-855.8] |
| delivery.duration | 0.6 [0.6-0.6] | 2.4 [2.4-2.4] | 0.6 [0.6-0.6] | 2.4 [2.4-2.5] |
| delivery.latency | 174.3 [152.5-180.6] | 392.1 [383.9-557.3] | 183.0 [174.1-206.8] | 663.2 [442.5-857.2] |
| append.phase{acquire} | 2.0 [1.8-2.0] | 58.8 [47.4-69.3] | 1.7 [1.7-1.8] | 19.1 [15.6-23.4] |
| append.phase{fence} | 35.9 [30.6-36.4] | 146.6 [119.9-193.9] | 51.7 [48.4-54.3] | 199.2 [194.0-303.0] |
| append.phase{head} | 0.7 [0.6-0.7] | 5.4 [4.6-6.6] | 0.7 [0.7-0.8] | 6.2 [5.9-8.1] |
| append.phase{encode} | 0.5 [0.5-0.5] | 2.2 [1.1-2.3] | 0.5 [0.5-0.6] | 2.4 [2.1-2.4] |
| append.phase{write} | 3.1 [2.2-3.1] | 8.5 [7.1-11.1] | 3.2 [2.9-3.5] | 9.8 [9.7-14.3] |
| append.phase{notify} | 0.6 [0.6-0.6] | 3.5 [2.7-4.1] | 0.6 [0.6-0.6] | 4.3 [4.2-4.4] |
| append.phase{commit} | 0.9 [0.9-1.0] | 6.8 [4.9-7.2] | 1.0 [1.0-1.2] | 9.2 [6.8-15.3] |
| log.visible.latency | 12.1 [4.8-12.3] | 37.0 [21.4-46.6] | 12.6 [11.3-13.9] | 68.3 [41.5-79.4] |
| source.batch.fill (newest - oldest commit_ts in a batch) | 160.3 [136.4-161.8] | 294.0 [278.8-397.7] | 162.8 [152.7-175.5] | 396.5 [344.0-467.7] |
| worker.phase{expire} | 0.5 [0.5-0.5] | 1.0 [1.0-1.0] | 0.5 [0.5-0.5] | 1.0 [1.0-1.0] |
| worker.phase{retry} | 0.7 [0.7-0.7] | 5.0 [4.4-6.1] | 0.8 [0.7-0.9] | 5.7 [5.0-7.3] |
| worker.phase{read} | 2.1 [1.7-2.1] | 7.6 [6.8-9.5] | 2.2 [2.0-2.5] | 11.4 [9.0-13.2] |
| worker.phase{blocked} | 0.7 [0.7-0.7] | 6.5 [4.7-6.6] | 0.8 [0.7-0.9] | 6.8 [6.2-8.1] |
| worker.phase{resolve} | 0.5 [0.5-0.5] | 1.0 [1.0-1.0] | 0.5 [0.5-0.5] | 1.0 [1.0-1.0] |
| worker.phase{deliver} | 0.7 [0.6-0.7] | 2.4 [2.4-2.4] | 0.7 [0.6-0.7] | 2.5 [2.4-2.5] |
| worker.phase{park} | no samples (nothing parked) | | no samples | |
| worker.phase{commit} | 1.4 [1.0-1.4] | 10.2 [5.7-15.5] | 1.4 [1.4-1.7] | 13.7 [11.9-18.2] |
| worker.phase{wait} (idle wait, not latency) | 157.5 [142.9-158.3] | 383.7 [334.2-505.6] | 160.8 [156.5-169.0] | 469.4 [386.1-505.0] |
| receiver commit -> deliver (exact) | 174.3 [152.1-179.8] | 381.2 [374.5-525.3] | 182.0 [174.2-207.2] | 571.4 [423.4-812.0] |

Sweeps of the existing knobs (pools 20/24 unless named; receiver in ms, exact; the fill 50 row is baseline (b)):

| run | into the log rows/s | delivered rows/s | peak lag | receiver p50 | receiver p99 | batch.duration p50 / p99 | append fence p50 |
|---|---|---|---|---|---|---|---|
| fill 50 (b) | 49,875 | 49,672 | 0.6 s | 182.0 [174.2-207.2] | 571.4 [423.4-812.0] | 120.0 / 298.2 | 51.7 |
| fill 20 | 49,928 [49,908-49,940] | 49,751 | 0.4 s | 127.3 [118.1-131.5] | 326.9 [277.2-332.5] | 91.1 / 183.3 | 39.6 |
| fill 10 | 49,892 [49,790-49,961] | 49,746 | 0.3 s [0.3-0.8] | 135.7 [101.2-151.8] | 289.0 [219.6-861.2] | 84.8 / 153.0 | 36.9 |
| fill 5 | 44,953 [40,886-46,879] | 44,855 | 2.5 s [1.4-4.3] | 1716 [827-2251] | 2480 [1414-4514] | 56.9 / 184.6 | 24.4 |
| pools 10/10, fill 50 (a) | 49,806 | 49,688 | 0.5 s | 174.3 [152.1-179.8] | 381.2 [374.5-525.3] | 116.4 / 244.0 | 35.9 |
| pools 32/40, fill 50 (load 16-25) | 49,630 [45,553-49,637] | 49,314 | 0.6 s [0.4-1.2] | 189.2 [188.3-205.7] | 476.2 [337.9-1768.4] | 120.5 / 350.5 | 52.4 |
| `--sampler 1s`, fill 50 | 49,672 [49,535-49,701] | 49,280 | 0.5 s [0.5-0.6] | 178.3 [172.2-183.4] | 434.9 [428.8-577.5] | 112.5 / 341.5 | 47.1 |

Reading the sweeps, in terms the spreads support:
- Fill window: 20 and 10 ms beat 50 ms on p50 (118-132 and 101-152 vs 174-207 ms, ranges do not overlap) and, for fill 20,
  on p99 (277-333 vs 423-812 ms, no overlap). Fill 10's p99 range (220-861) overlaps (b)'s, so its p99 gain is not
  established. Into-log throughput holds at ~49.9k rows/s down to fill 10.
  **Fill 5 is not sustainable on this machine**: into the log 45.0k [40.9k-46.9k] rows/s against a 50k input, the queue
  grows and the receiver p50 is 1.7 s. A smaller window makes more and smaller appends (5,168 appends per run at fill 5
  against 1,712 at fill 50), `batch.duration` is 57 ms at fill 5 against 120 ms at fill 50 with a batch carrying a tenth of the rows, i.e. about 2x
  less time for 10x fewer rows, so the cost does not scale with rows. The data cannot separate a per-batch from a per-append
  cost (batches and appends both rose ~3x), so the cap is per batch or per append, not per row.
- Pools: 10/10, 20/24 and 32/40 give overlapping receiver p50 (174 / 182 / 189 ms) and p99 (381 / 571 / 476 ms) ranges, so
  no pool size is measurably better (the 32/40 run is load-affected and only indicative). What the pool does change is the
  append `acquire` p99: 58.8 ms (10 conns), 19.1 (20), 10.4 (32); the `fence` p50 grows 35.9 -> 51.7 -> 52.4 ms over the same
  runs, while `append.duration` p99 does not fall (173.6 -> 219.4 -> 229.8). The wait moved from the pool to the fence.
- Sampler: see Ranking, T8.

### Ranking
How to read the shares: every probe is a bucket-interpolated percentile, so a difference of two of them is only good to the
bucket width (25 ms around 100 ms, 50 ms around 150-200 ms, up to 250 ms above 300 ms). Percentiles of different
quantities do not add (a sum of p99s overstates the p99 of the sum); where I add them I say it is an upper bound. "Share"
means the part of the receiver p50/p99 that the candidate's own probe measures, or that a stated model attributes to it;
anything model-derived is marked. The T4 and T5 shares overlap and must not be summed: both derive from
`batch.duration`, and T5 shrinks the stall that T4's share is computed from.

Confirmed or rejected hypotheses from the plan's pre-plan check:
1. **Inline emit blocks intake: confirmed.** `source.batch.fill` is the span of commit times inside one batch, i.e. the
   length of one intake cycle. Across the fill sweep it equals window + `batch.duration` of the previous emit:
   fill 5: 60.1 vs 5 + 56.9 = 61.9 ms; fill 10: 91.7 vs 10 + 84.8 = 94.8; fill 20: 97.7 vs 20 + 91.1 = 111.1;
   fill 50 (b): 162.8 vs 50 + 120.0 = 170.0 (all p50). The window is only 8-30% of the cycle; the rest is the time the apply
   loop spends inside `write_events`. The planned diagnostic with `--fill-ms 5` is confounded: that run is saturated (into
   the log 45k rows/s, receiver p50 1.7 s, so `receive.latency` there is queueing, not the window). At fill 10 and 20, which
   are sustained, `receive.latency` p50 is 79.7 [58.4-94.1] and 70.8 [69.2-72.7] ms against windows of 10 and 20 ms, 4-8x the
   window, while `batch.duration` p50 is 84.8 and 91.1 ms: the stall, not the window, is what the p50 is made of.
2. **`writer_epochs` row lock serialises the 16 appends of a batch: supported, not proven.** `append.phase{fence}` is the
   largest phase by far: p50 35.9 (a) / 51.7 (b) ms of an append p50 of 56.8 / 60.8 (63% / 85%); p99 146.6 / 199.2 of
   173.6 / 219.4 (84% / 91%); every other phase except `acquire` is 0.5-3.2 ms at p50. Arithmetic check (medians of
   phases, with four of the five phases pinned at the 1 ms floor, so this is an upper bound and the result is "not
   contradicted", not confirmed): the work inside the transaction after the fence (head + encode + write + notify +
   commit) is at most 5.8 ms (a) / 6.0 ms (b) at p50; 16 of them back to back are at most 93 / 96 ms, against a `batch.duration` p50 of
   116 / 120 ms, and a queue of 16 behind a lock held at most ~6 ms makes a mean wait of at most ~45 ms, against a fence p50 of
   36-52 ms. Likewise at fill 10 and 20 (fence 36.9 / 39.6 ms; 16 x 5.8 = at most 93 vs `batch.duration` 84.8 / 91.1), where
   the bound is already below the measured duration's lower end, so the fit is not contradicted but loose.
   The fence statement itself is a single-row update that the other phases (head, 0.7 ms) show cannot take tens of ms, so
   the time is wait. Not proven: there is no probe that separates a lock wait from a slow statement. Pool size grew the
   fence (35.9 -> 51.7 ms from 10 to 20 connections) while shrinking the pool wait, which fits a lock queue that more
   concurrent appends make longer. Caveat: the fence p50 ranges do not overlap ((a) 30.6-36.4 vs (b) 48.4-54.3 ms), but the runs were
   not interleaved and (a) ran first at lower load (4.6-6.0 vs 7.7-9.4), so part of this may be a load or run-order effect.
3. **`pg_notify` commit lock: not supported.** `phase{notify}` p50 0.6 ms, p99 3.5 / 4.3 ms; `phase{commit}` p50 0.9 / 1.0 ms,
   p99 6.8 / 9.2 ms (it includes the notify lock and the WAL flush). A commit that already takes ~1 ms at p50 leaves no room
   for a notable lock wait. No fsync-only baseline commit was measured (that needs a code change), so this rests on the
   absolute figure. Note that at the moment the appends commit one at a time because of 2, so a commit lock could not queue;
   it may show once 2 is fixed.
4. **Pool waits: real but absorbed.** `phase{acquire}` p50 1.7-2.0 ms, p99 58.8 ms at 10 connections, 19.1 at 20, 10.4 at 32.
   The receiver did not improve (see the sweeps), so the pool is not the limiter once the fence is in the path.

| rank | candidate (task) | probe | measured share | decision |
|---|---|---|---|---|
| 1 | `writer_epochs` lock (T5) | `append.phase{fence}`; non-fence phases x16 vs `batch.duration` | fence p50 36-52 ms, p99 147-199 ms = 63-85% of an append p50, 84-91% of its p99; ~80-100% of `batch.duration` (p50 116-120, p99 244-298) is the serialised chain. Receiver step "reader has the batch -> worker read" (`worker.read.latency` - `receive.latency`) is 70.8 ms (a) / 72.1 ms (b) at p50 (+-25 ms), and 117 ms (a) / 263 ms (b, noisy) at p99. Removing the queue would leave about one append's non-fence work (p50 ~6 ms, sum of p99s <= ~26 ms, upper bound), so up to ~90-100 ms of the chain at p50 and ~200 ms at p99. Upper-end estimate, not a measurement | **keep** |
| 2 | inline-emit stall (T4) | `batch.fill` vs window + `batch.duration`; `receive.latency` | stall = `batch.duration` is 70% of the intake cycle at fill 50 (120 of 170 ms) and 89% at fill 10. Model (an event waits half a cycle at p50, a whole one at p99; `receive.latency` p99 399.6 ms matches `batch.fill` p99 396.5 ms): D/2 ~ 45-60 ms of `receive.latency` p50 (102.6-109.8 ms), and up to `batch.duration` p99 ~244-298 ms of its p99 (274.5-399.6 ms). Model-derived | **keep** |
| 3 | notify -> worker hop (T6) | `log.visible.latency`; `phase{notify}`, `phase{commit}` | hop p50 12.1 / 12.6 ms (3.8 at fill 10 and 20), p99 37.0 / 68.3 ms (14.4-19.1 at fill 10 and 20), ~7% of receiver p50 and ~10-12% of its p99 at fill 50. The `pg_notify` statement itself: notify p50 0.6, p99 3.5-4.3 ms; commit p50 0.9-1.0, p99 6.8-9.2 ms, per append and serialised by 2 anyway, so under 2 ms at p50, <= ~14 ms as a sum of p99s (upper bound) | **keep**: scope is the hop (p99 > 2 ms), and the notify lock is expected to matter once T5 lets commits overlap; the data does not show it today |
| 4 | per-key parking probes (T7) | `worker.phase{expire,retry,blocked,resolve}`; `delivery.latency` - `worker.read.latency` | direct on-path figure: `delivery.latency` - `worker.read.latency` at p99 is 0.1 ms (a) / 0.6 ms (b) (raw, below the bucket width), **which is below the 2 ms keep threshold** (p50 difference 0.9-1.1 ms). The probe phases sum to at most 2.4 (a) / 2.6 ms (b) at p50 per tick (expire and resolve at the 1 ms floor, so an upper bound); p99 sums <= 13.5 / 14.5 ms (upper bound, they do not add). About 4,800 ticks per 20 s run each issue 4 extra DB round trips (DB load, not measured latency) | **keep, re-gated after T6**: T7 re-gated after T6 — its second half (one-statement read, `wait_for` without a head query) acts on the visible-latency hop T6 changes; after T6, re-measure worker phases and `visible.latency` and skip T7 if the remaining query share of the hop is < 2 ms p99 |
| 5 | JSON payload (T9) | `append.phase{encode}`; `worker.phase{read}` | encode p50 0.5, p99 2.2-2.4 ms per append; it runs after the fence, i.e. inside the serialised chain, so at most 16 x 0.5 = ~8 ms per batch at p50 (upper bound, encode is at the 1 ms floor; <= 7% of `batch.duration`). Worker decode is inside `phase{read}` (p50 2.1-2.2, p99 7.6-11.4 ms, SQL fetch and decode together) and cannot be split out. The < 5 ms-per-batch gate cannot be shown to hold (the upper bound of encode p99 + read p99 is ~14 ms; the serialised p50 is at most ~8 ms) | **keep, gate to be re-checked**: after T5 the encode cost per batch falls from at most ~8 ms serialised to <= 2.4 ms p99 in parallel, so T9 should re-read `encode` and `read` from the post-T6/T7 run before starting and skip itself if encode p99 + decode share is < 5 ms |
| 6 | sampler query load (T8) | `--sampler 1s` vs none | not detectable: receiver p50 178.3 [172.2-183.4] vs 182.0 [174.2-207.2] ms, p99 434.9 [428.8-577.5] vs 571.4 [423.4-812.0] ms, into the log 49,672 vs 49,875 rows/s, fence p50 47.1 vs 51.7 ms, append/worker phases unchanged within their spreads. Differences of medians are within the run-to-run spread (p50 33 ms, p99 ~390 ms) and have the wrong sign for a cost. The sampler does 16 x 2 point reads, one parked-stats query and one slot query per second (~35 queries/s, well under 1% of one connection's time). The experiment cannot resolve 2 ms; the rule's < 2 ms threshold is met on the query-rate argument and on "no effect visible", not on a measured 2 ms bound | **drop T8**, ruling: measured effect < the 33 ms p50 / ~390 ms p99 noise floor, no per-phase shift, ~35 small queries/s. Into the log and delivered were ~0.4% lower than (b) (49,672 vs 49,875; 49,280 vs 49,672), but the source insert rate also fell (49,992 vs 50,042 rows/s), so it is probably not walle-caused. Tasks 4, 5, 6, 7, 9 keep their order |

Pool (T2 knob, not a plan task): no measurable gain from 10/10 to 20/24 to 32/40 on the receiver; `acquire` p99 falls
58.8 -> 19.1 -> 10.4 ms but the fence absorbs it. Fill window (T2 knob): 10-20 ms measured better than 50 ms and 5 ms
unsustainable at this load; Task 10 sets the default from the post-T4..T7 numbers, since the pipelined emit changes the
stall that drives this.

Can p99 reach <= 150 ms? **Not shown by this data.** Best measured configurations (no code change) are fill 20: p99 326.9
[277.2-332.5] ms and fill 10: 289.0 [219.6-861.2] ms; the baselines are 381-571 ms. The largest identified pieces are the
stall and the serialised chain, both visible as `batch.duration` (p99 153 ms at fill 10, 183 at fill 20, 244-298 at fill 50).
Crude lower bound from these numbers (percentiles do not subtract, so order of magnitude only): fill 20 p99 327 ms minus
`batch.duration` p99 183 ms leaves ~144 ms; fill 10 p99 289 minus 153 leaves ~136 ms (both good to a bucket width, ~25-50 ms, so 110-190 ms). Even
deleting the whole emit time leaves a p99 around the 150 ms target, with no margin, so reaching <= 150 ms is likely not possible with T4 + T5 alone; T6 (the hop, 14-19 ms p99) and
knob tuning are needed on top, and the 1000-row transactions, which put a floor under the tail (every row of a transaction is
measured against one commit time), plus a run-to-run p99 noise of about +-200 ms remain. Continue with the
rest regardless. The measurements above were made on a loaded laptop with a Docker VM, so the absolute numbers carry that
noise; the ranking by share is the finding, not the milliseconds.

### Pipelined emit (Task 4)
Branch at dd0efcf (pipelined emit, `sources[].max_in_flight_batches`, bench `--in-flight`). Same command as the baseline
plus `--in-flight N`; "before" is baseline (b) above (fill 50, pools 20/24, Task 3 code, where `write_events` emitted
inline). Raw outputs: `.superpowers/sdd/2026-11-25-latency/bench/t4-inflight-{1,2,4}.txt`, a second in-flight 2 run
`t4-inflight-2-rerun.txt`, machine state `t4-env.txt`. Median over the 3 repeats [min-max]; latencies in ms. Note that
`batch.duration` now runs from receipt until the batch is durable (it used to end when the inline emit returned, which was
the same point), and that `n` batches per repeat doubled at in-flight 1 and 2.

| | (b) before | in-flight 1 | in-flight 2 | in-flight 2 rerun | in-flight 4 |
|---|---|---|---|---|---|
| load (1m) before repeats | 7.7 / 8.5 / 9.4 | 7.6 / 7.5 / 7.1 | 7.1 / 6.3 / 5.8 | 8.8 / 7.7 / 18.4 | 5.9 / 6.9 / 9.8 |
| receiver p50 | 182.0 [174.2-207.2] | 151.4 [137.0-156.5] | 142.6 [111.1-728.1] | 11,674 [223-14,623] | 1,211 [234-5,145] |
| receiver p99 | 571.4 [423.4-812.0] | 1,201 [796-1,294] | 875.0 [437.8-3,050] | 19,563 [5,235-21,512] | 2,029 [1,185-6,832] |
| into the log rows/s | 49,875 [49,777-49,963] | 49,685 [49,654-49,713] | 49,212 [49,208-49,642] | 25,298 [24,032-40,019] | 46,854 [37,615-48,204] |
| delivered rows/s | 49,672 [49,509-49,692] | 49,542 [49,512-49,571] | 49,051 [49,005-49,546] | 25,216 [23,880-39,598] | 46,778 [37,556-47,934] |
| peak slot lag s | 0.6 [0.4-0.9] | 1.2 [0.8-1.6] | 1.2 [0.6-3.1] | 11.4 [4.2-13.1] | 2.6 [1.5-6.8] |
| receive.latency p50 / p99 | 109.8 / 399.6 | 97.2 [83.2-99.1] / 1,241 [727-2,023] | 76.2 [61.5-563] / 679 [291-4,667] | 14,061 / 29,681 | 805 [130-4,545] / 2,452 [848-9,885] |
| batch.duration p50 / p99 | 120.0 / 298.2 | 70.8 [70.0-71.5] / 384 [288-608] | 79.1 [72.7-128.5] / 521 [336-716] | 653 / 2,386 | 558 [146-745] / 2,088 [827-2,449] |
| batch.fill p50 / p99 | 162.8 / 396.5 | 67.7 [62.6-71.4] / 484 [375-493] | 49.4 [49.1-60.4] / 439 [246-473] | 200 / 753 | 210 [58-213] / 390 [374-400] |
| append.phase{fence} p50 / p99 | 51.7 / 199.2 | 30.9 [29.6-31.3] / 196 [186-237] | 30.7 [28.7-37.1] / 329 [219-474] | 134 / 1,681 | 59.2 [35.6-81.6] / 737 [391-988] |
| batches per repeat | 97-112 | 214-225 | 183-257 | 96-207 | 103-208 |

Reading:
- **The stall is gone; intake no longer waits for the emit.** `batch.fill` p50 fell from 162.8 to 67.7 (in-flight 1) and
  49.4 ms (in-flight 2), i.e. to about the 50 ms window plus nothing at in-flight 2, instead of window + `batch.duration`.
  `receive.latency` p50 fell from 109.8 to 97.2 / 76.2 ms (in-flight 2's first two repeats 61.5 and 76.2).
- **p50 improved at in-flight 1** (151.4 [137.0-156.5] vs 182.0 [174.2-207.2]: the ranges do not overlap, so it counts
  under the protocol). In-flight 2's median (142.6) is lower still but its range (111-728) overlaps everything, so it is not
  established.
- **p99 got worse at every setting, and deeper pipelines lose throughput.** In-flight 1 p99 1,201 [796-1,294] vs 571
  [423-812]: the ranges barely touch, so this is a regression, not noise. In-flight 4 fell behind the 50k input in every
  repeat (37.6-48.2k rows/s into the log) and the in-flight 2 rerun collapsed (24-40k rows/s, receiver p50 11.7 s).
- **Why: the serialised fence (T5) is now the throughput cap.** With the stall removed, etl dispatches a batch as soon as
  the previous result arrives instead of waiting a full window after it, so batches are about half the size and twice as
  many (214-257 per repeat against 97-112), and every batch still makes up to 16 appends that queue on the one
  `writer_epochs` row lock. Bench v2 already found the cost per batch roughly constant ("the throughput cap is per batch, not
  per append", fill 5 saturated at 45k rows/s); halving the batch size moves this setup to the edge of that cap, so any slow
  batch builds a queue that the system recovers from slowly (the p99 and slot lag), and with more batches in flight
  (in-flight 2 and 4) the appends of overlapping batches contend on the same lock: the fence p99 rises from 196 (1) to 329
  (2) and 737 ms (4), and the collapsed repeats show fence p50 of 82-148 ms. Once in that state the batches grow back to
  ~200 ms of fill (`batch.fill` p50 200-213 in the collapsed repeats) but each takes 0.5-0.75 s to make durable.
- **Load caveat.** The 1-minute load before the repeats was 5.8-9.8 for every run except the in-flight 2 rerun (18.4 before
  its third repeat; its first two started at 8.8 and 7.7, and its second repeat already collapsed). macOS storage indexers
  (StorageManagementService, Storage.appex at 20-80% CPU) and `mediaanalysisd` (95%) ran throughout; six unrelated Docker
  containers (TimescaleDB x4, RabbitMQ, Redis) were up and idle (< 1% CPU); no other `cargo`/`rustc` build was running when
  I checked (19:31 and 19:40). The two in-flight 2 runs (875 vs 19,563 ms median p99) show how unstable this regime is on
  this machine; I would not read more than the direction from them.
- **What this means for the plan.** Task 4's correctness work is in, and in-flight 1 already gives the p50 gain, but its
  latency benefit on the tail cannot be shown until T5 removes the per-batch serialisation; re-measure in-flight 1/2/4 after
  T5. Until then the default of 2 (set by this task pending Task 10) is not the best measured value: in-flight 1 was the only
  setting that held throughput in all repeats. Task 10 should pick it from the post-T5 runs.
- **Interim default (review ruling): `max_in_flight_batches = 1`**, the only value that held throughput in every repeat;
  re-measured after T5 and in Task 10.

### Fencing without the row lock (Task 5)
Branch at b5c3fba: appends no longer upsert and hold the writer's `writer_epochs` row. A `PgLog` records a
`(writer, epoch)` once (a "bump" under the writer's exclusive advisory lock) and every append takes that advisory lock
shared and reads the stored epoch, so one writer's appends to different partitions run concurrently (see the
`postgres.rs` module docs, "Fencing"). Same command as above plus `--in-flight N`; "before" is Task 4's run at the same
in-flight value. Raw outputs: `.superpowers/sdd/2026-11-25-latency/bench/t5-inflight-{1,2,4}.txt`, machine state
`t5-env.txt`. Median over the 3 repeats [min-max]; latencies in ms.

| | T4 in-flight 1 | **T5 in-flight 1** | T4 in-flight 2 | **T5 in-flight 2** | T4 in-flight 4 | **T5 in-flight 4** |
|---|---|---|---|---|---|---|
| load (1m) before repeats | 7.6 / 7.5 / 7.1 | 12.2 / 11.4 / 9.9 | 7.1 / 6.3 / 5.8 | 5.8 / 5.5 / 6.5 | 5.9 / 6.9 / 9.8 | 6.9 / 7.4 / 10.2 |
| receiver p50 | 151.4 [137.0-156.5] | 71.2 [70.5-89.6] | 142.6 [111.1-728.1] | 73.7 [70.7-78.2] | 1,211 [234-5,145] | 86.3 [78.7-100.4] |
| receiver p99 | 1,201 [796-1,294] | 130.0 [120.0-1,150] | 875.0 [437.8-3,050] | 173.8 [160.6-202.8] | 2,029 [1,185-6,832] | 389.1 [158.6-1,026] |
| into the log rows/s | 49,685 [49,654-49,713] | 49,917 [48,445-49,942] | 49,212 [49,208-49,642] | 49,991 [49,988-49,998] | 46,854 [37,615-48,204] | 49,960 [49,939-50,002] |
| delivered rows/s | 49,542 [49,512-49,571] | 49,850 [48,321-49,871] | 49,051 [49,005-49,546] | 49,918 [49,908-49,924] | 46,778 [37,556-47,934] | 49,877 [49,876-49,924] |
| peak slot lag s | 1.2 [0.8-1.6] | 0.1 [0.1-1.1] | 1.2 [0.6-3.1] | 0.3 [0.2-0.3] | 2.6 [1.5-6.8] | 0.5 [0.3-1.1] |
| append.phase{fence} p50 / p99 | 30.9 / 196 | 1.6 [1.6-1.7] / 5.0 [4.3-10.0] | 30.7 / 329 | 1.7 [1.6-1.7] / 4.9 [4.3-7.3] | 59.2 / 737 | 1.7 [1.7-1.7] / 6.6 [4.4-7.2] |
| append.duration p50 / p99 | n/r | 15.7 [15.1-16.3] / 39.2 [37.6-59.5] | n/r | 15.4 [15.1-15.7] / 38.7 [36.7-46.6] | n/r | 15.4 [15.0-15.5] / 53.8 [39.9-70.0] |
| batch.duration p50 / p99 | 70.8 / 384 | 27.7 [27.3-28.6] / 55.9 [46.5-499] | 79.1 / 521 | 27.3 [27.0-28.0] / 49.7 [46.4-84.3] | 558 / 2,088 | 27.7 [27.0-28.0] / 72.5 [57.8-393.5] |
| receive.latency p50 / p99 | 97.2 / 1,241 | 40.6 [39.2-57.1] / 95.4 [89.3-1,673] | 76.2 / 679 | 43.9 [39.1-52.3] / 128.1 [121.6-172.3] | 805 / 2,452 | 56.3 [51.4-71.4] / 386.6 [124.2-900] |
| batch.fill p50 / p99 | 67.7 / 484 | 42.9 [42.9-44.3] / 86.5 [84.8-366.3] | 49.4 / 439 | 43.2 [42.1-43.5] / 105.2 [87.3-117.5] | 210 / 390 | 43.5 [43.1-45.0] / 103.6 [98.3-293.5] |
| batches per repeat | 214-225 | 301-345 | 183-257 | 336-351 | 103-208 | 313-350 |

(n/r: not recorded in the Task 4 table.)

Reading:
- **The fence is no longer a cost.** `phase{fence}` p50 fell from 31-59 ms (30.9 at in-flight 1 and 2, 59.2 at in-flight 4) to 1.6-1.7 ms and its p99 from 196-737 ms to
  4.9-6.6 ms at every in-flight value: it is now one shared advisory lock and one indexed read. `append.duration` p50 is
  ~15 ms, dominated by `write` and `commit` (4-5 ms each, see the raw files), and `batch.duration` p50 fell from 71-558
  to ~27 ms because a batch's 16 appends now overlap instead of queueing on one row.
- **Latency improved at every setting, and it counts under the protocol.** At in-flight 1 the receiver p50 moved
  151.4 -> 71.2 ms (more than the 19.5 ms spread before) and the p99 1,201 -> 130 ms (more than the 498 ms spread
  before). In-flight 2 and 4 improve by even more against their unstable Task 4 runs. Throughput held the 50k input in
  every repeat at every setting (48.4-50.0k rows/s into the log), and in-flight 4 no longer collapses.
- **Best in-flight value: 1 or 2; 4 is worse.** In-flight 1 has the lowest medians (p50 71.2, p99 130.0), in-flight 2 the
  tightest spread (p99 160.6-202.8, no outlier repeat) and the highest throughput. Their difference in median p99 (44 ms)
  is inside in-flight 1's spread, so neither is established as better. In-flight 4 is worse in the tail (median p99
  389 ms, 158-1,026) because deeper pipelines make batches wait for each other's durability on the same partitions.
  Input for Task 10, default unchanged here (1).
- **Load caveat.** In-flight 1 ran first, at a 1-minute load of 12.2 / 11.4 / 9.9 (macOS `StorageManagementService` and
  `PerfPowerServices` at 50-65% CPU, and two idle Postgres test containers left over from an interrupted test run, removed
  before in-flight 2). Its first repeat is the outlier (p99 1,150, 48.4k rows/s); the other two are 120 and 130 ms. In-flight 2
  and 4 ran at 5.5-10.2. Six unrelated Docker containers (TimescaleDB x4, RabbitMQ, one more) were up and idle; no other
  `cargo`/`rustc` build ran.

### Notify outside the transaction (Task 6)
Branch at cd4b3bb: appends no longer call `pg_notify` inside their transaction. After a commit that appended something,
`PgLog` wakes its own process's waiters directly and queues the partition for a notifier task, which sends the pending set
as one comma-separated payload on a dedicated connection in autocommit (`postgres.rs` module docs, "Wakeups"). The append
phase `notify` is gone. Same command as above plus `--in-flight N`. Raw outputs:
`.superpowers/sdd/2026-11-25-latency/bench/t6-inflight-{1,2}.txt`, reruns `t6-inflight-{1,2}-rerun.txt`, machine state
`t6-env.txt`, and a **control** run of the Task 5 code (e9f9ae0, built separately) made in the same window,
`t6-control-t5code-inflight-{1,2}.txt`. Run order: T6 1, T6 2, control 1, T6 1 rerun, control 2, T6 2 rerun.
Median over the 3 repeats [min-max]; latencies in ms.

**The machine was much worse than during Task 5, and the receiver numbers below do not compare with Task 5's.** The
control (Task 5 code, unchanged) gave receiver p99 999 [503-2,482] (in-flight 1) and 1,776 [1,637-1,920] ms (in-flight 2)
against Task 5's own 130 and 174 ms. Swap use was 4.8 of 6 GB (2.7 of 3 GB in Task 3), macOS `StorageManagementService`,
`ApplicationsStorageExtension` and `Storage.appex` used 50-150% CPU together throughout, and the 1-minute load before
repeats was 6.4-19.0. Six unrelated Docker containers (TimescaleDB x4, RabbitMQ, Redis) were up and idle (< 2% CPU); no
other `cargo`/`rustc` build ran during the runs (the control's own build finished before them; the wait for the 1-minute load to
fall below 7 applied before the in-flight 1 control, whose repeats started at 6.4-7.3, and the other runs started at the loads in the table, up to 19.0). Every DB-side probe of the control is 1.5-3x its Task 5 value (`append.duration` p99 140-282 vs 39 ms), so
the database container itself was slow.

| | T5 in-flight 1 (Task 5 run) | control T5 code, 1 | **T6 in-flight 1** | **T6 1 rerun** | T5 in-flight 2 (Task 5 run) | control T5 code, 2 | **T6 in-flight 2** | **T6 2 rerun** |
|---|---|---|---|---|---|---|---|---|
| load (1m) before repeats | 12.2 / 11.4 / 9.9 | 6.4 / 6.7 / 7.3 | 16.2 / 15.3 / 14.4 | 9.7 / 17.4 / 19.0 | 5.8 / 5.5 / 6.5 | 13.1 / 13.2 / 13.4 | 8.6 / 8.1 / 10.6 | 10.9 / 11.1 / 11.5 |
| receiver p50 | 71.2 [70.5-89.6] | 178.4 [74.9-826.9] | 82.0 [78.3-95.0] | 359.2 [180.7-459.5] | 73.7 [70.7-78.2] | 438.0 [276.2-562.2] | 148.2 [135.8-203.4] | 227.7 [171.1-333.3] |
| receiver p99 | 130.0 [120.0-1,150] | 999 [503-2,482] | 696 [344-1,090] | 1,355 [747-1,928] | 173.8 [160.6-202.8] | 1,776 [1,637-1,920] | 1,273 [1,273-1,507] | 1,016 [969-1,576] |
| into the log rows/s | 49,917 [48,445-49,942] | 49,316 [47,989-49,878] | 49,511 [48,863-49,964] | 48,442 [48,308-49,707] | 49,991 [49,988-49,998] | 48,229 [47,311-49,768] | 49,889 [48,250-49,909] | 49,146 [47,686-49,760] |
| delivered rows/s | 49,850 [48,321-49,871] | 49,166 [47,701-49,756] | 49,432 [48,753-49,842] | 48,271 [48,236-49,384] | 49,918 [49,908-49,924] | 48,034 [46,712-49,604] | 49,735 [48,063-49,771] | 48,985 [47,476-49,577] |
| peak slot lag s | 0.1 [0.1-1.1] | 1.4 [0.6-2.7] | 0.7 [0.4-1.2] | 1.6 [0.8-2.3] | 0.3 [0.2-0.3] | 2.1 [1.8-2.4] | 1.6 [1.4-1.7] | 1.3 [0.7-2.1] |
| append.phase{commit} p50 / p99 | 5.0 [4.8-5.1] / 21.2 | 7.7 [5.5-9.2] / 39.7 | **2.5 [2.3-2.9]** / 17.1 | **4.0 [3.5-4.5]** / 34.7 | 4.9 [4.9-5.1] / 22.8 | 10.0 [7.5-10.1] / 49.9 | **3.5 [3.2-3.9]** / 24.4 | **5.4 [4.8-6.1]** / 34.3 |
| append.phase{notify} p50 / p99 | 0.6 / 4.4 | 0.9 / 5.9 | gone | gone | 0.6 / 4.4 | 1.3 / 13.4 | gone | gone |
| log.visible.latency p50 / p99 | 6.7 [6.5-6.7] / 19.3 [16.9-51.7] | 13.0 [7.0-13.2] / 92.2 [54.3-120.6] | 13.1 [10.9-13.3] / 47.9 [46.3-51.8] | 17.0 [13.4-19.5] / 118.2 [114.1-123.7] | 6.5 / 18.1 [14.9-22.2] | 13.7 [8.7-14.5] / 119.5 [116.9-173.4] | 13.6 [13.4-14.0] / 110.6 [99.2-111.6] | 19.7 [16.6-25.8] / 131.3 [86.1-169.4] |
| worker.phase{wait} p50 / p99 | 43.1 / 73.0 | 43.7 / 248.8 | 34.2 / 189.8 | 38.3 / 668.7 | 44.1 / 79.2 | 41.4 / 812.0 | 34.4 / 657.3 | 36.5 / 668.7 |
| worker.phase{read} p50 / p99 | 2.5 / 9.7 | 4.9 / 20.7 | 4.1 / 15.7 | 5.9 / 32.7 | 2.5 / 9.3 | 4.9 / 30.6 | 4.8 / 30.9 | 7.3 / 33.8 |

Reading:
- **No receiver change can be claimed, either way.** The protocol compares against Task 5's run, and the unchanged Task 5
  code no longer reproduces it on this machine (control p99 999 / 1,776 vs 130 / 174 ms); all four T6 runs and both controls
  sit in the same degraded regime, with spreads of 500-1,700 ms. Against the control of the same window, T6's medians are
  lower in three of four pairs (p99 696 and 1,355 vs 999; 1,273 and 1,016 vs 1,776), but the ranges overlap, so this is
  not an improvement under the protocol. The tail in every run of both codes is in `source.receive.latency` (p99 640-2,400 ms),
  i.e. on the reader's side before the log, not in the hop this task changes.
- **What did move: the append commit.** `phase{commit}` p50 is 2.5-5.4 ms on T6 against 7.7-10.0 ms for the control in the
  same window (the ranges do not overlap at either in-flight value: 2.3-4.5 vs 5.5-9.2, 3.2-6.1 vs 7.5-10.1), and against
  4.9-5.0 ms in Task 5's quieter run. That is the database-wide notification queue lock a committing NOTIFY takes, which
  Bench v2's Ranking (hypothesis 3) expected to show once T5 let commits overlap. Together with the removed `notify`
  statement (0.6-1.3 ms p50) an append saves about 4-7 ms at p50 against the same-window control (commit 7.7-10.0 down to
  2.5-5.4, plus notify) and about 2-3 ms against Task 5's quieter run (commit 4.9-5.0 down to 2.5-3.5, plus notify 0.6).
- **`visible.latency` did not fall.** p50 13-20 ms on T6 vs 13-14 ms for the control (6.5-6.7 ms in Task 5's run); p99
  48-131 vs 92-120 ms; overlapping. In this setup (reader and workers in one process) the hop is dominated by when the
  partition's worker gets back to `wait_for`, not by how fast the wakeup arrives: a worker tick (`retry` + `read` +
  `blocked` + `deliver` + `commit`, p50 ~10-20 ms here) that is still running when a batch commits misses the wakeup and
  finds the batch at its next head check, so a faster wakeup cannot shorten it. The probe caveat: in-process wakeups fire
  just before the append returns and `MeteredLog` stamps; a worker whose read beats the stamp is recorded at its next read,
  which would overstate. That race needs a wakeup, a head query and a read (2-3 round trips) to finish within the
  microseconds between `notify_waiters` and the stamp, so it should be rare; the n of the probe (4,384-5,232 per repeat,
  equal to the appends with changes) shows no samples lost.
- **Numbers for re-gating Task 7** (T6 runs; median [min-max] of the per-repeat values):

  | | T6 in-flight 1 | T6 1 rerun | T6 in-flight 2 | T6 2 rerun |
  |---|---|---|---|---|
  | worker.phase{retry} p50 / p99 | 2.3 [1.9-2.3] / 11.5 [10.3-12.7] | 3.1 [2.5-3.4] / 19.6 [19.5-22.2] | 2.5 [2.4-3.0] / 19.0 [13.8-19.0] | 4.1 [3.7-4.6] / 20.4 [19.3-27.9] |
  | worker.phase{blocked} p50 / p99 | 3.3 [2.4-3.6] / 13.7 [12.2-13.7] | 3.9 [3.8-4.2] / 20.8 [19.7-23.6] | 3.8 [3.6-3.9] / 20.9 [18.3-21.3] | 4.9 [4.7-5.7] / 24.0 [19.9-29.9] |
  | delivery.latency - worker.read.latency p50 | 0.9 [0.9-1.0] | 2.3 [1.9-2.7] | 1.3 [0.5-2.3] | 2.2 [1.8-2.7] |
  | delivery.latency - worker.read.latency p99 | 1.7 [0.8-11.6] | 0.5 [0.3-0.7] | 1.2 [0.8-6.3] | 1.2 [0.2-39.6] |

  The direct on-path figure (difference of p99s) has a median under 2 ms in every run but single repeats reach 6-40 ms,
  and it is a difference of bucket-interpolated percentiles (good to the bucket width, 25-250 ms at these p99s), so it
  neither passes nor fails the < 2 ms p99 gate convincingly. `retry` + `blocked` are 5.6-9.0 ms at p50 per tick here,
  roughly 1.5-2.5x their Task 5 values, in line with every other DB-side probe on this machine today. I'd re-measure the
  gate on a quieter machine before deciding Task 7.

### Worker hop (Task 7)
Branch at 74bfa3d: the partition loop asks `ParkingStore::any_parked` (one indexed `EXISTS`) at most once per `IDLE_WAIT`
and, while it knows its partition has nothing parked, skips `due` and `blocked_keys` and records no `retry` / `blocked`
phase sample for that tick. Only this worker inserts into its `(pipeline, partition)` and operators' `retry_now` /
`remove` only update or delete, so a known-empty partition stays empty until this worker's own `park`, which clears the
knowledge before the write (`partition.rs`, field `nothing_parked_until`). `PgLog::read` is one statement (head and rows
from one snapshot) and `wait_for` returns right after a wakeup without a head query. Same command as above with
`--in-flight 1`. Raw outputs: `.superpowers/sdd/2026-11-25-latency/bench/t7-inflight-1.txt` and a **control** run of the
Task 6 code (c3ebf33, built in a separate worktree) in the same window, `t7-control-t6code-inflight-1.txt`. Run order: T7
first, then the control; nothing else compiled or ran while they did. Median over the 3 repeats [min-max]; latencies in ms.
A first T7 run in this window (an earlier build of the same change that still probed `blocked_keys` when the one-second
window expired mid-tick, n=20-51 `blocked` samples per repeat) was discarded and rerun after the fix; its raw output was
not kept.

Machine state: swap 4.77 of 6.14 GB used (unchanged across both runs), the 1-minute load before each repeat 5.6 / 7.8 / 6.4
(T7) and 5.3 / 7.2 / 8.5 (control), 5.4-5.6 before the first repeat. Task 6's numbers below were taken at 14-19 and are
shown for reference only.

| | T6 (HANDOFF, in-flight 1) | control T6 code, same window | **T7 in-flight 1** |
|---|---|---|---|
| load (1m) before repeats | 16.2 / 15.3 / 14.4 | 5.3 / 7.2 / 8.5 | 5.6 / 7.8 / 6.4 |
| receiver p50 | 82.0 [78.3-95.0] | 112.0 [101.1-146.6] | **62.3 [60.9-62.8]** |
| receiver p99 | 696 [344-1,090] | 551 [471-871] | **122.9 [119.2-144.5]** |
| into the log rows/s | 49,511 [48,863-49,964] | 49,780 [49,630-49,876] | 49,965 [49,920-49,987] |
| delivered rows/s | 49,432 [48,753-49,842] | 49,666 [49,564-49,731] | 49,914 [49,857-49,915] |
| peak slot lag s | 0.7 [0.4-1.2] | 0.6 [0.5-1.0] | 0.1 [0.1-0.2] |
| worker.phase{retry} p50 / p99 | 2.3 [1.9-2.3] / 11.5 | 2.4 [2.2-2.5] / 13.7 [12.9-14.7] | 2.4 [2.3-2.5] / 12.8 [12.7-13.0] |
| worker.phase{retry} samples per repeat | n/r | 8,635-10,543 | **320** |
| worker.phase{blocked} p50 / p99 | 3.3 [2.4-3.6] / 13.7 | 3.6 [3.4-3.6] / 14.6 [14.4-14.9] | no samples |
| worker.phase{blocked} samples per repeat | n/r | 4,614-5,380 | **0** |
| worker.phase{read} p50 / p99 | 4.1 / 15.7 | 4.4 [4.0-4.5] / 19.0 [18.8-23.0] | **2.7 [2.6-2.7] / 10.0 [9.8-10.3]** |
| worker.phase{wait} p50 / p99 | 34.2 / 189.8 | 34.3 [32.7-34.8] / 124 [91-388] | 46.9 [46.8-47.3] / 84.0 [83.4-86.1] |
| log.visible.latency p50 / p99 | 13.1 [10.9-13.3] / 47.9 | 13.1 [12.6-13.2] / 59.0 [58.5-104.0] | **3.9 [3.9-4.0] / 13.3 [13.0-13.4]** |

(n/r: the HANDOFF table for Task 6 did not record sample counts. T7's 320 `retry` samples are 16 partitions x one
`any_parked` per second for 20 s.)

Reading:
- **Under the protocol the receiver latency improved, against the control of the same window.** Median p50 112.0 -> 62.3
  ms and p99 551 -> 123 ms; T7's worst repeat (p50 62.8, p99 144.5) is better than the control's best (101.1, 471), so the
  move exceeds the control's min-max spread (45 and 400 ms). `log.visible.latency` p50 fell 13.1 -> 3.9 ms and p99 59 -> 13
  ms, again with non-overlapping ranges, and the control reproduces Task 6's 13.1 ms. Throughput held the 50k input in
  every repeat of both (49.6-50.0k rows/s into the log).
- **Against Task 6's own HANDOFF row only p50 clears the protocol.** p50 82.0 [78.3-95.0] -> 62.3 is beyond that row's
  spread, but p99 696 -> 123 is smaller than its spread (344-1,090) and is not claimed from it. The strong claim rests on
  the same-window control above (taken at a very different load than Task 6's 14-19).
- **What the change removes per tick is smaller than the receiver shift.** The skipped probes were `retry` 2.4 ms and
  `blocked` 3.6 ms at p50 (about 6 ms per tick, except in the 320 ticks per repeat that run `any_parked`), and the one-statement
  `read` took p50 4.4 -> 2.7 ms and p99 19 -> 10 ms; together about 8 ms at p50. The receiver p50 moved about 50 ms, so the
  tick's shorter length alone does not account for it. Plausible mechanism (not shown by these runs): a worker whose tick is
  still running when a batch commits only sees it at its next head check (Task 6's reading), so a shorter tick and fewer
  round trips per tick miss fewer wakeups. `wait` p50 rising 34 -> 47 ms is consistent with workers spending more of
  their time waiting, and its p99 falling 124 -> 84 ms with the tail being shorter, but I did not isolate it.
- **What these runs do not separate.** Three changes ship together (skipped probes, one-statement `read`, no head query
  after a wakeup); the runs do not say which contributes how much. One control and one T7 run were made in sequence (T7
  first), and the control's own median p50 (112 ms) is above Task 6's 82 ms run, which shows window-to-window drift of
  that size; the comparison rests on one window, so I would repeat it interleaved before quoting the 50 ms.
- **Safety, tested in memory.** `skips_parking_probes_only_while_nothing_is_parked`: ten failure-free batches cost one
  `any_parked` and no `due` / `blocked_keys`; a failed key blocks its next change and the change is parked behind the head;
  an operator's `retry_now` of the dead head redelivers both in order inside `IDLE_WAIT` plus a tick.

### Binary payload (Task 9) — skipped by gate
Plan 3c, Task 9 was gated on the JSON encode p99 plus the worker's decode share being under 5 ms per batch. The bench
cannot split decode from the `read` query (the worker `read` phase p99 of ~10 ms includes the SQL), so I timed the codec
directly. Decision: **JSON kept, no binary encoding, no migration 0008, no `log.encoding` knob.**

- **Method.** A throwaway release-mode example (not committed) built bench-shaped changes: `Op::Insert`, two-column
  `after` (`Int` id plus a 100-byte `Text`), a `Txn`, `schema_version` set, no trace. It timed `serde_json::to_vec` /
  `from_slice::<Vec<Change>>` and, for comparison, MessagePack (`rmp-serde`), 3000 iterations after 200 warm-up, `--release`,
  on the loaded dev machine (Apple M2 Pro, swap in heavy use, other sessions running).
- **Sizes.** An append at the baseline's `--batch 1000 --partitions 16` carries about 63 changes (1000 / 16, one append per
  partition per batch); the worker reads at most `max_batch` = 500 (`DEFAULT_MAX_BATCH`), so 500 is the decode worst case.
- **Numbers (ms per call):**

| n changes | JSON bytes | JSON encode p50 / p99 | JSON decode p50 / p99 | MsgPack bytes | MsgPack encode p50 / p99 | MsgPack decode p50 / p99 |
|---|---|---|---|---|---|---|
| 63 (one append) | 28,258 | 0.031 / 0.043 | 0.080 / 0.093 | 12,540 | 0.012 / 0.016 | 0.044 / 0.058 |
| 500 (one worker read) | 225,671 | 0.204 / 0.228 | 0.613 / 0.700 | 101,351 | 0.089 / 0.101 | 0.349 / 0.377 |

- **Reading.** One 500-change append encodes at p99 0.23 ms and a full 500-change worker read decodes at p99 0.70 ms,
  together under 1 ms. A baseline batch is 16 appends of about 63 changes: 16 x 0.043 = 0.69 ms encode plus 0.70 ms decode
  (worst case, a full read) is about 1.4 ms per batch, still well under the 5 ms threshold. In the bench, `phase{encode}`
  is 1-2 ms (p99 2.2-2.4 ms), above the 1 ms bucket floor, but that phase times everything since Head (including
  `skip_replayed` and its logging), not only serde: serde accounts for less than 0.05 ms of it at the bench's append size,
  and the rest of the phase is not isolated. MessagePack, the best case for a binary format, would save only the decode
  difference on a full worker read, about 0.32 ms at p99 (0.700 - 0.377), and about 0.03 ms of encode per append.
- **Postcard not measured; not viable as-is (from reading the code, not tested).** Several `Value` pieces deserialize
  through `deserialize_any`, which postcard does not support: `Value::Json` (`serde_json::Value`), and the `InfI64` / `InfI32` helpers (`InfVisitor`, `crates/core/src/value.rs` ~357) that carry `Timestamp`,
  `TimestampTz` and `Date` (`Float` has its own `FloatVisitor`, ~284, which also uses `deserialize_any`). A binary format here would have to be self-describing (MessagePack) or `Value` reworked.
- **Reproducibility.** The harness was throwaway and is not committed (it needs the `rmp-serde` dev-dependency), so the
  table cannot be reproduced from the repo.
- **Where the cost is.** The log's per-batch time is in Postgres round trips, locks and commit (see Ranking and Tasks 4-7),
  not in the payload codec. Revisit only if rows become much wider or `max_batch` much larger (cost is linear in bytes).

### Final results (Task 10)
Branch at 47b5350 (code unchanged since Task 7; Tasks 8 and 9 were skipped by their gates, so no sampler change and no
payload encoding knob). Raw outputs: `.superpowers/sdd/2026-11-25-latency/bench/t10-*.txt` (the `*-CONTAMINATED*` files
are kept but not used). Same command and notation as above (median of the 3 per-repeat figures [min-max]; latency in ms,
receiver figures exact, probes bucket-interpolated).

**Machine.** Worse than in Task 3 and shared with other sessions for the whole of Task 10: swap 4.6-5.6 of 6.1 GB (the
last control run saw 5.55 GB), macOS `StorageManagementService` / `ApplicationsStorageExtension` at 20-55% CPU, the same six unrelated
Docker containers of other sessions (TimescaleDB x4, RabbitMQ, Redis) plus one more that appeared mid-task (I left them
running), and another session's test binary at ~760% CPU (seen at 23:38; the load was 14-23 around then and 20 again at 00:10). The 1-minute load before a
run was 2.8-6 after waiting up to 15 minutes (the wait was cut short and the run went ahead at load 23 once, see below), but
the load printed before repeats 2 and 3 is largely the bench's own previous repeat. Run-to-run variance is therefore
large and the tail (p99) in particular is not stable: the same defaults gave a median p99 of 139 ms in one window and
740-1,836 ms in the next two (below). Docker Desktop's VM adds to this. Treat absolute milliseconds as indicative.

**Joint sweep** (Step 1; fill window x `max_in_flight_batches` at default pools 20/24, then pools at the best combination;
8 runs x `--repeat 3`, `--rows 1000000 --writers 8 --batch 1000 --partitions 16 --rate 50000 --stages`):

| run | load before repeat 1 | receiver p50 | receiver p99 | into the log rows/s | peak slot lag s |
|---|---|---|---|---|---|
| fill 10, in-flight 1 | 3.3 | 52.7 [52.7-63.1] | 248.4 [148.7-489.2] | 49,919 [49,914-49,968] | 0.3 [0.2-0.5] |
| fill 10, in-flight 2 | 3.5 | 45.7 [39.6-63.5] | 212.6 [167.9-830.0] | 49,978 [49,687-49,981] | 0.2 [0.2-0.7] |
| fill 20, in-flight 1 | 4.3 | 54.1 [52.3-191.1] | 373.8 [132.6-1,826.8] | 49,795 [46,870-49,984] | 0.4 [0.1-1.8] |
| fill 20, in-flight 2 | 3.9 | 43.0 [42.0-49.7] | 179.7 [179.2-209.0] | 49,973 [49,966-49,999] | 0.2 [0.2-0.2] |
| **fill 50, in-flight 1 (the defaults)** | 3.5 | 61.7 [61.0-67.5] | **139.3 [132.7-187.6]** | 49,915 [49,633-49,976] | 0.2 [0.2-0.2] |
| fill 50, in-flight 2 | 2.8 | 60.8 [60.5-61.1] | 158.1 [132.4-195.8] | 49,923 [49,608-49,940] | 0.1 [0.1-0.2] |
| fill 50, in-flight 1, pools 10/10 | 5.0 | 69.1 [66.2-69.2] | 240.5 [203.8-255.1] | 49,907 [49,876-49,912] | 0.2 [0.2-0.3] |
| fill 50, in-flight 1, pools 32/40 | 5.5 | 79.7 [72.8-544.8] | 1,778.7 [566.3-2,047.0] | 47,635 [47,616-49,890] | 1.8 [0.7-2.1] |

Pick (rule: lowest median p99 among runs holding the input into the log and slot lag <= 1 s, ties within the spread to smaller
resources / larger fill / lower in-flight): **fill 50 ms, in-flight 1, pools 20/24, i.e. the existing defaults**. Fill 50 with
in-flight 1 has the lowest median p99; fill 50 in-flight 2 (158.1) and fill 20 in-flight 2 (179.7) overlap its range, and the tie goes
to the lower in-flight and larger fill, which is the same pick. Fill 10 and 20 with in-flight 1 have p99 ranges that reach
490-1,830 ms, and fill 10/20 with in-flight 2 are at 180-213 median; none beats 50/1 beyond the spread. The 10/10 pools run is
worse (p99 range 204-255 does not overlap 133-188) and the 32/40 run did not hold the input (47.6k rows/s into the log, slot lag
up to 2.1 s, one repeat at 545 ms p50); a smaller pool is not chosen because it measured worse, a bigger one because it did not
help. The pool formulas `partitions + 4` / `partitions + 8` stay. Note the picked run's p99 (139 ms) comes from the quietest
window of the task (load 3.5, 5.1, 7.2); a different window did not reproduce it (below).

**Final measurement at the defaults** (Step 3; no knob flags):

| run | load before repeats | receiver p50 | receiver p95 | receiver p99 | into the log rows/s | delivered rows/s | peak slot lag s |
|---|---|---|---|---|---|---|---|
| sweep run `fill 50, in-flight 1` (= defaults), quiet window | 3.5 / 5.1 / 7.2 | 61.7 [61.0-67.5] | 100.7 [97.2-102.5] | **139.3 [132.7-187.6]** | 49,915 [49,633-49,976] | 49,849 [49,568-49,901] | 0.2 [0.2-0.2] |
| Run A, defaults | 5.3 / 6.1 / 7.1 | 81.2 [77.4-81.9] | 546.3 [242.3-1,532.9] | 740.4 [335.4-1,858.6] | 49,758 [48,943-49,934] | 49,406 [48,772-49,713] | 0.8 [0.4-2.2] |
| Run A rerun, defaults | 3.9 / 7.4 / 10.3 | 81.3 [65.4-3,790.8] | 1,567.7 [198.8-5,079.0] | 1,836.0 [275.7-5,324.8] | 49,842 [42,072-49,853] | 49,783 [41,991-49,794] | 2.2 [0.4-5.6] |
| Run B, `--rows 500000 --batch 100` | 4.6 / 6.7 / 9.1 | 57.2 [56.8-91.6] | 202.6 [125.5-1,315.8] | 293.6 [218.8-1,543.2] | 49,855 [49,652-49,919] | 49,788 [49,589-49,827] | 0.2 [0.1-1.7] |

(The first Run A attempt, the first Run B attempt and the first burst attempt (23:22-23:40) collided with another session's
test run at load 14-23 and were discarded: `t10-finalA-defaults-CONTAMINATED.txt` p99 338.7 [195.2-3,344.4],
`t10-finalB-batch100-CONTAMINATED.txt` p99 not used. One repeat in each of the final A runs collapsed (p50 1.8-3.8 s,
into the log 42-47k rows/s) when load rose; the p50 of the other repeats stayed at 62-81 ms.)

Targets: p99 <= 150 ms, >= 50k rows/s into the log, peak slot lag <= 1 s:

| target | result | met |
|---|---|---|
| receiver p99 <= 150 ms at 50k rows/s | 139.3 [132.7-187.6] in the quietest window (2 of 3 repeats under 150: 139.3, 132.7; the third 187.6); 740 and 1,836 in the next two windows (best single repeats 195-336 ms); across the 9 repeats of the three non-discarded runs at the defaults the median of the per-repeat p99s is ~335 ms. p50 is 57-81 ms | **Met in one window, not reproduced.** Not reliably met on this machine |
| >= 50k rows/s into the log | 49.8-49.9k in every run's median, i.e. the 50k input (about 50,040 rows/s) held; individual repeats 42.1-49.9k when the machine degraded | met in the medians |
| peak slot lag <= 1 s | median 0.2 s (quiet-window sweep run), 0.8 s (Run A), 0.2 s (Run B), 2.2 s [0.4-5.6] (Run A rerun) | met in the quiet-window sweep run, Run B and Run A's first window; **not met in the Run A rerun** (degraded window) |

**Burst** (unpaced, `--rows 1000000 --writers 8 --batch 1000 --partitions 16 --repeat 3`, defaults, `t10-burst.txt`): into the log
64,575 [61,450-80,827] rows/s, delivered 64,422 [61,296-80,705], peak slot lag 2.1 s [1.6-2.3], receiver p99 13.6 s (queueing). Bench v0
reached 122,832 rows/s into the log (1.20 s slot lag) on a quiet machine, so this is 53% of v0 and it is **not** a clean
comparison. To separate machine from code I built the pre-plan commit (aa00ec1) in a scratch worktree and ran it interleaved with
the current code, single runs (`t10-burst-interleaved.txt`), pairs in order with the 1-minute load at the start of each run:
pre-plan 80,366 (load 7.4) / 52,145 (27.5) / 79,615 (24.6) rows/s against current code 24,771 (11.9, p50 14.2 s) / 60,502 (26.4) /
60,355 (17.7) rows/s. A later run of the current code at load ~5-6 (`t10-burst-recheck.txt`, 3 repeats) gave 49.5k / 63.5k / 76.5k,
median 63.5k. The pre-plan code reached 80k in two of three runs today (against v0's 122k on a quiet machine). A gap of the
current code against the pre-plan code is possible but **not established**: the loads differ widely between runs, the paired
runs conflict (the pre-plan 52k run ran at a higher load, 27.5, than the current code's 60k run at 26.4), and n = 3 each. Burst sweeps of `--in-flight` on the current code (each x3): 1 -> 64.6k [61.5k-80.8k]
(above), 2 -> 62.4k [59.7k-72.8k], 4 -> 93.5k [81.7k-104.9k] (`t10-burst-inflight{2,4}.txt`). In-flight 4 drained fastest in this window (93k), at the price of a worse paced tail (Task 5: in-flight 4 p99 389 ms vs 130-174 ms at
1-2). The tempting explanation, that with one batch in flight the reader waits for each batch's appends, does not hold up: the
pre-plan inline emit stalled WAL reads entirely while it appended, so in-flight 1 should do no worse than it. Any gap against the
pre-plan code is therefore more surprising, not explained, and its cause is unknown. The paced 50k/s
workload this plan targets does not hit that cap (49.9k held), and all three burst repeats of that run were >= 61k rows/s (the recheck had a 49.5k repeat, and the 24.8k
single run above was a stall in a degraded moment); the default stays at 1 for latency and bounded replay, and an operator with bursty input can set
`max_in_flight_batches: 4`.

**Stage and phase breakdown at the defaults** (quiet-window sweep run `t10-fill50-if1.txt`, n per repeat ~1.0 M changes,
5,248 appends, 328 batches, 10,534 worker ticks; bucket-interpolated except the receiver, 1 ms floor applies to
`encode`, `commit` of the worker, `expire`, `resolve`):

| line (ms) | p50 | p99 |
|---|---|---|
| receiver commit -> deliver (exact) | 61.7 [61.0-67.5] | 139.3 [132.7-187.6] |
| source.receive.latency (commit -> reader has it) | 36.9 [36.6-45.2] | 110.7 [99.6-125.0] |
| source.batch.fill (newest - oldest commit_ts) | 43.7 | 89.3 |
| source.batch.duration (receipt -> durable) | 22.8 | 54.2 |
| log.append.duration | 16.8 | 46.8 |
| append.phase acquire / fence / head | 1.7 / 1.6 / 1.7 | 5.3 / 2.6 / 5.0 |
| append.phase encode / write / commit | 0.5 / 4.6 / 2.3 | 1.0 / 13.6 / 29.5 |
| log.visible.latency | 4.0 | 14.3 |
| worker.read.latency (commit -> read from the log) | 62.7 [61.1-68.1] | 143.9 [137.9-182.9] |
| worker.phase read / commit / deliver | 2.8 / 4.2 / 0.6 | 12.0 / 14.1 / 5.2 |
| worker.phase retry (the once-per-second `any_parked`, n = 320) | 2.4 | 12.7 |
| worker.phase blocked / park | no samples | no samples |
| delivery.duration (the webhook call) | 0.6 | 5.2 |
| worker.phase wait (idle, not latency) | 46.1 | 88.5 |

Reading: of the 62 ms p50, ~37 ms is before the log (the 50 ms fill window and the etl batch: `receive.latency`, with
`batch.fill` at 44 ms), ~26 ms from the reader having it to the worker having read it (`batch.duration` 23 ms at p50, of which the append is 17 ms;
`visible.latency` 4 ms), and ~2 ms delivery. At p99 (139 ms) it is `receive.latency` 111 ms
(half of that is the window plus 1000-row transactions whose last row waits for the whole transaction) and ~33 ms after it.

**Per-task before/after** (receiver p50 / p99 ms, median [min-max]; "before" is the previous row's code or the control run named;
at the paced 50k rows/s workload, in-flight 1 unless stated; see each task's section for the loads):

| step | before | after | what moved |
|---|---|---|---|
| Task 3 baseline (Task 2 defaults, inline emit, fill 50, pools 20/24) | - | 182.0 [174.2-207.2] / 571.4 [423.4-812.0] | baseline; fence p50 51.7 ms, batch.duration p50 120 |
| Task 4, pipelined emit | 182.0 / 571.4 | 151.4 [137.0-156.5] / 1,201 [796-1,294] | p50 better, **p99 worse** (the serialised fence became the cap); batch.fill p50 163 -> 68 ms |
| Task 5, fencing without the row lock | 151.4 / 1,201 | 71.2 [70.5-89.6] / 130.0 [120.0-1,150] | fence p50 31 -> 1.6 ms, p99 196 -> 5 ms; batch.duration p50 71 -> 27.7 ms; the large win |
| Task 6, notify outside the transaction | control (Task 5 code) same window: 178.4 [74.9-826.9] / 999 [503-2,482] | 82.0 [78.3-95.0] / 696 [344-1,090] | receiver: not distinguishable (degraded window); append commit p50 7.7-10.0 -> 2.5-5.4 ms (ranges disjoint); visible.latency unchanged |
| Task 7, worker hop | control (Task 6 code) same window: 112.0 [101.1-146.6] / 551 [471-871] | 62.3 [60.9-62.8] / 122.9 [119.2-144.5] | p50 and p99 beyond the control's spread; visible.latency p50 13.1 -> 3.9 ms; retry/blocked probes skipped (320 vs ~9,600 samples) |
| Task 8, sampler | - | - | dropped: no detectable cost |
| Task 9, binary payload | - | - | skipped: codec cost 1.4 ms per batch worst case |
| Task 10, joint sweep + defaults (unchanged code) | - | 61.7 [61.0-67.5] / 139.3 [132.7-187.6] (quiet window); 81.2 / 740 and 81.3 / 1,836 in two degraded windows | the defaults hold; p99 is window-dependent |

Over the whole pass, from the Task 3 baseline (182 / 571 ms) to the best defaults window (62 / 139 ms): p50 -66%, p99 -76%, same
throughput. Across windows the defaults' median per-repeat p99 is ~335 ms over the 9 repeats of the three non-discarded runs
(about -41% against 571 ms), and that is the more honest figure for this machine. Task 5 delivers almost all of that; 6 and 7 cut the hop and the worker tick, not the receiver tail the machine hides.

**Is p99 <= 150 ms met?** Only in the quietest window (139 ms, two of three repeats under 150), not in the two later windows
(740 and 1,836 ms), so I cannot claim it as a reproducible result on this machine. p50 (57-81 ms) is well inside it. The remaining dominant stage is
the front of the pipeline: `source.receive.latency` p99 111 ms of the 139 (the 50 ms fill window plus waiting for the etl batch
and for a 1000-row transaction to commit), then the worker hop (`wait` + read, ~26 ms at p50) and the append (p50 17 ms, commit p99 30 ms:
the system DB's WAL flush). What would be needed, without unsafe changes:
1. A quiet host or a native Linux Postgres: the tail here is dominated by swap, other sessions and the Docker VM (a collapsed
   repeat costs seconds); the system DB's commit p99 (30-48 ms) is a disk/VM figure. A dedicated, fast system DB disk is the
   cheapest lever.
2. A smaller fill window with enough headroom: at 50k rows/s the window is ~45 ms of the p50 and the p99; fill 10-20 did not
   improve the median p99 here (their p99 ranges reach 150-1,830 ms in a noisy window) although their p50 is lower (43-54 vs
   62 ms), so retest 10-20 ms with in-flight 2 on a quiet host (the best p50 in the sweep, 43.0 and 45.7 ms, was there).
3. Smaller source transactions are a floor the user controls (1000-row transactions put every row of a transaction at the
   latency of its last row; Run B with `--batch 100` gave p50 57 ms).
4. Longer term (out of scope here): a direct reader -> worker transport that skips the log's commit and poll, or an etl-level
   change that emits without waiting for a full window. `synchronous_commit = off` on log appends would take the WAL flush
   out of the append (commit p50 2.3 ms, p99 30 ms) but loses the "acked only after a durable append" rule, so it is not shipped.

**Caveats.** All numbers are from a laptop (Apple M2 Pro, Docker Desktop VM, source and system DB in two containers on the same
host, walle and the receiver in one process) that was swapping and shared with other sessions, so absolute values and especially the
p99 are indicative; the ranking and the large Task 5 and Task 7 moves are the findings. The sweep's picks differ from each
other by less than the spread in several cases (stated above). The quiet-window result was not repeated, and the burst
comparison against v0 has no same-day v0 control beyond the pre-plan commit run above.

## Spike known limitations (2026-11-23)

Full list with details: README, "Known limitations (spike)".
- walle must run under a restart policy; it exits non-zero on fatal errors.
- DDL on a published table: the reader seeds the union of the catalog schema and every schema version
  still replayable from the slot (catalog only when nothing is pending), and restarts in-process on
  live `ADD`/`RENAME COLUMN` (a second restart within 60 s exits). A changed type decodes as `text` while
  a version with the old type can replay at a reader start. A column dropped and re-added under one
  name is refused at a reader start while anything is pending; the safe procedure is: walle caught up,
  writes to the table stopped, stop walle, DDL, `walle schemas forget`, start walle. Done live it is not
  detected and decodes in the seeded column order until the next start (etl WARN "relation message does
  not match the stored table schema").
- Several DDL statements on one table inside one unacknowledged window can stop the reader permanently
  when a column name the stream still replays was never seen by the reader and is no longer in the
  catalog (add+write+drop, rename chains with writes between, the add/rename/rename/drop swap). A restart
  or `walle schemas forget` does not help; the reader detects an unchanged re-seed and exits with an error
  naming the unknown columns; the remedy is to drop the slot and start over (its changes are lost).
  A→B→A is handled (`last_position` records each column set's latest sighting). A type change and its
  revert (`int4`→`int8`→`int4`) with older changes pending can crash-loop on values overflowing the
  reverted type.
- No initial snapshot of existing rows (since plan 4a: backfills and `initial_snapshot`, see "Backfills (plan 4a)").
- Changes to a table added to the publication are lost until walle restarts.
- TRUNCATE is not ordered with row changes of its table in other partitions.
- A primary-key-changing UPDATE carries the new key only.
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

## Backfills (plan 4a, 2026-11-26)

Plan: `docs/superpowers/plans/2026-11-26-backfills.md` (its "The ordering argument" is the spec).
User-facing: README "Backfills" and "Known limitations" → Backfills.

**Design.**
- Backfills run inside the reader process of their source, the only process that sees the stream.
  A chunk is one keyset `SELECT` in a `REPEATABLE READ READ ONLY` transaction whose first statement
  reads `pg_current_snapshot()` (S) and `pg_current_wal_insert_lsn()` (L). Nothing is created in the
  source; state is `walle.backfills` in the system DB, with a cursor that only moves over a durable
  prefix of chunks.
- The `Reconciler` (shared by the etl destination and the backfill manager) opens a window per chunk
  before its transaction starts and records every stream batch into it under the lock that dispatches
  the batch. A chunk is dispatched once the frontier (last dispatched commit end, or the slot's polled
  `confirmed_flush_lsn`) has reached L, after evicting every key with a change from a transaction S
  cannot see. Rows go through the reader's own `LogEmitter` chains as writer `backfill:<source>`, with
  positions `bf ‖ epoch ‖ counter`, as `Op::Read` with `Origin::Backfill { backfill_id, pipelines }`.
- An in-progress transaction of S that the stream already dispatched before the window opened (a
  sync-rep wait) is detected through the `XidHistory` and the chunk is redone (`lingering`); a snapshot
  whose `xmin` is below the history's floor is redone too (`history_gap`). A failed append pauses the
  reconciler and rolls the frontier back until etl's replay.
- Rows are decoded with a vendored copy of etl's text parser (Apache-2.0) and the stream's schema, so a
  copied row equals the streamed one. `initial_snapshot` per source and per pipeline creates backfills
  once (a marker in the system DB); `walle backfill start|list|status|cancel` records intent only.

**Measured idle-source chunk wait** (`e2e_backfill_on_idle_source_completes`: 1,400 rows, chunks of 500,
no writes, system DB on the source's cluster; `walle.backfill.chunk.duration{phase="wait"}`, Apple M2 Pro,
Docker Desktop, PG 17): p50 0.19–0.20 s, max 0.20–0.21 s, min 0.07–0.10 s over four runs; the whole
backfill took 1.2 s. The keepalive-driven frontier is fast enough here; the etl hook stays a 4b item for
sources on a cluster with no WAL at all.

**E2E suite** (`crates/bin/walle/tests/e2e.rs`, ignored, each with its own container; `assert_backfill_order`
checks per key that a `read` row comes after every stream change its snapshot saw and before every one it
did not, that the last state equals the source and that every row was delivered):
Wall time per test on PG 17, run alone (container start included, about 2.5 s):

| test | time | notes |
|---|---|---|
| `e2e_backfill_under_concurrent_writes_keeps_per_key_order` | 6.7 s | 20k rows, chunks of 500, 4 writers (~6.8k updates); backfill 2.5 s, 41 chunks, ~50 rows evicted |
| `e2e_backfill_with_open_transaction_across_chunk` | 22.9 s | commit and rollback variants, each behind a paced activator backfill |
| `e2e_sync_rep_lingering_commit_is_not_reordered` | 11.1 s | one `lingering` abandon, then the redo after `pg_cancel_backend` |
| `e2e_reader_crash_mid_backfill_resumes_in_order` | 11.5 s | hard kill after 2 durable chunks, ~28k updates across the kill |
| `e2e_backfill_crash_mid_chunk_no_reorder` | 22.1 s | one failed chunk append on partition 0 (trigger in the system DB); redo backoff dominates |
| `e2e_visible_change_append_failure_while_chunk_pending_no_reorder` | 32.5 s | the chunk is inserted behind the failing stream append; etl's 10 s apply retry dominates |
| `e2e_backfill_on_idle_source_completes` | 4.8 s | see the wait above |
| `e2e_initial_snapshot_per_pipeline` | 4.6 s | |
| `e2e_filtered_backfill_emits_only_matching_rows` | 5.9 s | |
| `e2e_source_db_untouched_by_backfill` | 5.7 s | catalog diff before/after an initial and a filtered backfill |

The whole e2e binary (26 tests, in parallel) takes 52–68 s. The full `cargo test --workspace -- --ignored`
passed 149/149 on PG 17 and 15, and 148/149 on PG 19: the one failure was a then-new assertion of the
open-transaction test (no abandons at all; a `history_gap` redo happened under load). After narrowing it to
no `lingering` abandons, the e2e binary passed 26/26 on PG 19, 17 and 15.

Found by the suite (no implementation bug): a transaction already running when the manager activates
stalls chunks with `history_gap` until it ends, and since xids are cluster-wide this includes other
databases of the cluster, walle's own system DB among them when it shares the cluster (a slow log append
did it in a test). Documented in README Known limitations; the tests start their source transactions
after a paced activator backfill has set the floor.

**Upgrade order** with split roles: workers before readers (or before any backfill or `initial_snapshot`
starts). An older worker cannot decode the `op: read` rows backfills write into the log. README Known
limitations says so too.

**Final-review fixes** (`.superpowers/sdd/2026-11-26-backfills/final-fix-report.md`): no table starts
before the apply slot exists with a `confirmed_flush_lsn` (a chunk snapshot from before the slot's
consistent point could miss a transaction that is neither in it nor streamed); the xid history is not
pruned while a window awaits its snapshot; chunks run with their own `backfill.statement_timeout`
(default 5 min) and a backfill shows its last retried error and fails after ten failures in a row of one
SQLSTATE; backfill positions continue across runs of one source; filter lexing matches Postgres around
`E'...'` and dollar quotes; tables without a primary key are skipped by the initial snapshot.

**4b (its own plan):** key-range splitting of one table read in parallel; adaptive throttling from slot lag
or source load; tables without a primary key; byte-based chunk sizing; the management API; an in-process
stream-frontier hook for idle sources (an upstream etl change); re-reading evicted keys in a follow-up
point chunk (an evicted key now gets only what the stream carries, so under the default replica identity
an unchanged TOASTed column never reaches the sink from the backfill).

## Kafka sink (plan 5a, 2026-11-27)

Plan: `docs/superpowers/plans/2026-11-27-kafka-sink.md` (research findings, record shape and error classes
are there; its "Plan 5b: exactly_once" is the protocol the next plan implements, do not re-derive it).
User-facing: README "Kafka sink" and "Known limitations" → Kafka sink.

**Design.**
- Crate `walle-sink-kafka` (`crates/sinks/kafka`), registered by the binary behind the default-on `kafka`
  feature. One `rdkafka` 0.40.0 `FutureProducer` per pipeline (librdkafka 2.16.0, built from source;
  `libz-static`, `ssl-vendored`, `zstd`). Chosen because the pure-Rust clients (`rskafka`, `kafka`, `samsa`)
  have no idempotent producer or transactions, which `exactly_once` needs in 5b.
- `deliver` enqueues the whole batch in log order, awaiting the oldest delivery on a full local queue, then
  awaits every delivery report and returns per-change outcomes (`per_message_outcome: true`), so the
  worker's per-key parking applies unchanged. After the first failed change of a key, later changes of that
  key in the call are reported retryable even if Kafka took them (they can then appear twice).
  **Superseded 2026-12-05** by per-key stop-and-wait (see "Kafka per-key order after an outage" below).
- Record: value is the payload-v1 JSON change (a delete is a normal record, no null tombstone); key is the
  walle group key bytes (equal walle key, equal partition); headers `walle-idempotency-key`,
  `walle-schema-version`, `walle-op`, `walle-origin`, `walle-backfill-id`, `walle-source`,
  `walle-payload-version`, and `traceparent` inside a sampled trace.
- Topic is a template (`{source}`, `{namespace}`, `{table}`); a rendered name that breaks Kafka's rule goes
  to the DLQ. Errors: fatal ones (too large, invalid topic, authorization, policy) go to the DLQ, the rest
  are retryable. A fatal producer state makes the call retryable and rebuilds the producer before the next.
- `acks: all` turns on the idempotent producer; `acks: leader` turns it off and uses one request in flight.
  `message_timeout_ms` defaults to 30 s (librdkafka's 5 min would hold a partition through an outage).
- Test support: `walle_testkit::kafka` (`KafkaContainer`, image `apache/kafka:4.3.2` (the JVM broker; the native image hung after segfaults on CI runners), with restart,
  env overrides and SASL variants).

**5b (done, see "Exactly once (plan 5b)" below):** `TransactionalSink` in core, the worker's `exactly_once`
path, parking-store support for exactly-once redelivery, the Kafka transactional implementation. Not supported
yet: MSK IAM, GSSAPI, null-value tombstones, other key formats,
client statistics as metrics.

**Suites** (ignored, Docker). Wall time per test, run alone on PG 17 (container start included; Apple M2
Pro, Docker Desktop). `crates/sinks/kafka/tests/kafka.rs` (14 tests, 14-17 s in parallel):

| test | time |
|---|---|
| `batch_larger_than_local_queue_is_delivered` | 2.7 s |
| `broker_outage_is_retryable_then_recovers` | 10.8 s |
| `conformance` | 1.6 s |
| `delivers_again_after_broker_restart` | 4.3 s |
| `enqueue_rejected_change_makes_later_change_of_key_retryable` | 6.8 s |
| `every_codec_round_trips` | 8.0 s |
| `illegal_topic_change_fails_alone` | 1.7 s |
| `overlapping_restarts_keep_each_producer_on_its_broker` | 8.7 s |
| `per_key_order_on_one_partition` | 1.9 s |
| `record_shape` | 2.3 s |
| `sasl_plain_authenticates` | 5.8 s |
| `template_routes_per_table` | 1.4 s |
| `traceparent_header_inside_sampled_span` | 3.7 s |
| `unknown_topic_without_auto_create_is_retryable` | 11.2 s |

E2E (`crates/bin/walle/tests/e2e.rs`): `e2e_kafka_at_least_once_keeps_per_key_order` 8.8 s,
`e2e_kafka_outage_parks_and_recovers_in_order` 11.8 s, `e2e_kafka_at_most_once_smoke` 7.4 s. The e2e
binary is now 30 tests (51-52 s in parallel).

At `32d3b96`: `just ci` is green and `cargo check -p walle --no-default-features` builds.
`cargo test --workspace --no-fail-fast -- --ignored` has 169 tests (e2e 30, bench 1, log-sql backfills 10 /
conformance 42 / parking 28 / schemas 15, sink-kafka 14, source-postgres 5 + 14 + 4 + 6). It passed 169/169 on
PG 17 and on PG 15. On PG 19 two full runs each passed 168/169. The failing test was different each time
(`transitions_follow_the_state_machine`, then `e2e_drop_column_with_unacked_changes_survives_restart`), both
failed with the same harness panic in `walle_testkit::pg` (`mapped postgres port: PortNotExposed` right after
the Postgres container started), and each passed 3/3 when run alone. That is a Postgres testkit flake under
parallel container starts, not a Kafka sink failure; it is not fixed yet.

**Restart-test flake (fixed, harness only).** `broker_outage_is_retryable_then_recovers` and
`delivers_again_after_broker_restart` failed in about 1 of 4-10 runs when they ran together: a record
`deliver` acknowledged was missing from the topic. Cause: `KafkaContainer::stop/restart` stopped the
container, which released its bridge IP; the other test's container, restarting meanwhile, took that IP
(Docker hands out the lowest free one), and Docker Desktop's port forwarding then routed the reconnecting
producer to the *other* broker. The brokers are indistinguishable (node id 1, same default cluster id,
auto-create on), so that broker auto-created the topic and acknowledged the records (`docker logs` showed
`Created log for partition restart-0` on the outage test's broker after the restart). Not a sink bug:
`deliver` reported what a broker acknowledged. Fix: the container's command is a small supervisor, and
`stop`/`restart` stop and start the broker process inside a container that keeps running, so the IP and
port mapping never change. Regression test: `overlapping_restarts_keep_each_producer_on_its_broker`
(failed 3/3 before the fix). Also, broker host ports now come from an in-process allocator below the
ephemeral ranges: `bind(:0)` ports were sometimes taken before Docker bound them ("address already in use").

## Exactly once (plan 5b, 2026-11-27 to 2026-11-28)

Plan: `docs/superpowers/plans/2026-11-28-exactly-once.md` (rulings R1 to R4 and the decisions record are
there; the protocol itself is "Plan 5b: exactly_once" in `docs/superpowers/plans/2026-11-27-kafka-sink.md`).
User-facing: README "Kafka sink" → "Exactly once", the `walle.transactions` metric, "Known limitations".
`delivery: exactly_once` is accepted for kinds whose capabilities list it (only `kafka`); `stdout` and
`webhook` still reject it.

**Design.**
- Core: `TransactionalSink` (opens a `SinkSession` per walle partition), `SinkSession` (`write` of a batch
  plus a `SinkCommit { next, seq, epoch }`, returning `TxnOutcome`; `epoch` is the writer's lease epoch, `0` unknown), and `SinkCommit`. The registry builds one with
  `build_transactional(pipeline, config)` (R1). Memory implementation and conformance suite in the testkit
  (`MemoryTxnSink`, `txn_sink_conformance`).
- Vocabulary: *K* the sink's next log offset, *S* its transaction sequence, *W* walle's committed offset;
  `W <= K` always. The worker (`crates/worker/src/partition/exactly_once.rs`, module docs are the reference)
  keeps *K* and *S* in memory (R4); reconcile runs only at open and reopen: `K == W` start at *K*; `K > W`
  commit `W := K`; `K < W` stops with `WorkerError::SinkDiverged`; no *K* starts at *W* (warning, `S = 0`).
- Kafka (`crates/sinks/kafka/src/txn.rs`): one transactional producer per walle partition,
  `transactional.id = {transactional_id_prefix}{pipeline}-{partition}`, which fences older sessions. Every
  transaction carries the batch and `send_offsets_to_transaction` for group `{group_prefix}{pipeline}-{partition}`
  on partition 0 of the offsets topic (`walle-offsets`, default), metadata `walle:2:<seq>:<epoch>`
  (`walle:1:<seq>` still reads, as epoch 0). Config:
  `sink.config.transactions` (README table). Blocking librdkafka calls run on detached threads behind a
  watchdog; a call past its timeout reports `Unknown`, and the worker resolves it by reading *S* from a
  reopened session.
- Parking (R2, R3): a rejected change is dead-parked (later changes of its key follow `exhausted`). The
  retry path redelivers parked entries in exactly-once transactions, cut at the first entry at or after *K*;
  a durable pending-redelivery record `(S + 1, epoch, ids)` is settled by comparing *S* and the epoch of
  the sink's last commit (same *S* by the same writer finishes it; below, or another writer's, abandons it;
  the same writer's behind *S* is `SinkDiverged`).
- Overlapping workers (fix wave F-a): the open always commits *W* (recording the lease epoch) before
  settling; a fenced redelivery abandons its own record; a record of a lower epoch found in the run phase is
  abandoned and the begin retried once (higher or own epoch stops); every park is preceded by a lease check.
  Residual: a fenced worker that passes the lease check and stalls before its park can duplicate one change
  (README, "Known limitation: overlapping instances").
- Errors: `SinkDiverged` (message in the README), `SinkFenced` (a newer session owns the partition),
  `SinkOpen` (fatal open error). Sink outages block the partition and retry; `retry.max_attempts` does not
  apply.
- Metric `walle.transactions` {pipeline, sink, path (`log`, `retry`), outcome (`committed`, `retry`,
  `rejected`, `fenced`, `unknown`)}.
- **T7-a, the librdkafka workaround.** Transactional producers set `metadata.recovery.strategy=none`,
  overriding any `properties` value. librdkafka 2.16's default `rebootstrap` decommissions all brokers when
  every one is down, and a group coordinator it had cached then points at a decommissioned broker, so
  `send_offsets_to_transaction` blocks past its own timeout. Found by
  `eos_kafka_outage_blocks_then_delivers_exactly_once`. With `none` plus the watchdog, the worker reopens the
  session (a fresh producer, which bootstraps again). Revisit on a librdkafka upgrade.
- Known costs: one producer and its connections per partition per pipeline; after the offsets-retention
  fallback (idle past `offsets.retention.minutes`, a new offsets topic or cluster) the one window between a
  Kafka commit and walle's commit can be re-sent.

**Suites.**
- `crates/worker/tests/exactly_once.rs`: worker behaviour against `MemoryTxnSink` (about 39 tests).
- `crates/testkit` (`txn_sink_conformance`, run for the memory sink and the Kafka sink) and
  `crates/sinks/kafka/src/config.rs`, `txn.rs` unit tests.
- `crates/sinks/kafka/tests/exactly_once.rs` (ignored, Docker): `eos_conformance`,
  `open_transaction_records_sees_an_open_transaction`, `eos_open_creates_offsets_topic`,
  `eos_open_requires_offsets_topic_when_creation_off`, `eos_commit_records_offset_and_sequence`,
  `eos_crash_mid_transaction_aborts_and_resumes_exactly`, `eos_newer_session_fences_older`,
  `eos_kafka_outage_blocks_then_delivers_exactly_once`, `eos_rejected_change_is_dead_parked_rest_committed`,
  `eos_foreign_group_metadata_is_fatal`, `eos_record_shape_matches_at_least_once`.
- E2E (`crates/bin/walle/tests/e2e.rs`, ignored, Docker): `e2e_kafka_exactly_once_delivers_each_change_once`,
  `e2e_kafka_exactly_once_survives_repeated_kills`, `e2e_kafka_exactly_once_rejected_change_goes_to_dlq`,
  `e2e_kafka_exactly_once_diverged_stops_with_error`.
- Config example: `example_exactly_once_pipeline_is_valid` (`crates/bin/walle/src/config.rs`).

Wall time per test, run alone on PG 17 (Kafka 4.3.2, container start included; Apple M2 Pro, Docker
Desktop). `crates/worker/tests/exactly_once.rs` (39 tests, no Docker) takes 1.1 s as a binary.
`crates/sinks/kafka/tests/exactly_once.rs` (11 ignored tests, 24-25 s in parallel):

| test | time |
|---|---|
| `eos_commit_records_offset_and_sequence` | 3.5 s |
| `eos_conformance` | 21.2 s |
| `eos_crash_mid_transaction_aborts_and_resumes_exactly` | 17.9 s |
| `eos_foreign_group_metadata_is_fatal` | 2.3 s |
| `eos_kafka_outage_blocks_then_delivers_exactly_once` | 29.9 s |
| `eos_newer_session_fences_older` | 6.4 s |
| `eos_open_creates_offsets_topic` | 3.0 s |
| `eos_open_requires_offsets_topic_when_creation_off` | 2.6 s |
| `eos_record_shape_matches_at_least_once` | 3.9 s |
| `eos_rejected_change_is_dead_parked_rest_committed` | 8.4 s |
| `open_transaction_records_sees_an_open_transaction` | 7.1 s |
| `e2e_kafka_exactly_once_delivers_each_change_once` | 11.8 s |
| `e2e_kafka_exactly_once_survives_repeated_kills` | 56.6 s |
| `e2e_kafka_exactly_once_rejected_change_goes_to_dlq` | 15.5 s |
| `e2e_kafka_exactly_once_diverged_stops_with_error` | 7.4 s |

The e2e binary is now 34 tests (84-87 s in parallel).

At the end of plan 5b: `just ci` is green and `cargo check -p walle --no-default-features` builds.
`cargo test --workspace --no-fail-fast -- --ignored` has 192 tests (e2e 34, bench 1, log-sql backfills 10 /
conformance 42 / parking 36 / schemas 15, sink-kafka 11 + 14, source-postgres 5 + 14 + 4 + 6). Results per
version: PG 17 passed 191/192 on its one full run, PG 15 passed 191/192 on its one full run, PG 19 passed
191/192 and then 192/192. Each failure was a harness panic that passed when run alone (once):
- PG 17: `chunk_uses_the_backfill_statement_timeout`, `connect: Protocol("unexpected response from SSLRequest:
  0x48")` (a connection to a freshly mapped port reached something that was not Postgres; a new symptom of the
  same parallel-start port race).
- PG 15: `zero_partitions_errors`, `mapped postgres port: PortNotExposed`.
- PG 19 (first run): `whole_table_backfill_lands_once_in_order`, `PortNotExposed`.

**Postgres testkit flake.** Fixed later; see "Flaky tests (2026-11-30)".

## Filters and routing (plan 6, 2026-11-29)

Plan: `docs/superpowers/plans/2026-11-29-filters.md` (rulings R1 to R10 and the decisions record are there).
User-facing: README "Filtering and routing", the `walle.filtered` and `walle.transform.errors` metrics, the
`transform` worker phase, the `transform_failed` / `transform_skipped` tombstone reasons, "Known limitations".
New pipeline fields `tables`, `ops`, `filter`, `columns`, `route`, `on_transform_error`; none set means the
identity transform, which short-circuits (`Transform::is_identity()`).

**Design.**
- New crate `walle-transform` (`crates/transform`): `Transform::compile(config, route_fields)`, `Runner::apply`
  returning `Verdict` (`Deliver(Change)`, `Filtered(FilterReason)`, `Failed(TransformError)`). Modules: `glob`
  (schema-qualified globs, no per-call allocation), `columns` (projection, cached per namespace, table and
  schema version), `cel` (env, value conversion, load checks, evaluation), `lib`. The worker owns one runner per
  partition; the sinks see only `Change.route` (`#[serde(skip)]`, `Option<Arc<Route>>`).
- Order per change: tables, ops, filter, route, columns (R2). Filter and route see the change before projection
  (source names, every column); columns shape only what the sink receives.
- CEL: the `cel` crate 0.16.1 with the stdlib plus the strings, math, lists, sets, encoders and bindings
  extensions. The variable for the namespace is `schema` because CEL reserves `namespace` (R10). Variables are
  converted lazily, once per evaluation, only when read; text is borrowed from the change.
- Checking without a type checker (R1): syntax, declared variables (or macro-bound), registered functions.
  Result types are checked at evaluation and fail the change. Deferred: a shallow startup result-type check.
- Value mapping: `Decimal` to string, `Json` to maps/lists, `Timestamp*`/`Date` to timestamps in UTC, `Time` to a
  duration. `infinity`, `-infinity` and values outside chrono's range read as the strings `"infinity"` and
  `"-infinity"` (not null, which would satisfy `!= null` silently; a string fails timestamp comparisons loudly).
- Columns (R3, R7): key columns always stay (`exclude` naming one WARNs once per table and schema version);
  `rename` of a key column renames it everywhere; unknown schema with a matching rule fails with stage `columns`.
  A misspelled `exclude` name fails open (delivered unchanged, one WARN per partition and table version); the
  README says so.
- Empty `ops: []`, `tables.include: []`, a rule's `tables: []` and `include: []` are `CompileError`s (they match
  nothing; a pipeline that delivers nothing is a config mistake under no-silent-loss).
- Verdicts in the worker (R4, R6): filtered changes are committed past and counted in `walle.filtered` (reason
  `table`, `op`, `filter`); failed ones follow `on_transform_error`: `dead` parks dead with `last_error`
  `<stage>: <message>` (tombstone `transform_failed` under `at_most_once`), `skip` tombstones `transform_skipped`.
  Phase `transform` in `walle.worker.phase.duration`. WARNs are limited to one per minute per partition.
  The transform re-runs at redelivery of parked rows (a change the current config filters is removed from the
  parked store). `at_most_once` writes transform tombstones before the commit, so a crash duplicates one rather
  than losing it. Under `exactly_once` the same verdict helpers run before the pending-redelivery record is
  written; the redo order interleaves keys but keeps order per key. Park is `ON CONFLICT DO NOTHING`, so a redo
  parks nothing twice.
- Sinks (R5, R8): `SinkFactory::route_fields` declares them (kafka `topic`, `headers`; webhook `path`,
  `headers`; stdout none); an undeclared key is a startup error. Kafka rejects headers starting `walle-` and
  `traceparent`. Webhook rejects the headers `idempotency-key`, `traceparent`, `content-type`, a path without a
  leading `/`, or with `?`, `#`, `\`, dot segments (also percent-encoded), and checks the joined path stays under
  the base path. A webhook batch is split into consecutive runs of equal route, posted in order; a failed run
  fails the batch, so earlier runs can be delivered twice. The Kafka key stays the walle group key.
- The binary (`config.rs`, `run.rs`) compiles every pipeline's transform at load, so a bad expression stops
  startup, and logs one WARN per pipeline whose route reads `before`, `after` or `changed`
  (`Transform::route_reads_rows`): such a route can split one key across targets, and order across them is not
  kept.
- Known and deferred: `%5c`/`%2f` in a route path pass through; no iteration budget for CEL comprehensions;
  the `after` map build dominates filter cost (lazy row indexing could halve it); the projection cache never
  evicts old schema versions; table names containing `.` cannot be matched.

**Benchmark** (`cargo run -p walle-transform --release --example bench`; Apple M2 Pro, release build, 10-column
insert, 1,000,000 changes x 5 runs, median, 10,000 warm-up). Each figure includes the 478.6 ns the benchmark
spends cloning the change (`Runner::apply` takes it by value); the second column subtracts it.

| case | ns/change | without the clone |
|---|---|---|
| clone only | 478.6 | |
| identity | 501.7 | 23.1 |
| selects only (tables, ops) | 548.5 | 69.8 |
| filter on op and status | 1725.0 | 1246.3 |
| filter with endsWith and age | 2186.5 | 1707.8 |
| route topic | 1088.7 | 610.1 |
| exclude + rename | 764.6 | 285.9 |
| all together | 3434.8 | 2956.2 |

**Suites.**
- `crates/transform` unit tests (glob, columns, cel, verdicts); `crates/worker` tests for the verdict paths
  (log path, retry path, `at_most_once`, `exactly_once`); sink unit tests for route topic/headers/path.
- `crates/bin/walle/src/config.rs`: `example_config_is_valid` covers the filtered pipeline of `examples/walle.yaml`.
- E2E (`crates/bin/walle/tests/e2e.rs`, ignored, Docker): `e2e_tables_columns_and_filter_on_webhook`,
  `e2e_filter_error_dead_goes_to_dlq`, `e2e_filter_error_skip_tombstones`, `e2e_backfill_rows_pass_through_filter`,
  `e2e_kafka_route_topic_per_table_column`, `e2e_kafka_exactly_once_with_filter_delivers_kept_once`.

**Results** (at `daf3552`, after the final review's fix wave; Apple M2 Pro, Docker Desktop). `just ci` is green
(793 tests passed, 200 ignored) and `cargo check -p walle --no-default-features` builds.
`cargo test --workspace --no-fail-fast -- --ignored` has 200 tests (e2e 40, bench 1, log-sql backfills 10 /
conformance 42 / parking 37 / schemas 15, sink-kafka 11 + 15, source-postgres 5 + 14 + 4 + 6); each full run
takes about 5.3-5.6 minutes. The e2e binary (40 tests in parallel) takes 87-89 s.
- PG 17: 198/200. `due_run_len_caps_each_run` failed with the known `PortNotExposed` testkit panic, and
  `e2e_kafka_exactly_once_survives_repeated_kills` failed its chaos check "no aborted transaction" (840 records
  read uncommitted and read committed: no kill landed inside a transaction on that run), while all its delivery
  checks passed. This branch does not change that test. Both passed when run alone.
- PG 15: 198/200. `e2e_initial_snapshot_with_writes_from_before_the_first_start` failed with the known
  `SSLRequest: 0x48` port race. `e2e_discard_old_tombstones` saw 4 parked changes instead of 5. That was a
  race in the test, not the worker (fixed in `6696c6d`, details below).

**The `e2e_discard_old_tombstones` race (test-only, also on `main`).** The test waits for each change with a
poll that sums two separate reads, the parked list and then the tombstones. A `discard: old` purge that lands
between the two reads counts its victim twice: still parked in the first, tombstoned in the second. The worker
purges before it parks (`make_room`, then `park`), so that double count can reach `n` while change `n` is not
parked yet. The poll then returns early and the final read sees 4 parked changes, the newest missing. The
failure printed only the parked list; the tombstone count was not shown, so it was not 6.
- Evidence: with a delay between the poll's two reads plus a delay between the purge and the park, the test
  failed 3/3 with the same signature on this branch and 3/3 on `main` (`3e14227`). With the fix and the same
  delays it passed 3/3. Unmodified and alone, it passed 20/20 on `main` and 20/20 on the fixed branch.
- Fix: the poll also requires change `n` (the newest, which is never purged) to be in the parked read. The
  purge runs before the park, so it is then already visible to the tombstone read. No other test sums the two
  reads.

**Re-run after the fix** (`6696c6d`): `just ci` is green (793 passed, 200 ignored). `e2e_discard_old_tombstones`
passed on PG 15, 17 and 19. Full `--ignored` runs: PG 15 192/200 (8 `PortNotExposed` testkit panics), PG 17
199/200 (Kafka `conformance`: `create topic` admin timeout), PG 19 199/200 (`SSLRequest: 0x48` port race), in
5.6-6.5 minutes each. All 10 failures passed when run alone, and no containers were left. The flakes seen here are
fixed or diagnosed in "Flaky tests (2026-11-30)".
- PG 19: 200/200.
- Kafka suites: `crates/sinks/kafka` 11 exactly-once + 15 at-least-once tests (new: `route_topic_per_change`)
  passed in every run.
- No containers started by these runs were left (`docker ps -a`).

## Flaky tests (2026-11-30)

Plan: `docs/superpowers/plans/2026-11-30-flaky-tests.md` (root causes, owner rulings). Five flakes; four fixed,
one still open.

**Postgres start `PortNotExposed` / `SSLRequest: 0x48`.** Docker Desktop picks publish-all host ports inside
its VM from a range that overlaps the macOS ephemeral ports. If a host process holds the port on `0.0.0.0`, the
container runs with `"5432/tcp":[]` (24/24 in the repro); if it holds it on `127.0.0.1`, the host listener
answers (72/72; `0x48` is the `H` of HTTP). Not parallel load (96/96 clean without held ports), not the PG
version.
- Fix: shared allocator `crates/testkit/src/ports.rs` (20000..32000, one static across Postgres and Kafka).
  `PgContainer` uses `with_mapped_port`, checks that the mapping equals the chosen port and that an `SSLRequest`
  to the URL's host:port answers `N` or `S`, and retries up to 3 times on a fresh port with a log line. Failed
  starts are removed by label `walle.test.pg` (`crates/testkit/src/labelled.rs`, shared with Kafka). Startup
  timeout 120 s.
- Evidence: regression test `pg_ports` holds the ports Docker would pick next. The retry path is checked by
  code reading only: the allocator never hands out a held port, so no test forces it.

**Kafka restart "never answered: Connection reset by peer"** (Linux CI only; runs 46072628846 on PG 16 and
46084473659 on PG 15). Root cause not confirmed; candidates are a full disk (the first run predates the
free-disk step), a relaunch crash loop, and a slow restart. Owner ruling: diagnostics only, wait for the next
natural CI failure, no `ci.yml` changes.
- Shipped: the supervisor records `<epoch> exit <code>` in `/tmp/walle-broker.exits` and backs off 1 s after a
  run under 5 s (not after a requested stop). `restart()` fails within seconds after 2 exits since the restart
  ("broker exited N times since restart"). Every wait panic carries the elapsed time, stop duration, exits
  baseline (or "unreadable", with no crash-loop check), the exits file, `ls /tmp/walle-broker*`, `df`, and
  `docker logs --timestamps --tail 150` (stdout and stderr labelled).
- Evidence: `restart_reports_a_broker_that_cannot_start` (sink-kafka) was RED after 61 s with the CI message and
  is GREEN in about 1.2 s.

**Worker `retryable_failure_retries_in_order`** (1 in 60 binary runs locally). Test bug: the worker parks the
failed change and commits past it (documented `at_least_once`), and the test stopped at that commit, before the
retry redelivered. Fix: wait for the commit and for every change to be delivered. This test's retry is 300 ms.
Evidence: deterministic RED 3/3 before, 100/100 binary runs after.

**E2E `e2e_kafka_exactly_once_survives_repeated_kills` "no aborted transaction".** Test design: seeing an open
transaction did not mean the kill landed in one.
- Fix: the probe aborts the run as soon as it sees open records. After each kill, `open_transaction_records > 0`
  counts as landed. The test runs at least 6 rounds and up to 12 (owner ruling) while none landed and the writer
  is running, then asserts `landed >= 1`. All delivery assertions and `uncommitted > read_committed` are
  unchanged. `ROW_PAUSE` 50 to 100 ms so the writer (about 80-87 s) outlasts 12 rounds (2.8-6 s each); the test
  takes about 96 s instead of about 55 s.
- Evidence: 8 runs, each landed in round 6 or earlier. Landed per 6 rounds: 4, 3, 3, 4, 4 (50 ms) and 6, 5, 4
  (100 ms). About 40% of observed-open rounds still do not land (the abort takes effect at the next await).
  Rounds 7-12 never ran in practice.

**log-sql disk growth.** Each conformance test has its own container, removed with its volume on drop;
`log_154` is a process-wide counter. The outlier `old_and_new_epoch_appends_race_without_interleaving` grew to
about 720 MB (12 MB per iteration base plus 16 MB per iteration WAL).
- Fix: `PgContainer::drop_db` (`DROP DATABASE .. WITH (FORCE)`) after each iteration.
- Evidence: the data dir is flat at 55-58 MB, `base/` 23-25 MB. The `ENOSPC` seen on PG 18 in run 46072628846
  predates the free-disk step (the runner now has 40 G free at the start, 33 G at the end).

**Results** (at `01d103e`; Apple M2 Pro, Docker Desktop 29.9.3). `just ci` is green (794 passed, 0 failed, 202
ignored). `cargo test --workspace --no-fail-fast -- --ignored`: PG 15 202/202 (422 s), PG 17 202/202 (448 s),
PG 19 202/202 (685 s). Each version ran once (the plan said twice). No `PortNotExposed`, no `SSLRequest`
errors, no worker or EOS chaos failures, and `docker ps -a` shows no `walle.test.pg` or `walle.test.kafka`
containers left. The ignored count went from 200 to 202: new `pg_ports` (testkit) and
`restart_reports_a_broker_that_cannot_start` (sink-kafka).

**Open:** the Kafka restart flake. Read the diagnostics from the next CI failure and fix the cause.

**Kafka initial start "container is not ready: container startup timeout"** (Linux CI only; old-repo runs
46169054512 on PG 16, `eos_newer_session_fences_older`, and 46534912968 on PG 17,
`eos_kafka_outage_blocks_then_delivers_exactly_once`; both passed on re-run). Root cause not confirmed.
- What CI shows: the panic came from testcontainers' own start, which waited for the log line
  `Kafka Server started` under a 60 s startup timeout. The timer fired at 60.0 s, so the test's runtime was
  alive. The message said nothing about the container (no state, no logs). Both failures were the last test of
  the `exactly_once` binary, and each started when `eos_crash_mid_transaction_aborts_and_resumes_exactly`
  finished.
- Ruled out locally (Apple M2 Pro, Docker Desktop 29.9.3): CPU contention (16 brokers at `--cpus=0.05` each
  ready in at most 5.3 s; 320 starts at 0.3 CPU in 8-way parallel rounds, worst 1.3 s), parallel starts with
  libtest's shape (one current-thread runtime per test, 8 threads x 40 rounds, 320/320, worst 1.6 s), another
  runtime that stops polling while it holds testcontainers' shared Docker client (no stall), and the real
  `exactly_once` suite (8/8 runs). Several starts in *one* multi-thread runtime do hang, but because
  testcontainers' drop (`block_in_place` + `block_on`) wedges that runtime; even our own deadlines stop firing.
  That is an artifact of the harness, not CI's shape.
- Fix (`crates/testkit/src/kafka.rs`): readiness is our `ApiVersions` probe only (`WaitFor::Nothing`;
  testcontainers just creates and starts the container, `START_TIMEOUT` 60 s). A start timeout, or a broker
  that runs but does not answer within `READY_TIMEOUT` (60 s), is described, removed and retried on a fresh
  port, up to 3 attempts, each logged with its reason. The description for a timed-out start comes from the
  `docker` CLI by label (`labelled::describe_labelled`: status, exit code, OOM, start and finish times, port
  bindings, last 150 log lines per stream), so it does not depend on testcontainers' client. A broker that
  exits twice before answering fails the first start at once (the crash-loop check in
  `supervised::try_wait_until_answering` now also covers `Waiting::Start`, baseline 0, for Kafka and NATS),
  and so does any other Docker error.
- Evidence: `start_reports_a_broker_that_cannot_start` (sink-kafka; `KAFKA_LOG_RETENTION_MS=notanumber`) was
  RED with the CI message after 60.6 s and is GREEN in about 2 s, with the exits, time waited and the broker's
  `ConfigException`. `labelled::tests::describes_an_exited_container_by_label` (testkit, feature `kafka`) checks
  the CLI description. The retry after a start or answer timeout is checked by code reading only: nothing here
  makes Docker or the broker hang on demand.
- If it recurs, the panic now says which phase timed out and what the container was doing.
- Results: `just ci` green (1384 passed, 0 failed). `WALLE_TEST_PG=17 cargo test --workspace --no-fail-fast --
  --ignored`: 379 passed, 2 failed, neither from this change. `sasl_plain_authenticates`: Docker Hub answered
  401 when pulling `apache/kafka:4.3.2` (the new message said so). The NATS
  `atomic_restart_before_commit_is_not_stored_or_unknown` panicked with "no batch committed before the stop"
  (its own 100 ms head start; 3/3 alone afterwards; open). Sink-kafka `exactly_once` and `kafka` suites looped
  5 times each: all green, no start retries. No `walle.test.kafka` or `walle.test.pg` containers left.

## Packaging (plan 7, 2026-11-28)

Plan: `docs/superpowers/plans/2026-11-30-packaging.md`; the decisions and the execution record (rulings, deferred
minors) are in `2026-11-30-packaging-decisions.md`. User-facing: README "Deployment", "Admin listener and
Prometheus", "Stopping and exit codes". No push, tag, image or release was made; the GHCR package stays private.

**Design.**
- Readiness: `walle_core::health::Readiness` is a registry the readers and workers report to (`starting` until
  `run::run` has registered every component, then ready when all are; `set_shutting_down` on the first signal).
  A reader is ready while its pipeline runs and its apply slot exists, is active, has a `confirmed_flush_lsn` and
  its walsender is not still running `CREATE_REPLICATION_SLOT` (`pg_replication_slots` joined to
  `pg_stat_activity.query`, read-only, polled every 200 ms for the pipeline's whole life, changing only after two
  agreeing samples), a worker when every partition's committed offset is readable. The creating walsender shows the
  slot active and consistent until the command returns, then releases it until etl's `START_REPLICATION` (ms
  unloaded, 60+ ms under load): a sample there made `reader_not_ready_until_slot_is_consistent` flaky. Continuous,
  because etl retries a failed apply worker in-process after `table_error_retry_delay_ms` (10 s) without ending the
  pipeline, and nothing streams meanwhile. Each pipeline also waits (up to 60 s) for the slot to have no walsender
  before starting: etl fails a start on a slot in use (`InvalidState`, not retried), and after an in-process restart
  the previous pipeline's walsender can still hold it, which ended the run (a rare `reader_readiness_follows_restart`
  failure once readiness stopped being taken from that walsender).
- Admin listener (`crates/bin/walle/src/admin.rs`, axum): `admin.enabled` (default on) and `admin.listen` (default
  `0.0.0.0:9464`); `/livez`, `/readyz` (JSON body, `503` while starting or shutting down) and `/metrics`
  (`telemetry.prometheus`). Bound before telemetry starts, stopped before the telemetry flush. Not authenticated: internal only. The
  key `api` is reserved and rejected.
- Shutdown: first SIGTERM/SIGINT cancels and arms `shutdown_timeout` (top-level, default 25s, 1s to 10min); past it
  one ERROR and exit 1; a second signal exits 130. `WALLE_CONFIG` supplies `--config`; `--log-format json`.
- Operator commands: `walle check [--connect] [--json]` (read-only: `pg_catalog`, `pg_settings`,
  `pg_replication_slots`, `pg_publication_tables`, `_sqlx_migrations`; creates nothing, scrubs passwords and sink
  config strings), `walle describe [--connect] [--json]`, `walle health [--url] [--live] [--timeout]` (ignores
  proxy variables; `0`/`1`), `walle migrate [--dry-run] [--json]`.
- System-DB migrations: `system_db_migrations: auto|verify` (default `auto`), overridden by
  `WALLE_SYSTEM_DB_MIGRATIONS`. Both sets (`walle`, and etl's `etl`, 13 versions tracked by a hand-copied list with
  a Docker test that fails when the pin changes them) apply under one walle-owned advisory lock with a 120 s wait.
  Downgrade guard in both modes: unknown versions (migrated by a newer walle) or an edited checksum refuse to
  start. Forward-only; the upgrade procedure (stop all, back up after the stop, migrate or start with `auto`,
  start; rollback = roll forward or restore) is in README "Deployment".
- Image (`Dockerfile`): all Wolfi/Chainguard, every `FROM` pinned by digest, builder `wolfi-base` with `rustup`
  installing the pinned toolchain, runtime `glibc-dynamic`, user 65532, `WALLE_CONFIG=/etc/walle/walle.yaml`,
  `EXPOSE 9464`, no shell. A separate `tarball` stage builds the release binary on Debian bookworm (glibc 2.36), so
  tarballs run on Debian 12+/Ubuntu 22.04+; shipped binaries use `[profile.dist]` (thin LTO, stripped).
- Compose (`deploy/compose/`): Postgres + walle + webhook receiver; override file for a separate system DB; a
  `kafka` profile; a commented `migrate` one-shot; `smoke.sh` is `just compose-smoke`.
- Workflows: `ci.yml` (adds `deny`), `docker.yml` (image build, grype, weekly), `release.yml` (tag `v*`: version
  check, tarballs per arch, image by digest then manifest, draft GitHub release with `SHA256SUMS`). Per-job
  least-privilege permissions; pushing needs a tag ref or `main`; `WALLE_ARM64_RUNNER=emulated` is the owner's
  switch if hosted arm64 runners are unavailable. Third-party licenses via `cargo about` (`about.toml`, `about.hbs`,
  `licenses/C-LIBRARIES.md`); `deny.toml` allow-list equals `about.toml`'s.

**Helm design note (the chart is a later plan).** A `pre-install,pre-upgrade` hook Job runs `walle migrate`, and the
pods run with `WALLE_SYSTEM_DB_MIGRATIONS=verify`; an initContainer running `walle migrate` is the alternative; a
single-container (`--roles=all`) release keeps `auto`. One replica, `Recreate`, `terminationGracePeriodSeconds`
at least `shutdown_timeout` + 10 s, probes on the admin port.

**cargo-deny (owner decision, 2026-11-28).** `deny.toml` ignores RUSTSEC-2026-0543 (`chrono`) and RUSTSEC-2026-0542
(`humantime`), both "unmaintained, not a vulnerability; pulled in by etl and cel (and humantime used directly for
config durations), revisit when they move", and allows the git source `supabase/rust-postgres` (pinned by the etl
rev). `cargo deny check advisories licenses sources` passes (advisories, licenses, sources ok). The first release
still needs the owner's go-ahead for the first tag, and the `WALLE_ARM64_RUNNER` decision if hosted arm64 runners
are not available to this private repo.

**Behavior change: operator commands refuse pending migrations.** `walle dlq`, `walle backfill` and `walle schemas`
run a check-only migration gate (bounded at 10 s) and exit 1 with "run `walle migrate`" while the system DB has
pending migrations, instead of migrating it through their store's connect. On a fresh system DB, run `walle migrate`
(or start walle once with `auto`) first.

**Release guard.** The release `version` job refuses to publish when a release for the tag already exists, draft
included (a dispatch's draft release creates no git tag), and a dispatch also refuses a version whose tag exists.

**Measured.** Image 72.6 MB (72,574,142 B; 20.7 MB compressed; gate 80,000,000 B); Docker build arm64 about 3 m 15 s
partly warm, 1 m 00 s with one source line changed; portable tarball stage about 3 m cold; `dist` build 2 m 42 s
(+30 % over `release`) and 34,967,184 B (+2.6 %); grype `--only-fixed --fail-on high` found nothing.

**Results** (Apple M2 Pro, Docker Desktop, 2026-11-28). First verification (before the final-review fixes): PG 19
238/238, PG 17 236/238, PG 15 237/238; every failure was `e2e_sigterm_exits_cleanly` or
`e2e_sigterm_with_hung_sink_exits_by_deadline` ("receiver saw 0 of N changes"). Cause, found by the final review and
fixed: the reader set ready right after etl's `Pipeline::start`, which only spawns the apply worker, so a change
committed after `/readyz` turned 200 but before the slot existed was never streamed (the same window existed for
users on a first start); and the binary test harness named its temp config files by a clock that macOS reads in
microseconds, so parallel spawns collided. Readiness now waits until the apply slot is active with a
`confirmed_flush_lsn`, and the harness binds the admin port 0, reads the bound address from the child's log, names
files by a counter and prints the child's output on failure. After the fixes: `just ci` green twice (866 passed,
0 failed, 241 ignored); `--ignored` (241 tests) PG 17 241/241 twice, PG 15 241/241 and 240/241 (the known testkit
`PortNotExposed` flake in `e2e_kafka_exactly_once_with_filter_delivers_kept_once`, passed alone); the three
`e2e_sigterm_*` tests passed in every run; `just compose-smoke` passed (an insert right after ready reached the
webhook). `just docker` 4 m 18 s (image 72,574,142 B, user 65532); `just docker-smoke`, `just docker-scan` (no
findings), `just lint-actions`, `just licenses` and `just deny` pass.

## Management API (plan 8a, 2026-12-01)

Plan: `docs/superpowers/plans/2026-12-01-management-api.md`; the decisions (D1 to D25, revision 2 holds the owner's
answers) are in `2026-12-01-management-api-decisions.md`, and the execution record (rulings, deviations, deferred
minors) in `.superpowers/sdd/2026-12-01-management-api/progress.md`. User-facing: README "Management API" and its
"Known limitations" entry. No push, tag, image or release was made.

**Design.**
- Crate `crates/api` (`walle-api`): the HTTP layer (axum, `utoipa` 6 with `utoipa-axum`), authentication,
  authorization, audit, rate limits, its own DTOs, the OpenAPI document and an `ops` module that `walle dlq` and
  `walle backfill` now share with the API. The binary depends on it, never the reverse; `walle-core` has no
  `utoipa`. New store traits (`AuditStore`, `InstanceRegistry`, `ControlStore`) follow the existing pattern (trait in
  `walle-core`, Postgres in `walle-log-sql`, in-memory plus conformance suite in `walle-testkit`).
- Listener: opt-in (`api` section and the `api` role), default `127.0.0.1:8464`, its own pool
  `system_db_pool.api` (`log.partitions + 4`; it holds one tail reader per partition). `--roles=api` alone runs the migration gate and the heartbeat. Stop: one bound,
  `walle_api::server::STOP_TIMEOUT` (2 s), for plain HTTP (the binary's timeout) and TLS (axum-server's graceful
  drain) alike; tail streams are cancelled first.
- Request path, outermost first: request id, sensitive headers, trace span and `http.server.request.duration`,
  problem errors, 64 KiB body limit, CORS (when on), the browser guard (loopback `Host` under `none`; JSON content
  type and own-or-allowed `Origin` for unsafe methods), authentication (the chain `none` | `tokens` | `proxy`,
  inside the 30 s timeout, with the per-peer auth-failure limiter), then the handler, which authorizes once through
  `ApiContext` (the `Authorizer` trait, `RoleAuthorizer` by default). `every_route_has_an_action` walks the
  generated document against `authz::ROUTES`. Unknown paths answer `401` before `404` to unauthenticated callers.
- Mutations go through `ApiContext::mutate`: authorize, rate limit, audit `started` row (a failed insert refuses
  with `503`), then the operation and the audit result in a spawned task in the request span, so a disconnect or
  timeout cannot leave a committed change audited as `started`.
- Tokens: `walle.<id>.<secret>`, Argon2id at the crate defaults, a dummy verify for unknown ids, a 5-minute cache of
  1,024 entries keyed by blake3, verifications capped at one per CPU; `walle token create`. Proxy: headers trusted
  only from `trusted_cidrs` (IPv4-mapped peers normalized; mapped CIDR entries refused; catch-alls need
  `allow_any_peer`), a forged user header from elsewhere is `401` even with a valid token (`Authenticator::veto`),
  colliding header names refused.
- `data:read` is never implied by a role. Without it DLQ reads omit `last_error`, `key` and `change`
  (`x-walle-redacted`); `error_kind` and `error_status` (migration 0012) are always shown.
- Status: every process heartbeats into `walle.instances` (5 s; stale 30 s; deleted on clean stop or after 1 h stale)
  with readiness, the config digest (blake3 of `describe --json`), slot stats from its readers, counter totals from
  an internal SDK `ManualReader` (built even without telemetry) and the pauses its workers observe. Rates are 60 s
  differences of the totals; log lag is read on request with a 2 s cache.
- Pause: `walle.pipeline_controls` plus `NOTIFY walle_control` in one transaction; each worker process holds one
  `LISTEN` (replaced on a reconnect error) and polls every 4 s (`CONTROL_POLL`). Workers gate before the log read and
  at the top of the tick; an in-flight batch finishes. The response and status carry `backlog` and the growth
  warning (D19 revision 2). Plan 8a had no log size limit; plan 10 bounds a paused pipeline's backlog with
  `backlog` limits and builds the warning from them (see "Log retention (plan 10)" below).
- Tail: one hub per process (a reader per partition while a stream is open, stopping 30 s after the last), a bounded
  broadcast of `api.tail.buffer` (1,024), `event: lagged` with an upper-bound `dropped`, `max_streams` 8 and
  `max_duration` 1 h, no resume.
- CORS off by default (exact origins, GET/POST, no credentials, `*` refused). TLS through axum-server with the
  aws-lc-rs provider, read once at startup. JSON body rejections map to `400` problems.
- Migrations `0010_audit`, `0011_instances`, `0012_parked_error_kind`, `0013_pipeline_controls` (forward-only; the
  plan text had 0012 and 0013 the other way round).

**Owner decisions (revision 2).** `data:read` not implied by admin; the full `last_error` behind `data:read`
(viewers get kind and status); no `/sinks` collection (sink nested in each pipeline); the reader is not paused;
the long-pause cost surfaced in the response, status and docs; the remote CLI later (8c, generated from
`openapi.json`).

**Rulings worth remembering.** `info.version` is the crate version, so a version bump needs `just openapi` (the
release step regenerates it). A non-walle `Authorization` header stays rejected under `[tokens, proxy]`. The
per-peer auth-failure budget is shared by every client behind a proxy. The own-origin check is a literal
`scheme://Host` match; `cors.allowed_origins` is the escape hatch behind a Host-rewriting proxy. `::/0` with
`allow_any_peer` does not match IPv4 peers (documented: list `0.0.0.0/0` too). The TLS drain equals the binary's
2 s bound.

**Notes for 8b (D11).** OIDC through `openidconnect` 4.1 with a small adapter on walle's reqwest 0.13 (not its
`reqwest` feature, which would add reqwest 0.12); sessions with `tower-sessions` 0.15 and
`tower-sessions-sqlx-store` 0.16, the store's table created by a walle migration so the downgrade guard covers it;
`cookie` at least 0.18.3 (RUSTSEC-2026-0594); not `axum-login`. Cookie CSRF: the D4 guard plus a per-session token
header. OIDC is one more `Authenticator`; the chain, `Principal` and `Authorizer` stay. Re-check maintenance of
these crates when 8b starts.

**Measured.** Telemetry-off overhead of the always-on SDK meter (Task 6 gate, 2 %): bench median 81,450 rows/s
before and 92,996 after (`--rows 1000000 --writers 8 --batch 1000 --partitions 16 --repeat 3`), at load 5 to 20, so
read as "no measurable overhead"; a quiet-machine re-run is still open for the final review.
**Results** (Apple M2 Pro, Docker Desktop, 2026-11-29, Task 13). `just ci` green twice (1,075 passed, 0 failed, 270
ignored; 67 s, then 42 s warm). `cargo test --workspace -- --ignored` on PG 17: 270/270 in 7 m 40 s. PG 15 and 19
are run by the controller after the final review. `just deny` (advisories, licenses, sources ok), `just licenses`
and `just lint-actions` pass. `just docker` 1 m 24 s (warm cache); `just compose-smoke` passes in the default, the
`kafka` profile and the separate-DB variants, and now also lists the pipelines with the demo token and checks a
tokenless request gets `401`.
**Image size (final fix wave).** The image had gone over its 80,000,000 B gate: 80,419,599 B (plan 7:
72,574,142 B), with the `dist` binary at 45,469,808 B (plan 7: 34,967,184 B). `codegen-units = 1` in
`[profile.dist]` brought the Linux `dist` binary to 36,033,168 B (-20.8 %) and the image to 69,145,943 B, so
`just docker-smoke` passes and the gate stays at 80 MB. Cost: a cold `cargo build --profile dist -p walle --locked`
on the M2 Pro took 132 s instead of 120 s (+10 %); the macOS binary went from 40,366,512 to 32,257,072 B.
`panic = "abort"` was not used (unwinding is relied on). The growth since plan 7 was not broken down per crate
(`cargo bloat` is not installed); the reviewer found no duplicate TLS provider and attributes most of it to
walle-api's own code.


## Web UI and OIDC (plan 8b, 2026-12-02)

Plan: `docs/superpowers/plans/2026-12-02-ui.md`; the decisions (D1 to D28, revision 2 holds the owner's answers and
revision 3 the Unlicense ruling) are in `2026-12-02-ui-decisions.md`, and the execution record (rulings, deviations,
deferred minors) in `.superpowers/sdd/2026-12-02-ui/progress.md`. User-facing: README "Web UI", "OIDC sign-in" and the
"Web UI and OIDC sign-in" entry of "Known limitations". Screenshots: `docs/screenshots/`. No push, tag, image or
release was made.

**Design.**
- `ui/` (repository root): the bun project. React 19, Vite 8, TanStack Router (code-based route tree) and Query,
  Tailwind 4, `openapi-fetch` over types generated from `openapi.json` (`src/api/*.gen.ts`, committed, drift-checked by
  `just ui-check` and the CI `ui` job), `eventsource-parser` for the tail (fetch, not `EventSource`: it needs the
  statuses and a clean abort). No chart library: one SVG sparkline over the rate history the open page collected.
  Native `<dialog>` instead of Radix Dialog, Popover, DropdownMenu and Select, because they inject `<style>` through
  react-remove-scroll and break the CSP.
- `crates/ui` (`walle-ui`): embeds `ui/dist` with rust-embed and serves it: ETag from the SHA-256, `304`, `.br` when
  accepted, `/assets/` immutable and the rest `no-cache`, SPA fallback only for `GET`/`HEAD` with `Accept: text/html`
  outside `/assets/`, the CSP of D4 and the other security headers on every response. `build.rs` writes
  `$OUT_DIR/assets.rs` with a literal `#[folder]` path (see rulings), falls back to a committed placeholder page when
  `ui/dist/index.html` is missing, and fails under `WALLE_UI_REQUIRE_DIST=1`. Feature `ui` of `walle` is on by default;
  `--no-default-features --features kafka` leaves the UI code out.
- `walle-api`: `app::router` joins `/api/v1`, `/auth/*` (outside OpenAPI) and the UI fallback under one browser guard.
  `session.rs` (`tower-sessions` 0.15 `private`, `PostgresStore` on `walle.sessions`, migration `0014_sessions`),
  `auth/session.rs` (`SessionAuthenticator`, first in the chain when `api.session` is set), `oidc/` (`openidconnect`
  4.1 through a small `AsyncHttpClient` adapter on walle's reqwest 0.13: `provider`, `flow`, `claims`, `http`),
  `routes/auth.rs`. `PrincipalKind::Oidc`, `Principal.session { csrf_token, expires_at, max_age_at }`.
- Sessions: server-side, encrypted `HttpOnly`, `Strict` cookie (`__Host-walle_session`, or `walle_session` without
  `Secure`); idle 1 h, max age 12 h; role recomputed from the groups on every request; a new id at each sign-in; the
  CSRF token in `x-walle-csrf`, compared as blake3 hashes. OIDC: PKCE S256, `state`, `nonce`, the flow in its own `Lax`
  cookie, a `200` meta-refresh landing page (a `302` would drop the `Strict` cookie on the first request), discovery
  and JWKS in the background with a re-fetch on an unknown `kid` (once per 60 s), RP-initiated logout.
- Packaging: a `ui` stage in the Dockerfile (Wolfi's `bun=1.4.5-r0`, pinned), `WALLE_UI_REQUIRE_DIST=1` in `build`, `portable`
  and the release builds, CI jobs `ui` and `ui-e2e` (`needs: ui`), compose `oidc` profile with Dex and
  `api.session` in the default config, `deploy/image-ui-smoke.sh`, `deploy/ui-e2e.sh`.
- Tests: Vitest with happy-dom (forks pool), Rust tests with a fake IdP (a committed test RSA key, plus a rotated one),
  Docker tests against a real Dex (`walle_testkit::dex`), and the Playwright suite: every page, light and dark, at
  1280 px and 375 px, with axe and a `securitypolicyviolation` guard on every test.

**Owner decisions (revision 2, and 3).**
- One plan for the whole UI; the `ui` feature on by default with the placeholder, and release builds fail without the
  real UI (D1, D3).
- Token sign-in exchanges the token for a server session; the token is never stored in the browser (D8).
- Sessions idle 1 h, max age 12 h, both configurable, no refresh tokens; a `Lax` flow cookie; a user whose groups map
  to no role is refused and audited `denied` (D9, D10, D13).
- No audit page in 8b; root only, no sub-path (D18, D19). `deny.toml` ignores RUSTSEC-2023-0071 (`rsa` 0.9 through
  `openidconnect`: walle only verifies signatures) with the reason (D25).
- **bun exclusively** (D27): no pnpm, npm, npx or Node CLI anywhere, not in the justfile, CI, the Dockerfile or the
  docs. Tools run as `bun --bun x <tool>` and scripts are `.ts` files.
- **Ultracite on Biome** (D28), as a preset only: `ui/biome.json` is written by hand and `ultracite init` is never run.
- **Unlicense is allowed** for bundled JS (revision 3, 2026-11-29). First needed by `isbot` 5.2.4, a TanStack Router
  dependency used only for SSR; the gate in `ui/scripts/licenses.ts` and D5 were amended.

**Rulings worth remembering.**
- R1: a task that changes `openapi.json` also runs `bun run gen:api` and commits `ui/src/api/*.gen.ts`, or the drift
  check fails. R2: the browser guard moved from `openapi::router` to `app::router`; guard tests go through the latter.
  R3: Task 4 made minimal `/sign-in` and `/signed-out` stubs so the 401 redirect had a target. R4: the Dex digest
  lives in `walle_testkit::dex::IMAGE` and is copied verbatim into compose and `ui/e2e/stack.ts`; `just ui-e2e` fails
  unless the three agree. R5: the screenshots are taken by the controller with the browser preview tools.
- R6: Biome 2.6.9 does not accept `extends` inside `overrides`; `ui/e2e/biome.json` (`root: false`) extends
  `ultracite/biome/playwright`.
- rust-embed's `interpolate-folder-path` pulls `option-ext` (MPL-2.0), so it is not used: `build.rs` writes the literal
  folder path and `include!`s it, which keeps the license allow-list unchanged.
- The flow cookie is `Path=/`, not `/auth/callback`: browsers reject `__Host-` cookies with any other path.
- The `iat` check (a future `iat` beyond 60 s of skew is refused) and `azp` are done by walle, since openidconnect
  checks neither; the whole callback has a 20 s deadline so a slow provider is an audited refusal, not an unaudited drop.
- The `issuer` is kept as written and compared byte for byte (a trailing `/` matters).
- The compose issuer is `http://dex.localhost:5556/dex`, not `localhost`: browsers resolve `*.localhost` to loopback,
  and compose gives the Dex service that name as a network alias, so the browser and the walle container read one
  issuer. Compose sets `cookie_secure: false`, since plain HTTP on a non-loopback listener would otherwise get a
  `Secure` cookie the browser drops.
- A viewer without `data:read` sees no Tail tab (D17), so the "tail explains" case of the e2e spec asserts no tab, no
  `/tail` request and a `data:read` note on the DLQ tab.
- `PrincipalKind` gained `oidc`; a token session keeps kind `token`. `openapi.json` gained `SessionView`.
- Final review ruling: a `401` without credentials (no `Authorization`, no decryptable session cookie) and a session
  refused only for its idle or `max_age` expiry are counted in `walle.api.auth.failures` but not charged to the
  per-peer failure limit (`AuthFailure::charged`); a signed-out browser loading the UI sent enough of them to hit `429`.
  Bad tokens, forged or undecryptable cookies (`AuthOutcome::Unreadable`) and revoked tokens stay charged.

**Bugs the end-to-end suite found** (Task 15's fix commit, all fixed):
1. *Every Postgres-backed session ended on its first request.* The binary links `etl`, which turns on
   `serde_json/arbitrary_precision`; `rmp_serde` then writes a JSON number as a one-element array of its text, and
   reading it back failed, so `/api/v1/me` answered `401` right after any sign-in. The API tests used the in-memory
   store, and the Docker session test was built without the feature, so nothing caught it. Fix: `issued_at` and the
   `walle.expires_at` key are decimal text; the regression test builds `walle-api` with `arbitrary_precision` as the
   binary does (a dev-dependency).
2. *Backfill cancel answered `415`.* The bodyless `POST` carried no `Content-Type`, and the guard wants
   `application/json` on every unsafe request. The UI client now sets it.
3. *The overview overflowed 375 px by 263 px*: an automatic grid column widened by a long connection line (`grid-cols-1`).
4. *Dex sign-out answered `400 Unregistered post_logout_redirect_uri`*: `postLogoutRedirectURIs` was missing in the Dex
   configs (compose and e2e). The testkit's Dex config has the same gap; its test does not follow the logout redirect,
   so it was left.
No CSP violation and no axe violation was found in the UI itself.

**Open for the first CI run.** `bun --bun x playwright install --with-deps chromium` fails on the development machine
(bun 1.3.10: `Failed to download Chrome for Testing`); the local runs used a cached Chromium through
`WALLE_E2E_CHROMIUM`. The `ui-e2e` job uses bun 1.4.5 and has not run on a runner. If the install fails there, install
a Chromium from the runner's package manager and set `WALLE_E2E_CHROMIUM`; nothing else changes. Record the outcome
here. Likewise `setup-bun`'s `bun-version-file: ui/package.json` is untested on a runner, and the amd64 image size is
measured only by `docker.yml`.

Pending before the first release: bump the workspace version to 0.1.0-alpha.1 (the owner's release scheme 0.1.0-alpha.N); the UI and API show whatever the binary reports. `just openapi` must be rerun after the bump (info.version).

**Deferred minors** (not fixed; see the ledger for each): the sign-out audit order, a stored session that fails to
decode being treated as an outage, `walle.audit` rows for OIDC errors carrying `{}` params, the dialog focus restore
under StrictMode, and the UI items listed per task. Fixed in the final review (report:
`.superpowers/sdd/2026-12-02-ui/final-fix-report.md`): the startup cookie logs and warnings, `allow_http` with a
non-loopback `http` `redirect_url` (now refused unless `cookie_secure: false`), and the callback's JSON `503` (now a
landing page). Kept on purpose: without `ui/dist`, `crates/ui/build.rs` watches all of `ui/` (Cargo has no
non-recursive watch, and watching the missing `ui/dist/index.html` makes walle-ui dirty on every build).

**Measured.** (Apple M2 Pro, Docker Desktop, 2026-11-29, Task 16, head `c73df29` plus the docs commit.)
- `just ci` green twice: 1,171 passed, 0 failed, 275 ignored; 56 s, then 46 s (warm). `just ui-check` green: 28 test
  files, 158 tests, licenses 95 packages (10 s, warm). `just ui-e2e` green: 38 passed (1.7 min Playwright; 117 s with the
  build), run with `WALLE_E2E_CHROMIUM` set to the cached Chrome for Testing 1254, since `playwright install chromium`
  still fails under bun 1.3.10.
- `cargo test --workspace -- --ignored` on PG 17: 275 passed, 0 failed, 841 s (14 min). `just deny` ok, `just licenses`
  ok (31 s), `just lint-actions` ok, `just docker` 215 s (warm), `just docker-smoke` 202 s, `just docker-scan` no
  vulnerabilities (123 s), `just compose-smoke` 17 s and `just compose-smoke --profile oidc` 13 s, both pass.
- **Image:** 73,951,900 B (arm64; gate 80,000,000; plan 8a: 69,145,943, so +4.8 MB). The Linux `dist` binary is 39,114,624 B
  against 36,098,944 B on `main` (`9b67376`, the merge base): +3,015,680 B (+8.4 %), the UI assets (about 0.7 MB), OIDC
  crypto and the session code.
- **Bundle:** initial JS 153,250 B gzip of 180,000; CSS 6,751 B gzip of 25,000; `dist` raw 588,414 B of 1,500,000 (the budget
  script's count; 702,312 B with `THIRD-PARTY-LICENSES.txt`, and 862,259 B on disk with the `.br` copies).
- Two false starts, for the record: the first `just ci` runs failed on tests that read the docs (the
  `examples/walle.yaml` `api` block must equal the defaults, and the README `api` block parses with `${ENV}` left
  unexpanded, so a `session.key` there must be real base64); the docs were changed to fit, not the tests. The first
  `--ignored` run died on a transient Docker Hub `401` pulling `apache/kafka-native` and passed on the rerun.

## NATS sink (plan 9, 2026-12-03)

Plan: `docs/superpowers/plans/2026-12-03-nats-sink.md` (design, owner rulings D1 to D18 in
`2026-12-03-nats-sink-decisions.md`). User-facing: README "NATS sink", the two `walle.nats.*` metrics, "Known
limitations" → NATS sink. Per-task reports and the ledger: `.superpowers/sdd/2026-12-03-nats-sink/`.

**Design.**
- Crate `walle-sink-nats` (`crates/sinks/nats`), registered by the binary behind the default-on `nats` feature.
  `async-nats` 0.53.0 pinned (one version in `Cargo.lock`, `ring` dropped); one lazy connection per pipeline, built
  at the first delivery, so `build` never touches the network.
- Capabilities: `at_most_once`, `at_least_once` and `exactly_once`, per-message outcomes. Header constants moved
  to `walle_core::payload` and are shared with Kafka; the payload is byte-identical to the Kafka value.
- `at_least_once` and `at_most_once`: one JetStream publish per change with `Nats-Msg-Id` (hex of the
  idempotency key) and, when `stream` is set, `Nats-Expected-Stream`, at most `max_in_flight` acks outstanding.
  **Ruling T4-a: per-key stop-and-wait.** A key's next change of a batch is published only after the previous one
  was acked; different keys are pipelined. Why: after a reconnect `async-nats` resends queued publishes while the
  lost write buffer is gone; with `Nats-Msg-Id` dedup the resent later changes stay ahead of the lost one and the key's
  stored final state is stale. Cost: a key with *k* changes in a batch takes *k* round trips (500 changes of one
  key: 160 to 400 ms locally). The alternative is dropping `Nats-Msg-Id` (D3), the owner's call.
  `at_most_once` has the same path and no parking; its residual is that a publish whose ack timed out can still be
  sent by the client after a reconnect and land behind a later change of its key.
- `exactly_once` (`NatsTransactionalSink`): one JetStream atomic batch per `write` (data messages in order, the
  offset marker last with `Nats-Batch-Commit: 1` and `Nats-Expected-Last-Subject-Sequence: L`), hand-written
  protocol in `atomic.rs` (D7: covered by `atomic_*` and the `eos_conformance` suite).
  - Marker subject `{offsets_prefix}.{pipeline}.{partition}`, payload `{"v":1,"kind":"commit"|"fence",
    "next","seq","epoch"}`. `open` writes a `fence` marker that moves the subject's last sequence past the older
    session's *L*, which then fails with 10071 (`Fenced`). Consumers must filter out `walle.offsets.>`.
  - **Owner ruling D1.** `open` is fatal (the worker stops with `SinkOpen`) unless: server >= 2.12.1 (a 2.12.1
    pre-release counts as older); `allow_atomic` and not `persist_mode: async`; one stream binds the template
    pattern and `walle.offsets.<pipeline>.*`. `walle check --connect` reports the same.
  - 98 bytes per message are reserved for the batch headers (`BATCH_HEADER_OVERHEAD`) in the size checks.
  - Marker loss (stream retention or a purge) takes the existing "no *K*" path: the worker starts at *W* with a
    warning, and at most one batch can be stored twice.
- Core: `SinkFactory::check` (optional hook) feeds `walle check --connect`; the findings are `connect`,
  `jetstream`, `stream`, `duplicate_window` and, under `exactly_once`, `exactly_once`.
- Telemetry: `walle.nats.duplicates{stream}` and `walle.nats.connection.events{event}`
  (`NatsMetrics`, `crates/telemetry`); `run` wires the sink with the telemetry meter.
- Testkit: `walle_testkit::nats` (one labelled container per test, the server process restarted inside a
  supervisor, never the container; `crates/testkit/src/supervised.rs` is the shared harness) and TLS fixtures in
  `crates/testkit/fixtures/nats`.
- Compose: profile `nats` (`nats:2.15.3-alpine`, one-shot `nats-init` from `natsio/nats-box:0.20.2` creating stream
  `CDC`, `walle.nats.yaml`). CI: the docker job pulls `nats:2.15.3-alpine`; no CI test uses nats-box.
- `deny.toml` ignores RUSTSEC-2026-0620 (ruling T1-a): `curve25519-dalek` 4.1.3 comes through `nkeys` (NKey and
  credentials auth); the affected AVX-512 backend is only compiled on nightly, walle builds on stable, and walle only
  signs the server's nonce with its own seed. Revisit when `nkeys` moves to `curve25519-dalek` 5, or drop NKey/creds auth.

**Suites** (ignored, Docker; one container per test; Apple M2 Pro, Docker Desktop). Wall time is the test's
completion time with the whole target running in parallel from one start (so a sum would overstate); ranges over
3 runs of the final code.
- `crates/sinks/nats/tests/nats.rs` (25 tests, whole suite 6.2 to 6.5 s):

| test | time |
|---|---|
| `auth_credentials_file` | 1.8 to 2.8 s |
| `auth_nkey` | 1.0 to 2.7 s |
| `auth_token` | 1.8 to 3.4 s |
| `auth_user_password` | 2.0 to 3.2 s |
| `conformance` | 1.1 to 3.1 s |
| `discard_new_full_stream_is_retryable` | 1.5 to 1.8 s |
| `duplicate_within_window_is_deduped_after_is_stored` | 3.4 to 3.7 s |
| `expected_stream_mismatch_is_fatal` | 2.0 to 2.6 s |
| `hot_key_batch_is_delivered_in_order` | 3.3 to 3.7 s (deliver 357 to 405 ms) |
| `illegal_token_change_fails_alone` | 1.3 to 3.0 s |
| `mtls_client_certificate` | 2.3 to 3.1 s |
| `mtls_without_client_cert_is_retryable` | 2.3 to 2.7 s |
| `no_stream_is_retryable` | 1.9 to 2.9 s |
| `outage_is_retryable_then_recovers` | 5.1 to 5.6 s |
| `payload_over_max_payload_is_fatal` | 1.0 to 3.3 s |
| `per_key_order_on_one_subject` | 3.6 to 3.8 s |
| `permission_violation_is_retryable` | 3.4 to 3.5 s |
| `record_shape` | 1.4 to 1.7 s |
| `restart_with_acks_outstanding_loses_nothing_acked` | 6.0 to 6.2 s |
| `route_subject_and_headers` | 1.9 to 2.5 s |
| `stream_max_msg_size_is_fatal` | 1.6 to 2.8 s |
| `template_routes_per_table` | 1.5 to 2.9 s |
| `tls_with_custom_ca` | 2.2 to 3.2 s |
| `traceparent_header_inside_sampled_span` | 2.9 to 3.3 s |
| `wrong_password_is_retryable` | 3.0 to 3.2 s |

- `crates/sinks/nats/tests/exactly_once.rs` (8 `atomic_*` tests, 11.5 s as a set, mostly the 10 s
  `atomic_abandoned_batch_is_invisible`; 10 `eos_*` tests, 3.2 to 3.9 s as a set, the last three runs of
  the final code). The tests are `atomic_commit_is_visible_at_once`, `atomic_single_message_batch_commits`,
  `atomic_two_message_batch_commits`, `atomic_single_message_commit_without_reply_is_unknown`,
  `atomic_abandoned_batch_is_invisible`, `atomic_expected_last_subject_sequence_fences`,
  `atomic_on_stream_without_allow_atomic_is_server_error`, `atomic_restart_before_commit_is_not_stored_or_unknown`,
  and `eos_conformance`, `eos_subject_outside_stream_is_rejected_alone`, `eos_oversize_change_is_rejected_alone`,
  `eos_change_at_the_size_limit_commits`, `eos_open_requires_allow_atomic`, `eos_open_requires_offsets_subject_bound`,
  `eos_open_with_foreign_message_on_marker_subject_is_fatal`, `eos_restart_mid_write_resolves_by_reopen`,
  `eos_marker_purged_reports_nothing`, `eos_record_shape_matches_at_least_once`. The single-test times were
  not recorded per test (set times above).
- `crates/sinks/nats/tests/check.rs` (5 tests, 0.8 s): stream settings, warns without a stream, fails without
  `allow_atomic`, exactly_once ok and missing offsets stream, short `duplicate_window`.
- `crates/bin/walle/tests/e2e.rs`, `e2e_nats_*` (6 tests, 16.3 to 16.4 s in parallel; alone: at_least_once 6.1 s,
  outage 9.9 s, exactly_once_delivers 5.0 s, route 4.4 s, repeated kills 15.3 s, refuses_to_start about 2 s).

**Results.** `eos_open_requires_async_persist_mode` could not be written:
nats 2.15.3 refuses to create an atomic stream with async persistence (10052), so that check is defensive and covered by a
unit test only.

**Deferred.**
- `create_stream` (walle never creates streams; owner D4).
- Escaping of illegal names in subjects (owner D5, a possible later item; a CEL `route.subject` can encode names).
- `ws://` and `wss://` servers (ruling T1-b: no `websockets` feature).
- A core-NATS fire-and-forget mode (D2), and a header-only metadata variant (no JSON payload).
- KV-based offsets; `jetstream-extra` once it tracks the current `async-nats`.
- Minors from the ledger: invalid auth detection depends on serde's wording; TLS branch of `connect_options` has no unit test; test
  temp dir keyed by pid; `op_name` and the walle header block duplicate Kafka's `record.rs`; `encoded_len` test is
  near-tautological; `data-encoding` is not alphabetical in the root `Cargo.toml`; an unreadable creds file is retried
  forever under at_least_once (every connect error is Retryable in `deliver`); `testing::read_all` skips every
  `get_raw_message` error; `EARLIER_KEY_FAILED` is duplicated from Kafka (move to core); the stop pid race (pre-existing
  in the Kafka harness) and `start_again` docs; a well-formed foreign marker is trusted (`Nats-Batch-Id` is not checked);
  `global_meter` is duplicated in `txn.rs` and `sink.rs`; `stop_after` is a parameter of the always-compiled
  `publish_atomic_with`; an invalid NATS config gives a second Fail labelled `connect` in `check`; `check --connect` runs
  pipelines sequentially (10 s each when unreachable); no test rejecting an undeclared nats route field;
  `examples/walle.yaml` spacing.
- Fixed by the final review's fix wave (`b02ed77`): template literal parts are validated at parse; the stream lookup log
  runs off the delivery path; the `Conn::get` doc and README errors row; a test that the factory records into its meter.

**Verification** (Task 8, head after the docs commit; the full `--ignored` suite on PG 15, 17 and 19 is the controller's).
- `just ci`: 1,250 passed, 0 failed, 332 ignored. `cargo deny check advisories licenses sources`: ok.
  `cargo +1.95 check --workspace` and `cargo check -p walle --no-default-features`: ok.
- Compose profile `nats` with `WALLE_CONFIG_FILE=walle.nats.yaml` on a rebuilt `walle:dev`: all services healthy, one
  insert into `orders` produced one message on `cdc.main.public.orders` in stream `CDC` (with `Nats-Msg-Id`,
  `Nats-Expected-Stream` and the walle headers); `down -v` left nothing. Note: `nats stream view` needs a terminal; use
  `stream subjects` and `stream get`.
- After the fix wave (`b02ed77`): `just ci` 1,252 passed, 0 failed, 332 ignored; `cargo +1.95 check --workspace --locked`
  and `cargo deny check advisories licenses sources`: ok.
- Full `cargo test --workspace --locked --no-fail-fast -- --ignored` (Apple M2 Pro, Docker Desktop 29.9.3): PG 17
  332/332 in 478 s, PG 15 332/332 in 488 s, PG 19 332/332 in 482 s, one run each; no test containers left.


## Log retention (plan 10, 2026-12-04)

Plan: `docs/superpowers/plans/2026-12-04-log-retention.md`; the decisions (D1 to D13, revision 2 holds the owner's
rulings) are in `2026-12-04-log-retention-decisions.md`, the execution record (rulings, deferred minors, task reports)
in `.superpowers/sdd/2026-12-04-log-retention/`. User-facing: README "Log retention and backlog limits" and its entries
in "Known limitations". No push, tag, image or release was made.

**Design.**
- Retention: a janitor per process with the `reader` or `worker` role (`crates/bin/walle/src/janitor.rs`). Each tick
  (`log.retention.interval`, 1 s) it reads usage in one query, publishes the block state to the process's readers
  (`AppendGate`, a `watch` channel in `walle-core::emit`), raises floors, trims, vacuums and judges orphans. Trims, floor
  raises and the vacuum take advisory try-locks (D2): no leader. Migration `0015_log_retention`.
- Mechanism (D1): batched `DELETE` from the stored log start (`walle.log_starts`, not the head row, so appends never wait),
  bounded by `min over groups of max(committed, floor)` and by `keep`, plus the janitor's `VACUUM (SKIP_LOCKED)
  walle.log_batches` under a session try-lock. Native partitioning with `DROP` was measured and rejected (DDL and
  `ACCESS EXCLUSIVE` on the hot path: append p99 1.6 s; segments and a schema rewrite); revisit it only if the system DB
  shares a cluster with a source at very high throughput, where DELETE's WAL (+15 to 19 %) is also decoded by that
  source's walsender.
- Byte accounting: `log_batches.start_byte` and `log_heads.next_byte`, written by the append that holds the head row, so
  a backlog's bytes are one index probe per group and partition. `Truncated` is detected in Rust from a gap before the
  first batch the existing `read` returns.
- Limits (D6): per pipeline on its backlog (`max_messages`, `max_bytes`, `max_age`), default `log.backlog` overridable per
  field by `pipelines[].backlog` (omitted inherits, `null` removes). Defaults (D11): `max_bytes 10GiB`, `discard: block`,
  `keep 0s`, `interval 1s`, `batch 5000`, `vacuum_every 5s`, `orphan_grace 24h`.
- `discard: old` (D9, D10): the janitor raises `log_floors`; the worker, on `LogError::Truncated`, reads its floor, records
  a `skipped` range in `walle.log_discards` and commits the floor (under `exactly_once` an empty sink transaction with
  `SinkCommit { next: floor }`). A truncation no floor explains stops the partition with `WorkerError::LogTruncated`. The
  skip is recorded before its commit: a crash between them records it twice, never zero times.
- Orphans (D4, owner ruling): from heartbeats that now carry each instance's pipeline ids; first-seen is stored in
  `walle.log_orphans`; forgotten after `log.orphan_grace` with an audit record (actor `walle`, kind `system`) or by
  `walle log forget-group` (kind `cli`). Nothing is judged orphaned when no non-stale instance is listed (the last judged
  orphans stay reported). Orphans never block (execution ruling in D4): they hold retention until forgotten. An older
  worker-only process still running after the upgrade reports no pipelines, so a group configured only on it can start
  its grace (24 h). `forget-group` also refuses a pipeline a running instance has.
- Visibility (D12): metrics `walle.log.{size,entries,age,orphans,trimmed.*,trim.duration,vacuum.duration,floor.raised,
  orphans.forgotten,discarded}` and `walle.backlog.*`; `GET /api/v1/log`, `GET /api/v1/pipelines/{id}/discards`,
  `PipelineStatus.backlog`, `SourceStatus.blocked`; `/readyz` `blocked` body field; `walle log status|forget-group`;
  `walle check --connect` (every group's backlog, warns at 80 %, fails while blocked, lists orphans); `walle describe`; UI log card, backlog panel,
  discards table, pause dialog with the pipeline's limits. Gauges are identical across janitors: aggregate with `max`.
- Smaller items (D13): the test-port allocator is cross-process (a lock file per port, `File::try_lock`); every log line is
  masked by a writer under the fmt layer, percent-encodings are masked in lower case and the OTLP config has a redacting
  `Debug`. Spans over OTLP are not masked: a `tracing` event inside a span is exported as a span event (README "Known
  limitations").

**Decisions that are not obvious.**
- **D7 `block` stops every source, for now.** Partitions are shared by all sources, so stopping only the pipeline's own
  source bounds nothing. The cost: one stuck pipeline with `block` stops every source and their WALs are retained on each.
  **Later redesign: per-source log namespaces** (a source's own partition range), which would let a block stop only one
  source; that changes the log layout and needs its own plan.
- **Task 1 probe (the condition for D7).** PG 17 with `wal_sender_timeout = 10s`: the gate closed after 1,000 rows and 5,000
  single-row inserts ran over 180 s (about 18 timeout periods). The walsender pid never changed, there were no reader
  restarts and no WARN or ERROR, `confirmed_flush_lsn` stayed put, and after release all 6,000 rows arrived exactly once, in
  order. Probable mechanism (not verified): etl keeps answering keepalives while its write is blocked. Postgres server logs
  were not captured. The test is `e2e_reader_blocked` (about 3.5 min, ignored).
- **D8**: a blocked instance stays ready; `/readyz` has a `blocked` body field, and the WARN repeats every 60 s.
- Block resumes at the first tick under the limits (no hysteresis); a failed usage read keeps the last state (fails closed);
  the gate opens for good if its sender is dropped, so the janitor owns the sender for the life of the process and its early
  exit is a fatal run error.
- `keep` trims only the leading run of batches older than it (`created_at` is not monotone in offset order). `forget_group`
  waits for an in-flight floor raise. The janitor shares the process's worker pool, so a long `VACUUM` holds one of its
  connections. The `skipped` row is the exact loss; `floor_raised` is the intent and can overstate it.
- A discard counts log entries of every source before the pipeline's table, op and CEL filters (D10).

**Measurements.**
- Chaos test `retention_never_loses_needed_entries_under_chaos` (`crates/bin/walle/tests/retention_chaos.rs`, Docker,
  ignored): two janitors, three workers (flaky `at_least_once`, `exactly_once`, one paused 30 s under `block`), 8 writers,
  one kill every 5 to 10 s (10 to 13 per run). 6 of 6 runs passed in 94 to 101 s with 168k to 265k changes, and a mutant
  that turned the paused pipeline's policy into `discard: old` failed it ("paused pipeline lost 12240 entries of 0").
- `walle-bench --retention on|off` (1M rows, 8 writers, batch 1000, 16 partitions, 3 alternating pairs, load 4.7 to 10.5):
  delivered rows/s ranged 75k to 113k with identical settings (about +-15 %). Over the runs at load 6 or below: median
  90,229 rows/s off vs 83,375 on (-7.6 %); 94,957 with `interval 5s` (+5.2 %); 97,981 with `250ms` (+8.6 %); append p99
  231.5 ms off vs 428.5 ms on (+85 %, bimodal: 220 to 245 or 420 to 630 ms in every variant, off included); read p99
  20.06 vs 21.29 ms (+6 %). **The 2 % and 10 % gate is inconclusive**; no default was changed. A quiet-host rerun can use
  `--retention-interval`.
- Paced run (20k rows/s, 200 s): `log_batches` table + TOAST 1.6 to 3.3 MiB with retention on (dead tuples in the hundreds to
  low thousands) against 16 to 108 MiB, growing, with it off; append p99 21 ms vs 33 ms. D1's earlier figure (97 MB flat
  against 430 MB with autovacuum alone, 20k offsets retained per partition) used a retained window; with `keep: 0s` and
  keeping-up workers the live data is nearly nothing, so a size-to-live ratio is not meaningful there.
- The plan 8a 2 % telemetry gate re-run (Task 12, base 085d382 vs head with `--retention off`): 3 of 18 runs under load 6,
  pooled medians 97,878 (base) vs 90,602 (head) rows/s (-7.4 %), pairs -0.1 %, -6.3 % and +4.4 %. Inconclusive, fallback not
  applied; the head also carries plan 10's other changes. The gate is still open for a quiet machine or CI runner.
- Verification at b5bfde2, after the final review's fix wave (Apple M2 Pro, Docker Desktop; load 4–17 throughout): `just ci`
  green (1,369 passed, 0 failed, 379 ignored; 50 s warm); `cargo deny check` ok (advisories, bans, licenses, sources);
  `just ui-check` green (95 UI licenses allowed); `just docker-smoke` green (302 s). `cargo test --workspace --no-fail-fast
  -- --ignored`: PG 17 379/379 (772 s), PG 15 379/379 (744 s), PG 19 379/379 (744 s), each run once, no failures.
- Final review (whole branch): no way found for retention to delete an entry a lease-holding worker needs, nor an
  unrecorded skip. Fix wave: `forget-group` refuses pipelines running on other instances; orphaned groups never block
  (execution ruling in the decisions doc, D4); `walle log status`/`check` list every group's backlog; the live tail jumps
  over a trimmed range with a `lagged` event; VACUUM runs in its own task (a panic still fails the run); `orphan_grace`
  ≤ 365d; OTLP endpoint redaction strips userinfo up to the last `@`; backlog probes bounded by the log start.

**Screenshots.** `docs/screenshots` predate plan 10: the overview, pipeline and mobile shots do not show the log card,
backlog panel or discards table (Task 8 skipped the refresh, and Task 13 did not redo it: it is a compose-and-browser job,
not a cheap one). Refresh them with the demo compose and the browser preview tools when convenient.

**Deferred.**
- Per-source log namespaces (above); `walle pipeline rewind <id> --to <time>` (needs `keep`); native partitioning with `DROP`
  (above).
- A quiet-machine run of both gates (above).
- Minors from the ledger are in `progress.md` (port lock files are never cleaned; `redact_endpoint` and unencoded userinfo;
  chaos test janitor restart swallows a panic; `--retention-batch` ignored with `--retention off`; the pre-existing unused
  `BatchOutcome` import warning in the Kafka sink).

## Distributed mode (plan 12a, 2026-12-06)

Plan: `docs/superpowers/plans/2026-12-06-distributed-mode.md`; the decisions (D1 to D14, revision 2 holds the owner's
approval of all of them) and the execution record (rulings R1 to R12, deviations, parked minors) are in
`2026-12-06-distributed-mode-decisions.md`; the task briefs and reports are in
`.superpowers/sdd/2026-12-06-distributed-mode/`. User-facing: the site's `concepts/scaling.md`, the Kubernetes "A
distributed layout" (`site/examples/k8s/distributed.yaml`), Upgrades "Single to distributed, and back", Tuning "System DB
connections", Monitoring "Cluster metrics" and the "Distributed mode" list in Known limitations. No push, tag, image or
release was made. Sub-plans 12b (Helm), 12c (per-source log namespaces) and 12d (JetStream `LogStore`) are outlined at the end
of the plan, not built.

**Design.**
- `cluster.mode: single | distributed` (default `single`; `lease_ttl 10s`, `renew_interval 2s`, `safety_margin 2s`;
  `renew_interval * 3 <= lease_ttl`, `safety_margin >= lease_ttl / 10`, `lease_ttl - safety_margin >= 2 * renew_interval`). `single` is today's behaviour: no lease or member rows (asserted), no coordinator, static
  partitions, newest-wins fencing, immediate restarts, no new telemetry attributes or `/readyz` fields, and an unchanged config
  digest for a config without `cluster`. A mode guard refuses a start beside a live instance in the other mode (a crashed
  single-mode process delays a distributed start until its heartbeat is stale, 30 s).
- Leases (D3): `walle.leases` and `walle.members` (migration `0016_cluster`), on the system DB's clock. Names: `reader:<source>`
  and `partition:<pipeline>:<n>`. An epoch is `greatest(stored + 1, unix millis, floor + 1)` where the floor is the highest epoch
  recorded in `writer_epochs` or `consumer_offsets`, so epochs only rise, across modes and across loss of the lease table.
  Single mode's epoch became `max(local millis, max recorded epoch + 1)` (R1) so a switch back is not fenced.
- Guards (D4): a holder's deadline is `t_send + lease_ttl - safety_margin` on its monotonic clock; every sink call, commit, park,
  tombstone, redelivery record and append checks it, and sink calls race `guard.lost()`. Safety does not rest on this: a stale
  holder's commits are fenced by `claim`, its parking writes by D14 (`OwnerFence`, owner-fenced in both modes), its appends by
  writer epochs and its exactly-once transactions by the sink session.
- Coordinator (`walle-core::cluster::coordinator`): one per process, one renewal round trip per `renew_interval` (sooner on a
  release, join or leave through `LISTEN walle_cluster`), balanced sticky assignment (`assign`: quotas `floor(P/M)` or `ceil(P/M)`,
  rendezvous hashing, property-tested; an item whose eligible members are all full goes to its best eligible member anyway, so
  none is stranded), readers sticky (a live leader never gives a source back). A stop withdraws the memberships first
  (`LeaseStore::withdraw`), so the others take released items at once. Items whose task is still
  stopping are not re-acquired until it acknowledges, or for `lease_ttl`. Guards are adopted by one consumer (a CAS fresh,
  adopted, abandoned; R5), so a lease granted as the stop fires is handed back at once.
- Workers (D5): `Assignment::Static` (the old list) or `Leased`. A leased partition runs `claim` (join plus the epoch fence) before
  any sink open; a lost partition stops and `relinquish`es; fatal partition errors halt the partition (backoff 30 s to 5 min)
  instead of the process. Maintenance (`purge_oldest`, `expire_dead`) runs on every held partition, guard-checked (R4, amends D5).
- Readers (D6, D7): a `ReaderSupervisor` per source: standby until granted the lease, then fence `reader:<src>` and
  `backfill:<src>`, start the source (slot resume, position dedupe), run its backfills. Takeover with `takeover_terminate`:
  `pg_terminate_backend` of the slot's stale walsender after the same pid held it for `lease_ttl` of holding the lease. Busy slot
  retries back off 1 s to 30 s; the slot wait is max(60 s, `lease_ttl` + 5 s); persistent busy halts the source (60 s +
  2 `lease_ttl`, 180 s without takeover). `/readyz` is 200 for a standby and carries `role_state`.
- Visibility (D11): metrics `walle.cluster.{members,leases.held,lease.events,rebalance.duration,renew.duration,config_drift,
  partition.halted}` and `walle.reader.leader`, spans `cluster.acquire`, `cluster.release` and `walle.partition`, resource
  attribute `service.instance.id` (distributed only); `GET /api/v1/cluster`, `SourceStatus.leader` and `standbys`,
  `PipelineStatus.assignment`; UI cluster card, source leader, assignment table; `walle cluster status [--json]`;
  `walle check --connect` cluster finding.

**Decisions that are not obvious.**
- **D1 Postgres log first.** The coordination layer is needed for any backend; the Postgres log keeps every guarantee's existing
  proof. JetStream is 12d, Kafka only on demand. The ceiling is the system DB's write rate.
- **D2 two paths.** Single mode keeps today's code; the only single-path changes are the mode guard read, the epoch floor and D14's
  fenced parking writes (which also close plan 5b's overlapping-instances duplicate).
- **R4 maintenance on every held partition.** D5's "partition 0 only" let the parked store grow unbounded while partition 0 was
  halted or unheld.
- **R5 adoption CAS.** The first design left a lease granted in the coordinator's last tick orphaned at stop: the drain renewed it
  for up to 20 s. Stops now take 23 to 156 ms.
- **Busy-slot and takeover rules (R6)** are state kept across runs, because a `lease_ttl` of 60 s or more otherwise never reaches
  its terminate point; "busy" needs a start that never streamed, with an escalation backstop.
- **Backfill `fail` is fenced in SQL (R7).** `chunk_done` kept a guard check only, until plan 17 fenced every write of the
  backfill manager (its decisions file, "Execution record").
- **The residual (D4).** Under `at_least_once` a stalled holder's already-sent sink request can reorder one key after a
  takeover; walle cannot bound the sink side. Exactly-once has none. 7 chaos runs did not observe it.
- **The mutant (R10).** Dropping only the pre-deliver check survives the chaos test (two other defences cover it); dropping all
  three fails it with 24 D10 violations.
- **The system DB must run at READ COMMITTED.** The fenced statements are single statements relying on it; under stricter levels a
  race is a serialization error (safe, noisy).
- **`/readyz` is not leadership.** A standby is ready (D6), and the reader lease is taken before etl creates the slot, so a test
  that inserts after `ready` and `held` can write before the slot exists. Tests wait for `role_state: leader`.
- **Connections.** +3 per process in distributed mode (coordinator pool of 2 plus a listener). Seven processes overflowed the default
  `max_connections` of 100 in the chaos test; the system DB there ran with 400.
- **The coordinator shares `stop`** (it drains for 4/5 of `shutdown_timeout`), otherwise a still-balancing coordinator re-acquires
  what its own item just released.

**Suites** (all Docker tests `#[ignore]`; PG 17 unless noted; laptop, Apple M2 Pro, Docker Desktop).
- Unit and testkit (in `just ci`): `assign` property tests, lease conformance for `MemoryLeases`, coordinator tests on a paused
  clock, leased worker supervision on `MemoryLog`/`MemoryLeases`, the D10 order checkers, run.rs and `cluster status` units.
- `leases_postgres` 16 tests, `instances_postgres` 7, log-sql suites 55/49/24 on PG 15 and 19 (Task 4).
- `reader_failover` (5 tests), `worker_handover` (4 tests; 62 to 72 s parallel, 83 to 90 s sequential), distributed e2e
  (8 tests), whole `e2e` suite 66 passed in 244 s (Task 8).
- `distributed_chaos` (`crates/bin/walle/tests/distributed_chaos.rs`, Kafka feature): 2 readers, 3 workers, 1 API, an
  `at_least_once` webhook pipeline (2 % random 500s) and an `exactly_once` Kafka pipeline, 8 writers, 120 s of load (about 37k
  changes), a kill, stall (`SIGSTOP` for `lease_ttl` + 3 s), join or leave every 5 to 10 s (15 to 17 events). 7 of 7 runs passed
  (5 on PG 17, one each on 15 and 19), 143 to 159 s each including container start, 0 D10 violations, 0 exactly-once violations,
  0 duplicate log entries. `WALLE_CHAOS_SEED` replays a run; process logs are kept in `$TMPDIR`.

**Measurements** (PG 17, laptop, Docker Desktop; `lease_ttl 5s`, `renew_interval 1s`, `safety_margin 1s`; indicative).
- Reader killed (`kill -9`): standby leading and streaming in 5.7 s. Reader SIGTERM: 0.5 to 0.8 s. Stalled reader (`SIGSTOP`), stale
  walsender terminated: 10.6 s.
- Worker killed: partitions held by others in 4.3 to 5.5 s (bound `lease_ttl + renew_interval + 5 s` = 11 s). Worker SIGTERM:
  partitions moved in about 25 ms; the worker's own stop took 23 to 156 ms. Scale out to 3 workers balanced 0.8 to 0.95 s after
  the first spawn.
- No duplicates at all in the worker-handover webhook runs (10.7k to 14k deliveries equal to distinct changes).

**Scale-out bench: deferred, host not quiet.** `walle-bench` gained `--distributed`, `--workers <n>` (n walle instances in the
bench process, each with its own instance id, coordinator and leases; more than 1 needs `--distributed`, and the bench's own system
DB then runs with `max_connections=400`) and `--receiver-latency-ms <ms>` (delays every receiver response; the receiver's p50 and
p99 stay commit-to-arrival). Without `--distributed` and with one worker the bench is unchanged. The planned matrix (500k rows,
16 partitions, 20 ms receiver latency, workers 1/2/4, `--repeat 3`) was not completed: the 1-minute load was 19 right after the
build, 2.7 to 2.9 when two runs started, then 3.8, so the remaining 7 of 9 runs were skipped by the load gate. Not results, only
what two gated runs printed (1 run each, 20 ms): 1 worker 72,158 rows/s delivered, 2 workers 68,457 rows/s; no scale-out visible,
and the unpaced burst is limited by the log append path (about 70k rows/s into the log in both), not the sink delay. A sink-bound
measurement wants a larger `--receiver-latency-ms` or a paced run on a quiet machine, with a wait between runs.

**Verification** (final).

Run at HEAD of the branch before the docs commit (Apple M2 Pro, Docker Desktop; the host was shared with other sessions, load
5 to 127, which matters for the PG 15 row):

| Check | Result | Time |
| --- | --- | --- |
| `just ci` (fmt, clippy `-D warnings`, tests) | green | 154 s |
| `cargo deny check advisories licenses sources` | ok | 3 s |
| `cargo +1.95 check --workspace --locked` | ok | 80 s |
| `just ui-check` | green (95 UI licenses allowed) | 9 s |
| `just docs-check` (lint, schema, coverage, build, links) | green (71 pages) | 10 s |
| kubeconform `-strict` on `site/examples/k8s` (pinned CI image) | 9 resources valid | seconds |
| `cargo test --workspace --no-fail-fast -- --ignored`, PG 17 | 432 passed, 0 failed | 1,080 s |
| same, PG 19 | 432 passed, 0 failed | 1,078 s |
| same, PG 15 | first run 415 passed, 17 failed (load average up to 127: `walle never became ready`, a Kafka/NATS outage test and `prune_only_stale`, whose 500 ms prune window is wall-clock); the four failing targets rerun alone: 67 + 7 + 11 + 17 passed, 0 failed | 2,386 s, rerun 316 s |

`prune_only_stale` (`instances_conformance.rs`) heartbeats, then expects a 500 ms prune to leave a just-refreshed instance alone,
so it fails when the host stalls for half a second; it predates plan 12a. No product failure appeared on any version.

**Final review fix wave** (R12 in the decisions file; eight fixes, each with a test that failed first). Verified after it:
`just ci` green (149 s), coordinator suite 5 of 5 runs, `walle-worker` tests, `just ui-check` and `just docs-check` green;
PG 17: `leases_postgres` 17 passed (the new `withdraw` check included), `reader_failover` 5 and `worker_handover` 4 passed
(90 s), one `distributed_chaos` run passed (143 s, 16 events, 37,760 changes, 0 violations).

**Deferred.**
- The Helm chart (12b), per-source log namespaces (12c), the JetStream `LogStore` (12d), all outlined at the end of the plan.
- The scale-out measurement on a quiet host (above).
- Network partitions made with a proxy (toxiproxy) between a member and the system DB; `SIGSTOP` models the dangerous case and is
  tested.
- A separate backfiller deployment (D7: backfills follow the reader leader; `--roles=backfiller` adds nothing).
- Abandoning a FRESH guard lost while running: today it waits `lease_ttl` in the pending gate before the item is re-acquired (R5
  handles only the stop).
- An `AdoptedGuard` type, so that `adopt()` before use is enforced at compile time.
- Source primary failover (PG 17 failover slots) stays out of scope (v1.0 roadmap).
- The parked minors of each task are listed in the decisions file's execution record.

## Delivery fencing (plan 12a-F, 2026-12-07)

Plan: `docs/superpowers/plans/2026-12-07-delivery-fencing.md`; task briefs, reports and rulings are in
`.superpowers/sdd/2026-12-07-delivery-fencing/`. User-facing: the site's `concepts/delivery.md` ("Per-key order and stale
deliveries"), `concepts/scaling.md` ("The residual"), the webhook, Kafka and NATS sink pages and Known limitations. Branch
`claude/plan-12-zombie-delivery`; nothing was pushed, tagged or released.

**Root cause.** CI run 46774154053 (`integration (15)`, seed 1796169554983031715): worker-5.1 was stopped for 9 s (more than
`lease_ttl` 6 s) in the middle of a webhook POST. worker-1.1 took the partition, replayed from the committed offset and delivered
the newer versions of the keys; at SIGCONT the receiver got worker-5.1's older request, so the next normal delivery looked
out of order. The guard race worked (the partition task saw the loss and dropped its sink-call future, nothing was committed or
parked). But reqwest/hyper write a request on the connection task, so dropping the `send()` future cancels a request only if
hyper has not started writing it; a started write finishes on its own. A probe (8 MiB body, server pausing after 64 KiB) showed
the complete request arriving 1.7 s after the future was dropped.

**Fix.**
- `Delivery { pipeline, partition, epoch, offsets, fence }` and `DeliveryFence` in `walle-core`
  (`Delivery::fencing(i)` gives the per-change `Fencing` and its headers, shared by the sinks); `Sink::deliver_fenced` and
  `SinkSession::write_fenced` (defaults call `deliver`/`write`, so other sinks are unchanged). The worker passes the partition's
  lease guard as the fence on every sink call (log, retry, per-key split, at-most-once, exactly-once), in single mode an
  always-valid fence and the process epoch.
- Webhook: an explicit `Content-Length` and a body streamed in 64 KiB chunks. Before each chunk, the last included, the body asks
  the caller's future (which holds the fence) for approval over a rendezvous channel; a refusal, or a caller that was dropped,
  ends the body with an error, hyper aborts the request and closes the connection. The receiver never sees a complete request.
  `reqwest` gets its `stream` feature (R2).
- Kafka and NATS `at_least_once`: the fence is checked right before each produce/publish; the first invalid answer makes that
  change and every unsent one `Retryable`. Kafka `exactly_once` checks per record and aborts the transaction (`Retry`); NATS
  `exactly_once` checks once before the atomic batch.
- Every delivery carries `walle-pipeline`, `walle-partition` and `walle-epoch` (all three sinks) and every change `offset`
  (payload v1, additive, after `position`); stdout prints `offset` too. Without a delivery context the bytes are today's (golden
  tests unchanged; the config digest is unchanged). **Fencing scope (final review I-1):** partition leases are per pipeline,
  so an epoch is comparable only within (`walle-pipeline`, `walle-partition`); apply-by-offset is keyed by (`walle-pipeline`,
  source + namespace + table + primary key), since offsets are per log partition and shared by every source and pipeline.
  Without `walle-pipeline`, two pipelines posting to one receiver had genuine deliveries rejected (webhook 409 -> dead-parked).
- Kafka `exactly_once`: when the fence is invalid at the end of a failed batch, the outcome is `Retry` even if an earlier record
  failed fatally (was `Rejected`), so a worker that lost its partition never dead-parks a change.
- The `walle-` prefix is reserved on the webhook like on Kafka and NATS: a configured header with it fails at startup, a route
  header with it fails the batch fatally; route headers `content-length`, `transfer-encoding`, `host` and `connection` are
  rejected too, and the same deny-list (with `idempotency-key`, `traceparent`, `content-type`) applies to config headers at
  startup. User-visible: a config that set such a webhook header no longer loads (none of the examples did). Under an invalid
  fence a request builder error stays fatal.
- Chaos test: the receiver fences (rejects with 409 a lower epoch per (pipeline, partition)), stale requests are counted and printed, and a
  classifier (`classify_out_of_run`) labels out-of-run deliveries as stale duplicates or genuine violations; only genuine ones fail.

**Residuals.** A webhook request whose last chunk was handed to the HTTP stack before the loss can complete late (hyper buffers
about 448 KiB; the kernel's buffers add to that). Records already in librdkafka or async-nats buffers before the loss can still be
flushed after a resume. Any such delivery is a stale duplicate (nothing lost or invented) that a receiver rejecting by epoch, or
applying by offset, drops. A 409 makes the stale owner's sink fail fatally; it then tries to park, which its guard and the owner
fence refuse, so nothing changes, and a receiver scoped by (pipeline, partition) never answers the new owner 409. The fence is
checked per 64 KiB chunk, so a body of at most 64 KiB is checked once, before it is sent, and a request whose chunks were all
approved before a freeze can still complete (pinned by `fence_lost_before_the_last_chunk_aborts_after_it_completes`, a
chaos-sized ~240 KB body).

**Upgrade notes.** Additive: the `walle-pipeline`, `walle-partition` and `walle-epoch` headers and payload v1's `offset` (payload
v1 consumers must ignore unknown fields; fields may be added). Deliveries grow by about 60 bytes of headers (more with a long
pipeline id) and about 15 bytes per change, so a change just under NATS `max_payload`/header limits or Kafka
`message.max.bytes` can now be rejected. Webhook config headers that walle sets now stop startup. In the site's
`operations/upgrades.md`.

**Rulings** (progress.md). R1: the leased regression test lives in the webhook crate's tests, with dev-dependencies on
`walle-worker` and `walle-testkit`. R2: reqwest's `stream` feature is allowed. Task 5: the mutant requirement is met by the
genuine-order mutant B; removing self-fencing now only yields stale lower-epoch duplicates that the fencing receiver rejects.

**Chaos test coverage limit and mutants** (PG 17, one run each, local, reverted).
- A (plan 12a's mutant: drop the loop-top check, the pre-deliver check and the race): passes, 0 stale, 0 genuine, because the
  webhook's own per-chunk fence still aborts the stalled owner's request.
- A+ (A and an always-valid delivery fence): passes with 10 stale requests (3,398 changes) rejected with 409; the classifier
  found 3,398 stale duplicates and 0 genuine; plain D10 over the raw requests would have failed.
- B (the batch handed to `deliver_fenced` reversed): fails as it must, `key 1: delivery 105 is version 134 after 104 ... neither
  the next version nor a replay`, at the check over accepted requests.
- Coverage limit: B stops the run at the accepted-request check, so the (3b) check of the raw arrivals did not run under B; its
  genuine path is covered by unit tests (`common::stale_classification`), not by a live mutant. The raw log sits behind the
  fence, so (3b) has little live power: a stale request only reaches the test if a stall lands mid-request, and A+ may show 0
  stale on another seed. The self-fencing mutants no longer fail the test, by design.

**Verification** (task 6).
- `just ci` green (59 s, 114 test binaries ok); `cargo deny check advisories licenses sources` ok; `cargo +1.95 check
  --workspace --locked` ok; `just ui-check` and `just docs-check` green.
- `cargo test --workspace --no-fail-fast -- --ignored`, one version at a time: PG 17 437 passed, 0 failed (1,058 s); PG 19 437
  passed, 0 failed (1,096 s); PG 15 435 passed, 2 failed (1,779 s, a slower host: `e2e` took 467 s against 234 s on 17). The two
  failures were `notifier_failure_falls_back_to_polling` (append took 620 ms against a 500 ms bound) and
  `notify_coalesces_and_reaches_other_process` (no wake within 200 ms), both timing bounds in `walle-log-sql`'s
  `conformance_postgres`; each passed alone on PG 15 (4.0 s and 5.2 s). A load flake of the harness, not of this change.
- Chaos test, 0 stale and 0 genuine in every run: PG 17 (in the suite) seed 1796203956561969000, 14 events, 37,736 changes;
  PG 19 (in the suite) seed 1796205028535882000, 16 events, 37,824 changes; PG 15 in the suite seed 1796206155954486000, 14
  events, 34,824 changes; and five looped runs on PG 15: seeds 1796207965720304000 (16 events, 37,824 changes),
  1796208110551426000 (16, 37,760), 1796208254801842000 (15, 37,760), 1796208399518015000 (16, 37,824), 1796208548847650000
  (16, 37,768). No stale request reached the receiver in any of the 8 runs (all 0 rejected with 409), so the stall-mid-request
  window was not observed again. The CI case is **narrowed, not covered**: the webhook regression test shows a stall mid-body is
  aborted, but a request whose chunks were all approved before the freeze (any body of at most 64 KiB, or the tail of a larger
  one) can still complete late; only a fencing receiver drops it.
- The experimental label on distributed mode is **removed**: the chaos test passed every run on PG 15 (6), 17 (1) and 19 (1).

**Deferred.** A live test of a late Kafka/NATS flush after a resume (no fake client; the produce/publish fence is tested
without a broker and with real ones); a second mutant that turns off the zombie's claim or commit fencing.


## Helm chart (plan 12b, 2026-12-08)

Plan: `docs/superpowers/plans/2026-12-08-helm-chart.md`; decisions H1 to H18 (all approved) in
`docs/superpowers/plans/2026-12-08-helm-chart-decisions.md`; task briefs, reports, rulings and review diffs are in
`.superpowers/sdd/2026-12-08-helm-chart/`. User-facing: the site's `deployment/helm.md` (guide) and `deployment/helm-values.md`
(generated), `kubernetes.mdx`, `operations/{migrations,upgrades,tuning,monitoring}.md`. Branch `claude/plan-12b-helm-be9a48`;
nothing was pushed, tagged or released.

**Design.** `deploy/helm/walle` (no dependencies, no bundled Postgres). `mode: single` is one Deployment with `--roles=all`,
`Recreate`, migrations `auto`; `mode: distributed` is a Deployment per role (`reader`, `worker`, `api`) with `RollingUpdate`
(1 surge, 0 unavailable), a PDB each, a default hostname topology spread and `cluster.mode: distributed` in the config. The
config is `config` (map) or `configYaml` (text), merged with chart-owned keys (`cluster.mode`, `admin.*`, `api.listen`,
`shutdown_timeout`, `telemetry.prometheus`) into a ConfigMap; a conflicting user value fails the render. Secrets are env vars
only (`secrets.existingSecret` through `envFrom`, `extraEnv`, `extraEnvFrom`, or `secrets.create` for development).
`migrations.strategy` is `auto` (single default), `hook` (distributed default; a `pre-install,pre-upgrade` Job with its own
ConfigMap and Secret copies at weight -10) or `initContainer`; the last two run the pods with
`WALLE_SYSTEM_DB_MIGRATIONS=verify`. Probes on the admin port (`/livez`, `/readyz`). Optional: HPA (worker, api), Ingress,
HTTPRoute, NetworkPolicy, PodMonitor, ServiceMonitor. `values.schema.json` rejects unknown keys (role blocks list the pod override
keys explicitly) and `reader.autoscaling`.

**Decisions that are not obvious.**
- **H2, the migration guard.** Helm runs `pre-upgrade` hooks while the old pods still run, and nothing stopped walle from migrating
  under them. `walle migrate --require-stopped` (plan Task 1, SQL liveness read of `walle.instances`, not the parsed report) applies
  nothing and exits 1 when migrations are pending and an instance heartbeat is younger than 30 s; with nothing pending it exits 0.
  The chart passes it by default (`migrations.requireStopped`) and adds `suspend` (every Deployment at 0). The upgrade across
  migrations is `helm upgrade --namespace <ns> --version <old> -f my-values.yaml --set suspend=true`, `kubectl wait --namespace <ns> --for=delete pod -l
  app.kubernetes.io/name=walle,app.kubernetes.io/instance=<release>` (without the namespace it finds no pods and the backup runs while walle does; helm returns before pods finish stopping), back up,
  `helm upgrade --namespace <ns> --version <new> -f my-values.yaml --set suspend=false` (the values file again, since `--reuse-values` keeps old
  defaults across versions; from a source checkout `git checkout` the revisions, `--version` is ignored); a forgotten suspend fails the hook and changes nothing. With `initContainer` the rollout
  waits on failing init containers, so suspend there too. The check-then-apply is not a lock (a start between the two is possible).
- **H5, no admin Service.** The admin port is unauthenticated. The PodMonitor scrapes pods directly; only an enabled ServiceMonitor
  creates a headless `<fullname>-metrics` Service. `networkPolicy.metricsFrom` limits the port.
- **Hook copies.** Pre-install hooks run before the release's ConfigMap and Secret exist, so the Job mounts `<fullname>-migrate`
  copies (deleted `before-hook-creation,hook-succeeded`). A failed hook leaves them; the next install or upgrade replaces them.
  The hook Job runs under the namespace default ServiceAccount when `serviceAccount.create` (the chart's does not exist yet on a
  first install; the token is never mounted either way).
- **H6, startup probe off.** The admin listener binds before walle connects or migrates, so a startup probe protects nothing.
- **H7, no backfiller Deployment.** Backfills follow the reader leader (plan 12a D7).
- **H10, one version.** Chart `version` and `appVersion` equal the workspace version; `check.sh` and the release `version` job
  fail otherwise. The default image tag is the appVersion, so the first install is from source with `--set image.tag=edge`.
- **H11, no `ct`.** `helm lint --strict` (Helm 3.8.2 and 4.3.2), helm-unittest, kubeconform (Kubernetes 1.28 and 1.37, CRD schemas
  from a pinned datreeio commit), helm-docs drift and the version check, all in `deploy/helm/check.sh` from pinned images.
- **H14, `site/examples/k8s` stays raw**; `kubernetes.mdx` points to the chart for production.
- **kind pin.** CI uses kind v0.27.0 with node `v1.33.0`: node images from kind >= 0.32 carry containerd config version 4, which
  older `kind load` cannot read.

**Suites and measurements.** `just helm-check` green (116 helm-unittest cases in 12 suites; 16 kubeconform runs: 2 Helm images x 2
Kubernetes versions x 4 values files; helm-docs and version checks). `just helm-e2e` (kind, in `docker.yml` job `helm-e2e` after
`image`, reusing its image through an artifact): single install, in-place switch to distributed, SIGKILL of the reader leader from
the kind node, a config roll; 72 s to 81 s over four local runs (Docker Desktop, 10 CPU, image cached), kind creation 45 s to
54 s of it. The lease takeover after the kill took 6 s, equal to the e2e's `lease_ttl: 6s`, and the row inserted right after the
kill arrived as soon as the takeover finished. The hook ran while the single pod still ran (nothing pending, so the guard let it
pass). `release.yml` job `chart` (after `image`, publish runs only): `helm package`, `helm push oci://ghcr.io/walle-io/charts`, keyless
`cosign sign` of the digest under the image's public-repository gate, the `.tgz` on the draft release and in `SHA256SUMS`. The
`max_connections` arithmetic at the defaults (steady 180, rollout 270, plus a killed process 302) is in `deployment/helm.md`.

**Deferred.** Pushing, CI and the release path are unrun on GitHub: the real `helm push` digest line, the `chart*` artifact glob and
a GHCR push have never executed (first tag run). The e2e has no multi-node case (the failover reads the kind node's `crictl`) and
no test of a mode switch after a crash (the 30 s stale-row path). Resource defaults are unmeasured (H17; no benchmarks on
runners). The kubeconform core schemas come from the unpinned `master` branch of the schema repo and `KUBE_VERSIONS` hardcodes 1.37.0.
Lag-based worker autoscaling (an external metrics adapter) and a chart version separate from the app version are left out. Minors
from the reviews: `worker.autoscaling.minReplicas` above `log.partitions` is not flagged, and
the metrics Service selector also matches migrate Job pods. The first release makes the registry package; its visibility is the
owner's to set once (as for the image), and the chart `README.md` install section then needs the OCI command.


## Log namespaces (plan 12c, 2026-12-09)

Plan: `docs/superpowers/plans/2026-12-09-log-namespaces.md`; decisions N1 to N17 (revision 1 holds the owner's approval of
all of them) and the execution record (rulings R1 to R10, parked minors) are in `2026-12-09-log-namespaces-decisions.md`;
task briefs, reports and the ledger are in `.superpowers/sdd/2026-12-09-log-namespaces/`. User-facing: the site's
`concepts/internal-log.md` ("Namespaces", "The shared range"), `concepts/retention.md` (per source `block`, "Namespaces no
pipeline reads"), `concepts/scaling.md`, `concepts/delivery.md` (offsets), `operations/upgrades.md` ("Log namespaces
(migration 0017)"), `operations/monitoring.md`, `limitations.md` ("The internal log") and the generated configuration and
CLI references. Branch `claude/plan-12c-namespaces-84b2a5`; nothing was pushed, tagged or released. Closes plan 10 D7's
follow-up (`block` stopped every source).

**Design.**
- **Partition ranges (N1).** `walle.log_namespaces (namespace PK, slot UNIQUE, base, partitions, created_at)`; a source's
  namespace is the physical partitions `[slot * N, (slot + 1) * N)` of the existing tables, `N = log.partitions`. Slot 0
  is the shared (legacy) range, id `''`, shown as `shared`. Slots are monotone and never reused. Only `log_heads`,
  `log_starts` and `log_batches` use physical numbers; everything else (offsets, floors, writer positions, discards,
  parked rows, leases `partition:<pipeline>:<i>`, exactly-once sink state, `walle-partition`, metrics) keeps the
  **logical** index `0..N`. Namespaces are created on first `open` (under `INIT_LOCK_KEY`); the id is the source id.
- **One stream per logical partition (N2).** A source's partition `i` is the shared partition `i` up to its frozen end
  `E_i`, then `base + i` from `E_i` on (the namespace head starts at `E_i` with the legacy byte count). One committed
  offset per (group, logical partition) spans both, so offsets never go down for a key, *K*/*W* and backlog arithmetic
  are unchanged, and replay dedupe `(writer, i)` continues.
- **Freeze, not copy (N4).** Migration `0017_log_namespaces` (metadata only, about 200 ms in the e2e) records each shared
  head in `walle.log_legacy`, adds nullable `consumer_offsets.namespace` and `log_discards.namespace`, and installs
  `log_heads_frozen`, a `BEFORE UPDATE ... WHEN (OLD.partition < N)` trigger raising `WL001`: a binary from before 0017
  that still runs cannot append. A fresh install writes the same rows in `init_meta`.
- **Traits (N13).** `LogNamespaces { open, namespaces, partitions }` in core; `PgLog` and `MemoryLog` implement it, and
  `PgLog` no longer implements `LogStore` (`MemoryLog` keeps a test default namespace, R2). `PgNamespace` is the view.
  `LogStore::shared_end` has no default, so every wrapper delegates it. Wakeups: same channel and payload (physical
  numbers), a map of `Notify` per physical partition created on demand (N14).
- **Retention (N6).** A namespace partition is trimmed below the minimum over its groups; the shared range below
  `least(max(committed, floor), E_i)` over every group; a NULL-namespace (unadopted) row holds its logical index
  everywhere until `join`/`claim` adopts it or `orphan_grace` forgets it. `join`/`claim` record the namespace and refuse
  another with `LogError::NamespaceMismatch` (N9): fatal for the partition in single mode, a halt in leased mode.
- **`block` per source (N7).** `AppendGate` carries a `BlockMap` (`source -> Blocked`); a reader's and its backfills'
  emitters wait only on their source. `block` is judged on the namespace part of the backlog (the shared remainder never
  blocks; it still counts for `discard: old`). A group whose source cannot be told fails closed (holds every reader of
  its process, with a WARN).
- **Unconsumed namespaces (N8).** A namespace no group records is measured from its log start against the default
  `log.backlog`: under `block` its reader waits, under `old` the janitor trims it and records a discard with an empty
  pipeline and the namespace. Not judged while any group row is unadopted.
- **The 0017 guard (N5).** Under `auto`, a pending 0017 with another heartbeat younger than 30 s waits up to 30 s
  (polling 1 s, re-reading the status) and then refuses with `RequiresStopped`, whose message points to
  `operations/upgrades/#log-namespaces-migration-0017`. Other migrations are unaffected. Helm's hook
  (`--require-stopped`) and single mode need nothing new.
- **Visibility (N12).** `walle.log.{size,entries,age}{namespace, partition}` (logical), `walle.log.blocked{source}`,
  `walle.backlog.shared.changes{pipeline}`, `namespace` on the four `MeteredLog` instruments. `GET /api/v1/log` gains
  `namespaces[]` (with `unconsumed`), `BlockedView.sources`; `PipelineStatus.backlog.shared_changes`; `SourceStatus.blocked`
  is the source's own entry. The API opens one view per source; `TailHub` and lag are per source. `walle log status`
  groups by namespace; `walle check --connect` fails on a mismatch or a blocking unconsumed namespace and warns about a
  source with no pipeline; `walle describe` prints each source's namespace (`--connect`: its physical range). The UI log
  card lists namespaces, the backlog panel shows the shared remainder.

**Decisions that are not obvious.**
- **Freezing instead of a per-pipeline switch (N4).** Everything is stopped at the migration, so a frozen range plus one
  stream per logical partition gives per-key order and monotone offsets with no cross-process protocol; the cost is that
  each pipeline reads the shared remainder (other sources' entries included) once.
- **The shared remainder never triggers `block` (N7)**, or a pipeline far behind at the upgrade would stop its source
  while it drains a range that holding the source cannot shrink.
- **`log.partitions` stays global (N3).** N2 needs a key's logical partition to be the same in the shared range and its
  namespace; `log_namespaces.partitions` leaves room for a later per-source count for new sources.
- **Unadopted rows hold every namespace (N6)**, so a pipeline whose worker starts after its source's reader cannot have
  its namespace trimmed before it reads it; the price is that unconsumed namespaces are not judged until every row is
  adopted.
- **Downgrade is refused (N5)**: the guard sees 0017 as unknown and the trigger stops a running old binary's appends. The
  way back is the pre-upgrade backup, which is consistent with the sources' slots only until the new version has run
  (the docs say so; N5's "replayed from the slots" does not hold, since slots do not move back).
- **Telemetry and the CLI text show logical partitions only**; physical numbers stay in `--json`, `GET /api/v1/log` and
  `walle describe --connect`.
- Rulings R1 to R10 are in the decisions file's execution record (R6: interim gaps owned by later tasks on a
  squash-merged branch; R7: `RunHooks::append_gate` stays `Option<AppendGate>`; R8: the long suites run once, after the
  final review; R9: the sdd folder is kept).

**Suites.**
- Conformance: `namespace_conformance` (isolation, the shared segment, `NamespaceMismatch`, wake isolation) runs on
  `MemoryLog` in `just ci` and on Postgres (`crates/log-sql/tests/namespaces_postgres.rs`, with the seeded shared
  range); `log_conformance` runs per view.
- **Snapshot fixture (N15, in CI).** `scripts/shared-log-fixture.sh [rev]` (default `22a8d1d`) builds the old binary,
  runs it with two sources, a dead-parked key, a paused pipeline, a backfill killed mid-way, a `discard: old` discard
  and an orphan, and dumps schemas `walle` and `etl` to `crates/log-sql/tests/fixtures/shared-log-0016.sql.gz` (14.9 KB).
  `crates/log-sql/tests/shared_log_upgrade.rs` (4 tests, `#[ignore]`, so in CI's `integration` matrix on PG 15 to 19)
  restores it, migrates and checks every table, the drain per group and the namespace switch.
- **Binary upgrade e2e (N15, local only, no CI job).** `crates/bin/walle/tests/upgrade_e2e.rs`: the old binary with live
  writes on two sources (webhook `at_least_once`, Kafka `exactly_once`), both pipelines paused so the shared range holds a
  backlog, SIGTERM, `walle migrate`, the new binary on `verify`; checks no loss, D10 order, exactly once, monotone
  offsets across `E_i`, the shared backlog drained by the new binary and the shared range trimmed to empty. It skips
  without `WALLE_OLD_BIN`. Command:
  `WALLE_OLD_BIN=$(just old-bin 22a8d1d) WALLE_TEST_PG=17 cargo test -p walle --test upgrade_e2e -- --ignored --nocapture`
  (`just old-bin <rev>` builds in a temporary worktree, cached at `target/old-bin/target-<rev>`; cold 2 min 24 s).
  Task 9: PG 17 62.1 s, PG 15 62.3 s; 6,500 shared entries drained per pipeline by the new binary.
- **Helm upgrade across 0017: deferred** until a published release image exists (helm-e2e needs the previous image,
  which CI does not publish).
- Worker: `crates/worker/tests/namespaces.rs` (a dead key in the shared range blocks its namespace changes; an
  `exactly_once` partition crosses `E_i` exactly once, with crashes after each commit), `leased.rs`
  `namespace_mismatch_halts_the_partition`. Docker e2e `crates/bin/walle/tests/namespaces.rs` (no foreign entry read,
  fresh install's three namespaces, a seeded shared range drains then switches). `migrate.rs`: the guard refuses, waits
  out a killed instance, skips once another process applied 0017, and leaves other migrations alone.
- Chaos (Task 8): `distributed_chaos` with a second source and pipeline, an isolation check and `log_namespaces` = 3
  rows: 5 runs (PG 17 x3, 15, 19), 0 stale, 0 genuine. `retention_chaos` split into namespaces `a`/`b`, with `paused`
  over a 2,000-entry `block` limit: in every 5 s window while both processes hold `a`, `balo` (source `b`) kept
  delivering and `a` appended 0; 3 runs on PG 17. A mutant with an unscoped gate failed it as it must.
  `worker_handover::handover_across_the_shared_end`: 36,000 seeded shared changes plus 9,000 of an unconfigured source,
  kill -9, joins and a SIGTERM mid-drain; nothing lost, D10 order, Kafka exactly once, no foreign change.

**Measurements.**
- **Read amplification** (`walle-bench --sources <k>`, plan 12c Task 10; 500k rows, 8 writers, batch 1000, 16
  partitions, `--retention off`, 3 alternating rounds, one process per run, load 2.9 to 5.9 at every start; base
  22a8d1d built in a temporary worktree with the same bench patch): with 4 sources the workers read **4.00 entries per
  row delivered on the shared layout (2,000,000 for 500,000, `S - 1` = 3 foreign per useful one) and 1.00 with
  namespaces**, in every run. Delivered rows/s, median (min to max): 1 source 93,695 (79,146 to 96,006) base vs 115,126
  (110,964 to 119,342) head; 4 sources 111,204 (108,496 to 119,794) base vs 196,893 (161,366 to 201,525) head (+77 %).
  Log reads fell from about 4,100 to 1,366 per run and read p50 from 24 to 26 ms to 8 to 18 ms. Runs are short bursts
  (2.5 to 6.3 s of delivery), so rows/s are indicative; head is also faster with one source (+23 %), so not all of the
  4-source gain is the namespaces. The amplification figure is exact and load-independent.
- Migration 0017 on the e2e's log: about 200 ms; the new binary was ready 1.6 s after start and drained within 0.7 s of
  the writers stopping.

**Verification** (Task 11, fast checks; R8).
- `just ci` green (149 s; 1,752 passed, 0 failed, 479 ignored, 120 test binaries); `cargo deny check advisories licenses
  sources` ok (2 s); `cargo +1.95 check --workspace --locked` ok (61 s); `just ui-check` green (180 vitest tests, budget
  and licenses ok, 8 s); `just docs-check` green (72 pages, every internal link valid, 8 s); `just helm-check` green (126
  helm-unittest cases in 12 suites, kubeconform, helm-docs and version checks, 14 s). Run on 2026-12-04 with the Task 11
  docs in place.
- **Final review and fix wave.** The whole-branch review (opus) found two Critical and one Important defect on the
  upgrade path, all fixed with tests that failed first (6052a53, ccb664b; scoped re-review clean):
  - single-mode `exactly_once` groups never adopted their namespace (only `join`/`claim` adopted, and its single-mode
    start skipped `join`), so their NULL rows held every namespace's partitions; `commit` now adopts an unadopted row
    and the single-mode start joins;
  - 0017 snapshotted the heads without a lock, so an old append in flight could commit above `E_i` and be lost; 0017
    now starts with `LOCK TABLE walle.log_heads IN EXCLUSIVE MODE`;
  - a namespace trimmed above `E_i` made a new or re-joined group start at the shared start and halt with
    `LogTruncated`; the shared start is now the stream start only while the namespace still starts at `E_i`.
- **Final verification** at ccb664b (Apple M2 Pro, Docker Desktop; load 2 to 9), one version at a time: `just ci`
  green (1,757 passed, 0 failed; 58 s); `cargo test --workspace --no-fail-fast -- --ignored` PG 17 484 passed, 0 failed
  (1,082 s), PG 15 484/484 (1,095 s), PG 19 484/484 (1,051 s), each including `distributed_chaos` (two sources),
  `retention_chaos` and `worker_handover`; the binary upgrade e2e with the old binary from 22a8d1d on PG 17 passed
  (63 s); `just helm-e2e` passed (single, distributed, failover, config roll; 70 s, 349 s with the image build);
  `cargo deny`, MSRV 1.95, `just ui-check`, `just docs-check` (72 pages) and `just helm-check` green again after the fix
  wave.

**Deferred.**
- Per-source partition counts and repartitioning (N3); dropping a removed source's namespace (its slot and rows stay; it
  counts as unconsumed once its groups are forgotten).
- A CI job for the binary upgrade e2e (N15: local only) and the Helm upgrade-across-0017 test (needs a published image).
- The flat `LogStatus.partitions` duplicates `namespaces[].partitions` (kept for compatibility); `NamespaceView.oldest`
  vs `PartitionUsageView.oldest_age_secs` naming.
- The screenshot `site/src/assets/screenshots/pipeline-blocked-light.png` still shows the pre-12c wording ("blocking every
  source", "every source stops reading"); `just screenshots` regenerates it (Playwright and Docker), not run here.
- No run-level e2e queries the API with two sources (the per-source views are unit-tested in `walle-api`).
- Parked minors per task are listed in the decisions file's execution record; the one the final review should triage
  first: an unconsumed-namespace discard is recorded after its trim, so a crash between the two loses the record
  (Task 5).

## Kafka per-key order after an outage (2026-12-05)

**Symptom.** CI run 47431419736 (main at c625ca0, `integration (16)`): `kafka::e2e_kafka_outage_parks_and_recovers_in_order`
failed with `key 59: position (32133960, 59) first delivered after (32192848, 59)`. The key's first outage update reached
Kafka after its fifth.

**Root cause (product bug, since plan 5a, 44ba82e).** `produce_all` handed every change of a call to librdkafka at once,
several changes of one key included, and relied on the idempotent producer to keep them in order. It does keep the
written ones in order, but a *queued* record that reaches `message.timeout.ms` fails while the records queued behind it
are still written once the broker is back (librdkafka INTRODUCTION.md, "Message timeout considerations": 1,2,3,4,5
produced, 2 and 3 time out, 1,4,5 written). In the test the key's parked run (u1..u5) was redelivered in one call; the
broker came back after u1..u4 expired and before u5 did, so Kafka took u5; `enforce_key_order` reported u5 retryable,
the key was re-parked from u1, and Kafka ended up with u5, u1, ..., u5. The full-queue path widened the window: it awaited
the oldest delivery and then went on producing later changes of a key whose earlier change had just failed. This broke
the `BatchOutcome` contract in `walle-core` ("later messages ... that share its group key must not be delivered by the
sink either"); the Kafka docs listed a narrower form of it as a known limitation. The checker was right: it reads each
partition in offset order and a key never spans partitions.

**Fix.** `KeyOrder::StopAndWait` for `at_least_once` and `at_most_once` (the NATS sink's T4-a design): a key's next change
of a call is produced only after the previous one was delivered; keys are pipelined; a failed change stops its key
(later ones `EARLIER_KEY_FAILED`, never produced). `exactly_once` keeps `KeyOrder::Pipelined`: any failure aborts the
transaction, so no gap is visible to `read_committed` consumers.

**Cost.** A key with *k* changes in one call takes *k* round trips, each up to `linger_ms` plus the ack. Locally (Apple M2
Pro, Docker Desktop, one broker), 500 changes of one key: 3.8 s with the default `linger_ms: 5` (18 ms before), 0.2 s
with `linger_ms: 0`; 500 distinct keys 18 ms (12 ms before). Docs tell hot-key users to lower `linger_ms`; the
default was not changed.

**Other guarantees.** `exactly_once` commits only when every produce outcome is Ok; any failure (or the delivery-report
deadline) aborts before `commit_transaction`, so a later change written past a failed one is in an aborted transaction
and never visible to `read_committed` (pinned by `eos_timed_out_change_never_commits_a_later_change_of_its_key`).
`at_most_once` shares the stop-and-wait path; before the fix a later change could reach Kafka after its key's earlier one
failed (and was tombstoned), which loses but never reorders; now it is not sent and is tombstoned like the earlier one.

**Tests.** `later_change_of_a_timed_out_key_is_not_written` (sink, Docker): broker down, a one-record queue, the
broker back between the two expiries; failed before the fix (Kafka held only the later change). Unit tests
`stop_and_wait_never_produces_after_a_failed_change_of_its_key` and `pipelined_enqueues_every_change_at_once` count
produce attempts through the fence. The e2e test did not reproduce locally in 16 runs before the fix (PG 16 and 17).

**Verification** (Apple M2 Pro, Docker Desktop, 2026-12-05). `just ci` green (1,759 passed, 0 failed); `just docs-check`
green. Kafka sink suite 4x green (20/20), `exactly_once` suite green (15/15), both gap tests 4x green. e2e full suite
PG 16 67/67 and PG 17 67/67; e2e `kafka::` module 3x per version and the outage test 10x per version: all green except
one PG 16 run of `kafka::e2e_kafka_exactly_once_delivers_each_change_once`, where the test consumer gave up on topic
metadata ("topic cdc.items has no metadata"): `read_topic`'s metadata wait shares the read's 3 s timeout under load
(test harness, untouched by this fix; deferred).

## Backfills part 2: 4b (plan 4b, 2026-12-10)

Plan: `docs/superpowers/plans/2026-12-10-backfills-part2.md` (Part A, Tasks A1 to A6, plus Task A7 added by ruling
A7-R1 and a final fix wave after the whole-branch review; Part B, 4c, follows on a fresh branch after this merge);
decisions D1 to D17 (Revision 1 holds the owner's approval) and the Part A execution record (rulings R1, R2, A2-R1,
A4-R1, the CLI fold-back, the A6 byte stop, A6-R1, A7-R1 and the final fix wave) are in
`2026-12-10-backfills-part2-decisions.md`;
task briefs, reports and the ledger are in `.superpowers/sdd/2026-12-10-backfills-part2/`. User-facing: the site's
`operations/backfills.md` ("Tables without a primary key", "Unchanged TOAST columns and follow-ups", "Chunk size", "Idle
sources"), `limitations.md` (Backfills), `sources/postgres.md`, `operations/monitoring.md` (`walle.backfill.followups`,
`walle.backfill.chunk.bytes`, reason `key_changed`), `operations/api-and-tokens.md` (`gave_up`, redaction),
`operations/upgrades.md` (migration 0018, the `x-walle-redacted` value) and the generated CLI (`walle backfill start
--key`) and configuration (`backfill.chunk_bytes`) references. Branch `claude/plan-4b-backfills-78bdb0`; nothing was pushed, tagged
or released.

**Design.**
- **Range-shaped state (A1, D7).** Migration `0018_backfill_ranges` adds `walle.backfill_ranges` (one row per range:
  bounds, cursor, `exhausted`, a jsonb follow-up set, counters, `gave_up`) and `key`, `parallelism`, `key_source`,
  `key_columns`, `gave_up`, `gave_up_keys` (A7) on `walle.backfills`. It moves every pending or running backfill's cursor into range 0, so a
  4a backfill in flight resumes where it was (`shared_log_upgrade.rs::backfill_cursor_moves_to_range_zero` on the 12c
  fixture). `BackfillStore` is `start(id, est, plan)` (plan written all or nothing, first writer wins),
  `chunk_done(id, range, done)` (settle, requeue, cap, cursor; completion decided in SQL when every range is exhausted
  with no follow-ups), `restart_ranges`, and `record_key`. Part A runs one range (`parallelism` is stored, not used).
- **Follow-up chunks (A3, D2, D3).** The reconciler's window records per key whether an invisible change was a partial
  update (`op == Update && changed_cols.is_some()`); `Insert::Dispatched.refetch` names the evicted rows to read again
  (none after an invisible truncate; never a moved key's old key). They are persisted with the `chunk_done` of the chunk
  that evicted them. Before a keyset read that starts after an earlier `chunk_done` persisted them, up to the sizer's
  limit of those keys are read as a point chunk
  (`WHERE (<key>) IN (...)`, its own window, snapshot and L, through `try_insert` like any chunk). A key evicted again
  by a partial update is requeued; after `FOLLOWUP_ATTEMPTS` = 3 it is given up. The set is capped at 50,000 keys per
  range (overflow is given up). A backfill with given-up keys ends `completed` (D2).
- **Given-up keys are shown (A7, rulings A6-R1 and A7-R1).** The store keeps the exact count and the last 100 given-up
  keys per backfill (`gave_up_keys`, jsonb, added to the unmerged 0018), cap-overflow keys included, written in the same
  transaction as `chunk_done`. `walle backfill status` prints `gave up: <count>` and the keys (`--json`:
  `gave_up {count, recent_keys}`); the API's `gave_up {count, recent_keys}` leaves `recent_keys` out without
  `data:read` (`x-walle-redacted: filter,gave_up.recent_keys`, was `filter`); the UI row shows the count with an
  expandable key list. The WARN and the `gave_up` metric come only after `chunk_done` succeeded (a refused one logs and
  meters nothing), and cap overflow is metered from the store's returned delta. The WARN carries the backfill id and the
  count, never the keys (final fix wave), since keys are row data.
- **Keys (A4, D5).** `key.rs` resolves, at the probe and again at every chunk's snapshot: a declared key (`--key`,
  API `key`; must match, in order, the key columns of a unique, btree, valid, non-partial, non-expression, immediate
  index over NOT NULL columns), else the primary key, else the replica identity index; otherwise `NoKey` naming
  `--key`. A changed key is `KeyChanged` (retried 5 times, reason `key_changed`, then fails). The initial snapshot
  includes replica-identity-index tables and lists skipped ones in one WARN. `walle backfill status` and the API show
  `key_source` and `key_columns`; the UI start dialog takes key columns.
- **Tables whose changes carry no key are refused (A4-R1).** Replica identity NOTHING, DEFAULT without a primary key, or
  USING INDEX on a dropped index: every change has one empty group key, so a concurrent change evicted whole chunks and
  their rows were never re-sent. This silent loss existed since 4a for primary-key tables with REPLICA IDENTITY NOTHING
  (4a's "conservative" reading was wrong); 4b refuses them at the probe, at every chunk (`KeyChanged`) and in the
  initial snapshot, with a message naming `ALTER TABLE ... REPLICA IDENTITY USING INDEX <index>` or `FULL`.
- **Publication column lists must keep the change key (final fix wave, the A4-R1 class).** Postgres 15+ accepts a
  column list without the replica identity's columns on an insert-only publication; the changes then key by the identity
  columns left (none, or not unique) and one streamed insert evicted every chunk row sharing them, never re-sent.
  `key::check_identity_published` refuses a table whose list leaves out a primary-key column (DEFAULT), an index column
  (USING INDEX) or, under FULL, a column of the backfill key: at the probe (from `pg_publication_tables.attnames`), at
  every chunk (a direct `NoKey`, not through `check_key`) and in the initial-snapshot selection (skipped, in the WARN).
  The message names the table, the columns and the fix (add them to the column list, or change REPLICA IDENTITY).
- **Byte-sized chunks (A5, D6, plus the A6 stop).** `ChunkSizer` per table task: first limit `min(100, chunk_size)`,
  then `chunk_bytes / EWMA(bytes per row)` (alpha 0.5), growth at most x4, shrink at once, cap `chunk_size`.
  `ChunkRead.bytes` is the received text of the replicated columns. A6 added `ChunkRequest::max_bytes`: a keyset chunk
  stops after the row that reaches `chunk_bytes` (then it is not the last) and decodes rows as they arrive, so the
  first chunk of wide rows is bounded too. Config `backfill.chunk_bytes` (64KiB to 1GiB, default 8MiB).
- **Idle sources (A2, D4 amended by A2-R1).** No code: the verify-first test passed. Docs describe the measured waits.

**Decisions that are not obvious.**
- **No `record_end_bound` (A2-R1).** After `pg_switch_wal()` the insert LSN sits 40 bytes into the new segment where no
  record ends, but the background writer's standby snapshot (`LOG_SNAPSHOT_INTERVAL_MS`, 15 s) is decoded and
  confirmed within about 15 s, so the chunk completes. `wal_sender_timeout` changes nothing (measured 60 s vs 5 s), so
  the docs do not recommend lowering it; `archive_timeout` is described as likely the same, unmeasured.
- **Only partial-update evictions are re-read (D2).** A full change or delete already gives the sink the key's whole
  newer state; re-reading those would add load and duplicates. `emitted` in the follow-up metric also counts keys a
  newer full change superseded.
- **The declared key must be an index, in index order (D5)**, so keyset paging is an index range scan and never a sort.
- **The byte stop (A6) instead of a smaller start.** D6's 100-row start and x4 growth stay; a stop bounds every keyset
  chunk to `chunk_bytes` plus one row whatever the rows' width. Point chunks ignore it (they must return every key).
- **`gave_up` is a Part A surface (A6-R1), with the keys kept in 0018 (A7-R1).** D2 asks for given-up keys in status,
  so the gap was closed before merge instead of in Part B; 0018 is unmerged, so it was amended rather than adding 0019.
  Only the last 100 keys are kept (the count is exact), so the row stays small.
- **Follow-ups are keyed by the keyset key, eviction by the change key.** With a declared `--key` or a USING INDEX
  identity other than the keyset key, a partial update that also changes the keyset key's columns is settled `absent`
  and its unchanged TOAST columns are not re-read; documented in `limitations.md`, no code change.
- The order checker is copied into `crates/bin/walle/tests/common/order.rs` (generic key, version column, full-image
  check) because `e2e.rs` belonged to the cleanup session (D16); folding them is a follow-up.

**Suites.**
- New e2e `crates/bin/walle/tests/backfills_part2.rs` (5 tests, `#[ignore]`, each with its own containers, single mode,
  `heavy_slot`):
  - `e2e_toast_followup_delivers_unchanged_toast`: 20,000 rows with a 20 KiB `STORAGE EXTERNAL` text column, four
    writers of partial updates, `chunk_size 500`; every key's last delivered `doc` equals the source except given-up
    keys (cap 1 %), the order check with a full-image check on `read` rows, `followups{emitted} > 0`.
  - `e2e_backfill_without_pk_uses_replica_identity_index`: 20,000 rows, `REPLICA IDENTITY USING INDEX`, four writers;
    `key_source replica_identity (id)`, the order check, evictions > 0, rows + evicted = 20,000.
  - `e2e_idle_cluster_backfill_completes`: system DB on its own container, fill, slot caught up, `pg_switch_wal()`
    (gap 40 asserted), backfill completes within 90 s.
  - `e2e_wide_rows_stay_within_chunk_bytes`: 2,000 rows of 1 MiB, `chunk_bytes: 8MiB`, a spawned `walle
    --roles=reader`; no chunk above 16 MiB (Prometheus buckets), memory growth < 256 MiB (macOS: `vmmap` physical
    footprint, since `ps` RSS counts the allocator's reclaimable pages; Linux: `VmRSS`/`VmHWM`).
  - `e2e_source_db_untouched_by_part2`: 4a's catalog diff plus publication tables, replica identities, slots,
    extensions, policies, roles and role settings, taken while walle runs, across a declared-key backfill, a
    follow-up-heavy backfill and the idle case.
- Per task: store conformance (memory and Postgres) for plans, ranges, follow-ups, `record_key` (incl. its
  `updated_at`), `gave_up_keys_are_kept_bounded_and_counted`; reconciler, manager (fake source) and sizer unit tests
  incl. a proptest, and `gave_up_is_logged_and_metered_only_after_chunk_done_succeeds` /
  `gave_up_key_is_logged_when_recorded` (one WARN with the count, no key); `key.rs`
  `identity_columns_left_out_of_the_publication_are_refused`; `backfill_chunk.rs` (point chunks for awkward keys,
  resolved keys, identity NOTHING refused, publication column lists without the identity refused, whole or partial, the
  byte stop), `backfill_manager.rs` (replica-identity order, declared key, dropped index, keyless tables and a column
  list without the primary key refused under concurrent inserts, initial-snapshot WARN incl. a column-list table),
  `backfill_idle.rs` (switch case and the `wal_sender_timeout` measurement); API
  (`view_shows_gave_up_and_hides_keys_without_data_read`), CLI status and vitest cases for `--key` and `gave_up`.

**Measurements.**
- **Idle waits (A2;** one 100-row chunk, from create to `completed`, incl. the 200 ms poll; source cluster with no
  other writer):

  | Postgres | wal_sender_timeout | after the fill's commit | after CHECKPOINT | after pg_switch_wal() |
  |---|---|---|---|---|
  | 17 | 60 s (default) | 0.21 s | 0.10 s | 12.2 s |
  | 17 | 5 s | 0.21 s | 0.10 s | 12.1 s |
  | 15 | 60 s (default) | 0.21 s | 0.24 s | 11.9 s |
  | 15 | 5 s | 0.21 s | 0.11 s | 12.2 s |

  Switch case through the binary (A6 e2e): 11.7 and 12.0 s (two runs; bound 90 s), and the catalog-diff test's idle step completed within its 90 s too.
- **Follow-ups (A6 e2e, PG 17):** 20,000 TOASTed rows under four writers: 79 to 91 chunks, 76 to 109 evictions, every one a follow-up (`queued` = `emitted`, 0 requeued), backfill in 24 to 31 s; no key given up in any run.
- **Wide rows (A6 e2e, PG 17, macOS, debug build):** before the byte stop, a 100 MiB first chunk and 220 to 290 MiB
  growth (RSS read 260 to 490 MiB, mostly reclaimable allocator pages); after it, 286 chunks of about 8 MiB and
  53 to 67 MiB growth.

**Verification** (final, after Task A7 and the final fix wave, at 0e4e9fd, Apple M2 Pro, Docker Desktop; one PG
version at a time; the HANDOFF commit after it is docs-only):

| Check | Result | Time |
|---|---|---|
| `just ci` | 1,819 passed, 0 failed, 514 ignored | 153 s |
| `cargo deny check advisories licenses sources` | ok | 2 s |
| `cargo +1.95 check --workspace --locked` | ok | 7 s |
| `just ui-check` | ok | 8 s |
| `just docs-check` | ok (all internal links valid) | 4 s |
| `just helm-check` | ok | 15 s |
| `cargo test --workspace --no-fail-fast -- --ignored`, PG 17 | 514 passed, 0 failed | 1,268 s |
| same, PG 15 | 514 passed, 0 failed | 1,229 s |
| same, PG 19 | 514 passed, 0 failed | 1,200 s |

No flaky rerun was needed. The earlier A6 run (at 6e40096, 510 ignored tests) found 10 stale expectations predating
Part A, fixed in 6e40096; the 514 now include the tests added since (A7, the fix wave, and `main` 99a8ff2's rebase).

**Deferred.**
- Folding `tests/common/order.rs` and `e2e.rs`'s `assert_backfill_order` together.
- Parked minors per task are in the decisions file's execution record and `progress.md` (index collation/opclass not
  checked against the column's, documented as a limitation; partitioned tables' `relreplident`; A7's review minors other
  than the upgrade note and the WARN wording).
- Part B (4c): parallel ranges, throttling and the chaos test (done, see the next section; the local measurement was
  deferred, the host was not quiet; `ctid` ranges for FULL tables were dropped).

## Backfills part 2: 4c (plan 4c, 2026-12-10)

Plan: `docs/superpowers/plans/2026-12-10-backfills-part2.md` (Part B, Tasks B0 to B7, plus B2b); decisions D8 to D17 and
the Part B execution record (rulings R5 to R12, the owner's drop of D14) are in
`2026-12-10-backfills-part2-decisions.md`; briefs, reports and the ledger are in
`.superpowers/sdd/2026-12-10-backfills-part2/`. User-facing: the site's `operations/backfills.md` ("Key ranges",
"Source connections", "Throttling", "Yielding to DDL", "Tables without a primary key"), `sources/postgres.md` (optional
`pg_monitor`, "walle's source sessions"), `limitations.md` (Backfills), `operations/monitoring.md` (`ranges.active`,
the `throttle.*` instruments, the `range` attribute, reason `yield_to_ddl`), `operations/api-and-tokens.md`,
`operations/upgrades.md` (migration 0019, the `x-walle-redacted` value, the initial-snapshot change) and the generated
configuration and CLI references (`backfill.parallelism`, `min_rows_per_range`, `max_connections`, `throttle.*`;
`walle backfill start --parallelism`). Branch `claude/plan-4c-backfills`; nothing was pushed, tagged or released.

**Design.**
- **Fail-closed initial snapshot (B0, R5).** The published-columns lookup joins by oid; an unknown column list is no
  longer read as "all columns". `initial_snapshot` creates a backfill for every published table and the manager's probe
  ends an unusable one `failed` with its reason, like a manual start.
- **Key ranges (B1).** `plan_ranges` splits the first key column by the `pg_stats` histogram (quantile picks, sorted and
  deduplicated in the source with the column's collation, checked strictly increasing, in a read-only transaction with
  pinned settings). No histogram, an array or NUL bound, or a rejected query falls back to one range with an INFO log.
  Plans are stored first-writer-wins; a resume asks for 1 and reads no statistics.
- **Parallel execution (B2).** `RangeRun` owns each range's cursor, sizer, pending queue, follow-ups and retries; `Ranges`
  runs up to `parallelism` of them. `ReadPermits` (a semaphore plus an idle-connection pool) bounds chunk reads at
  `max_connections` across the source; a read holds a permit only from before `BEGIN` until its query returns. Any
  range ending the table halts the others without writing.
- **xid-history pruning (B2b).** Pruning is bounded by `opened_floor = max(floor, newest reported xmin)` and the open
  snapshots' xmins, so it proceeds while parallel reads are in flight; the cap's WARN names the real holder.
- **Throttle (B3).** An AIMD controller sets the allowed reads from one read-only signals query on the aux connection
  plus walle's log backlog; the state is recorded in `walle.backfill_throttle` (0019), written only on a change.
  `yield_to_ddl` cancels walle's own chunk read, by (pid, read id), when a session waits on a lock it holds.
- **Surface (B4).** `parallelism`, `ranges`, `followups` and `backfill_throttle` in the API; a range table, a throttle
  badge and a Parallel ranges field in the UI; `--parallelism` and range and throttle lines in the CLI. Range bounds and
  given-up keys are row data (`x-walle-redacted: filter,gave_up.recent_keys,ranges.lo,ranges.hi`).

**Decisions that are not obvious.**
- **D14 dropped (owner).** `ctid` page ranges for keyless `REPLICA IDENTITY FULL` tables (B6, 8d79914) were built and
  reverted (61827eb): identical rows share one group key, so one invisible change evicts every copy and the survivors
  never reach the sink, and a stale leader's unfenced `chunk_done` after `restart_ranges` could skip pages. Such tables
  are refused as before (`--key` or a replica identity index); the identical-row ambiguity of the stream is in
  `limitations.md`.
- **R5: the initial snapshot fails closed.** It no longer skips unusable tables with a WARN; each ends `failed` visibly.
  `initial_snapshot_tables` and `PublishedTable` were removed.
- **R7:** `ReadPermit::drop` released its permit after the limit guard, so `set_limit` could over-admit; B3 releases it
  under the guard, with a test.
- **R8: `yield_to_ddl` is independent of `throttle.enabled`.** Turning the throttle off never lets a backfill hold a lock
  against DDL. Walle's source sessions set `client_connection_check_interval = 500ms` so a silent read still ends when
  yielded; documented in `sources/postgres.md`. A reader leader records `running` at start, so a stale row does not
  outlive it.
- **R10/R11.** R10 added the 200 ms range sampling and the delete-delivery check to the chaos test. R11 (D15): under FULL
  etl already fills unchanged TOAST from the old tuple, so walle adds no fill and no option; pinned by
  `full_identity_update_delivers_unchanged_toast`.
- **The B1 text-sort bug (found in B2, 57cb2ca).** Bounds of non-collatable key types were sorted as text, giving
  overlapping ranges and duplicate reads; they now sort by value in the source, with a regression test.
- **R6:** a per-request `parallelism` above `max_connections` is accepted; the reads are capped by the permits.
- **Deferred:** the throttle row write is not fenced (display only); all ranges of a table decode in one task. Fixed in
  the final review's fix wave: a failed throttle read no longer 503s the `/sources` listing (it shows `null` and logs a
  rate-limited WARN); `takeovers_with_pending` counts only follow-ups persisted before the epoch change; a probe or
  planning error retried every poll is recorded on the backfill (`note_error`), so `walle backfill status` shows why it
  stays pending.

**Behaviour change (B0, R5):** `initial_snapshot` creates a backfill for every published table; it no longer
skips unusable ones with a WARN. A table with no key, keyless changes or a column list that omits its identity ends
`failed` with the reason through the manager's probe, like a manual `backfill start`. `initial_snapshot_tables` and
`PublishedTable` were removed. Covered by `initial_snapshot_fails_unusable_tables_visibly`.

**Suites.**
- `crates/bin/walle/tests/backfill_chaos.rs` (`#[ignore]`, `heavy_slot`; details below), plus per task: range planning
  and `range_predicate` unit and Docker tests (incl. a partitioned table, per leaf and via root), reconciler pruning
  tests (`history_prunes_while_other_windows_are_mid_read`, `pruning_keeps_xids_a_waiting_window_needs`), the controller
  and `yield_to_ddl` tests, store conformance for plans and `throttle`, API (`view_lists_ranges_and_throttle`,
  `start_with_parallelism_validates_bounds`), CLI `status_prints_ranges`, and vitest cases.

**Backfill chaos (plan 4c Task B5).** `crates/bin/walle/tests/backfill_chaos.rs`
(`backfill_chaos_parallel_ranges_with_reader_failover`, `#[ignore]`, `heavy_slot`; seeded, `WALLE_CHAOS_SEED` replays;
process logs kept in `$TMPDIR/walle-backfill-chaos-<seed>-<pid>/`). Distributed mode (`lease_ttl 6s`, `renew_interval
1s`), 2 readers, 2 workers, separate source and system DB containers. Table `big`: 300,000 rows, an int key and a 4 KiB
`STORAGE EXTERNAL` doc, analyzed. Backfill `parallelism 4`, `max_connections 4`, `chunk_bytes 1MiB`. Six writers for
90 s: 40 % partial updates, 25 % full updates, 20 % inserts, 15 % deletes; half the updates and deletes are aimed within
1,500 keys past a range's sampled cursor, so rows of chunks in flight are evicted. Events every 5 to 10 s: `kill -9` the
reader leader, `SIGSTOP` it for `lease_ttl + 3 s`, or `SIGTERM` a worker (killed or stopped processes restart 1 to 3 s
later). While the backfill runs, a reader event waits up to 3 s for a sample showing follow-ups pending. Checks:
`Completed`; every final state delivered; `assert_backfill_order` with the full-image check; no change twice per
(source, position) in the log; `walle.backfill_ranges` sampled every 200 ms (the plan tiles the key space and never
changes; each range's cursor only moves forward and stays in its own `[lo, hi)`); TOAST complete except `gave_up`
keys; every deleted key's last delivery is a delete; no process panicked. It also requires at least 100 evictions, a
takeover with follow-ups pending, and read rows from at least 3 leaders.
- **Deviation: `min_rows_per_range: 10000`.** The default 100,000 caps 300,000 estimated rows at 3 ranges
  (`range_count = min(rows / min_rows_per_range, parallelism)`), so `parallelism 4` alone would not give 4 ranges.
- **Runs** (debug binary, Apple M2 Pro, Docker Desktop, one at a time; all passed). Takeovers = reader lease epoch
  changes while the backfill ran, "pending" = of those, with follow-ups pending in the last sample before the epoch
  changed (persisted by the old leader). The runs in this table counted a takeover whose sample before *or* after the
  change showed pending; the final verification's runs below use the corrected count. Leaders = backfill epochs with
  read rows in the log:

  | PG | seed | events (kill/stall/term) | writes | backfill | total | rows / chunks | evicted | max follow-ups pending | takeovers (pending) | leaders | gave_up |
  |---|---|---|---|---|---|---|---|---|---|---|---|
  | 17 | 1796445946508432000 | 13 (2/6/5) | 38,629 | 112.1 s | 140.9 s | 303,526 / 1,301 | 218 | 5 | 8 (7) | 7 | 0 |
  | 17 | 1796446090910485000 | 10 (3/3/4) | 38,082 | 65.8 s | 116.6 s | 303,041 / 1,367 | 406 | 18 | 4 (4) | 4 | 0 |
  | 17 | 1796446211156073000 | 10 (3/4/3) | 38,365 | 70.4 s | 125.0 s | 303,535 / 1,354 | 362 | 3 | 5 (4) | 5 | 0 |
  | 15 | 1796446339498421000 | 10 (4/3/3) | 38,387 | 86.5 s | 116.5 s | 303,845 / 1,380 | 402 | 9 | 7 (7) | 5 | 0 |
  | 19 | 1796446459365639000 | 11 (4/3/4) | 38,433 | 75.6 s | 116.6 s | 303,295 / 1,340 | 363 | 23 | 6 (6) | 6 | 0 |

  Load 90 s; drain after completion about 0.15 s; no range violation, no cursor moved back (the 12a stale-write
  residual was not seen), no key lacking its doc, every deleted key (5,588 to 5,774 per run) delivered as a delete.
- **Mutation check.** `range_predicate` with `<=` for `hi` (not committed): the test fails at the range check, with
  each inner range's cursor on the next range's `lo` (every boundary key read by two ranges).
  Round 1 (seed 1796444384466746000) had 35 violations, after the fix round (seed 1796446598392999000) 267
  (200 ms samples): ranges 0, 1 and 2 at cursors 74599, 149578 and 225066, the plan's inner bounds.
  Every other check passes under the mutation (double reads keep the order), which is why the range check exists. Read
  rows carry no range number, so the check is through each range's cursor staying in its own `[lo, hi)`.

**Measurements.**
- **Local throughput matrix (B7): deferred, host not quiet.** The brief's matrix (2M rows, `parallelism` 1/2/4 x
  throttle on/off, 3 alternating rounds) runs only when the 1-minute load is below 2. At the time of B7 it was 14.8,
  then 11.45 (`uptime`: 11.45 21.51 17.69), so nothing was run, as plan 12a did. Never run it on GitHub runners.
- Chaos runs: the table above.

**Verification** (final, after the final review's fix wave; final code SHA 289511d). The fix wave's code changes end
at b59ac45; a8d122c and 289511d change only tests, which the matrix itself found stale (below), so the checks run
before them were rerun for the targets they touch. Debug builds, Apple M2 Pro, Docker Desktop, one PG version at a time;
the host was busy (1-minute load 4 to 10), fine for verification, not a measurement.

| Check | SHA | Result | Time |
|---|---|---|---|
| `just ci` | 289511d | 1,888 passed, 0 failed (531 ignored) | 64 s |
| `cargo deny check advisories licenses sources` | b59ac45 | advisories, licenses, sources ok | 2 s |
| `cargo +1.95 check --workspace --locked` | b59ac45 | ok | 7 s |
| `just ui-check` | b59ac45 | 33 files, 192 vitest tests passed; build, budget, licenses ok | 12 s |
| `just docs-check` | b59ac45 | ok | 5 s |
| `just helm-check` | b59ac45 | ok | 25 s |
| `just ui-e2e` (Playwright) | b59ac45 | 39 passed | 71 s |
| `cargo test --workspace --no-fail-fast -- --ignored`, PG 17 | b59ac45 | 530 passed, 1 failed (`e2e_auto_migrates_on_start`, stale `(18)`); fixed in a8d122c, `e2e` target rerun 67 passed; `backfill_ranges` at 289511d 6 passed: 531 passed | 1,531 s + 232 s |
| same, PG 15 | a8d122c | 531 passed, 0 failed; `backfill_ranges` at 289511d 6 passed | 1,386 s |
| same, PG 19 | a8d122c | 529 passed, 2 failed (`backfill_ranges`: PG 19 fixtures); fixed in 289511d, target rerun 6 passed: 531 passed | 1,324 s + 7 s |
| `backfill_chaos`, PG 17, 15, 19 | a8d122c | passed (table below) | 147 s, 203 s, 127 s |

- **Failures found and fixed (tests only, no Part B guarantee failed).** `e2e_auto_migrates_on_start` expected
  `walle: up to date (18)`; migration 0019 made it 19, and it now reads the version the start applied (a8d122c). On
  PG 19, `never_analyzed_table_gets_one_range` hit the "never analyzed" branch for `e` because Postgres 19's `CREATE
  INDEX` no longer sets `reltuples` (now `VACUUM e` gives it an estimate without a histogram), and
  `ranges_are_planned_under_the_pinned_settings` failed because Postgres 19 refuses `standard_conforming_strings = off`
  (now set only below 19) (289511d). No flaky rerun was needed.
- **Chaos runs** (corrected `takeovers_with_pending`: follow-ups pending in the sample before the epoch change):

  | PG | seed | events (kill/stall/term) | writes | backfill | total | rows / chunks | evicted | max follow-ups pending | takeovers (pending) | leaders | gave_up |
  |---|---|---|---|---|---|---|---|---|---|---|---|
  | 17 | 1796467283186385000 | 11 (3/5/3) | 37,816 | 111.0 s | 140.4 s | 303,844 / 1,318 | 293 | 3 | 8 (6) | 6 | 0 |
  | 15 | 1796467426905784000 | 14 (5/5/4) | 38,899 | 170.6 s | 199.7 s | 304,046 / 1,333 | 264 | 4 | 10 (6) | 10 | 0 |
  | 19 | 1796467630283720000 | 10 (4/4/2) | 37,172 | 74.6 s | 122.7 s | 304,209 / 1,346 | 320 | 11 | 6 (5) | 6 | 0 |

  With the corrected count every run still had takeovers with follow-ups pending (5 to 6), so the aiming was not
  changed. No range violation, no key lacking its doc, every deleted key delivered as a delete.
- Logs: `.superpowers/sdd/2026-12-10-backfills-part2/final-logs/`.

**Task B6 reverted: D14 dropped (owner, 2026-12-05).** The `ctid` page-range backfill of keyless `REPLICA IDENTITY
FULL` tables (8d79914) is reverted: identical rows of such a table share one group key, so an invisible change of one
copy evicts every copy from a chunk and the survivors are never delivered, and a stale leader's unfenced `chunk_done`
after another leader's `restart_ranges` could carry old-file page numbers (skipped pages, a range marked exhausted).
Keyless FULL tables are refused again (manual start and initial snapshot end `failed`, naming `--key` and `REPLICA
IDENTITY USING INDEX`). `KeySource::Ctid` (API enum value `ctid` too), `BackfillStore::restart_ranges` and the
`filenode` fields are gone; migration 0018's `walle.backfill_ranges.filenode` column stays (merged), unused and NULL.
- **D15 evidence (R11).** Under FULL, Postgres logs the flattened old tuple and etl at bb1eec6
  (`parse_event_from_update_message`, `crates/etl/src/postgres/codec/event.rs`) fills the new tuple's `UnchangedToast`
  fields from it, so an update that leaves a TOASTed column unchanged arrives with every column in `after` and
  `changed_cols` unset, and `before` carries the value too. walle adds no fill and no option. Pinned by
  `full_identity_update_delivers_unchanged_toast` (`backfill_manager.rs`: primary key plus FULL, an ~8 kB `STORAGE
  EXTERNAL` text, the insert and the update in separate transactions).

**Deferred.**
- The local measurement (above) and the parked minors per task in `progress.md` and the decisions file.
- Folding `tests/common/order.rs` and `e2e.rs`'s order checker together stays open from 4b.


## Sinks batch 1: SQS, SNS, Redis (plan 13a, 2026-12-11)

Plan: `docs/superpowers/plans/2026-12-11-sinks-batch-1.md` (Tasks 1 to 9); decisions D1 to D26, the owner rulings (D1, D7)
and the execution record (rulings R1 to R13, deferred minors) are in `2026-12-11-sinks-batch-1-decisions.md`; briefs,
reports and the ledger are in `.superpowers/sdd/2026-12-11-sinks-batch-1/`. User-facing: the site pages `sinks/sqs.md`,
`sinks/sns.md`, `sinks/redis.md`, the generated configuration reference (Sink `sqs`, `sns`, `redis`), `concepts/delivery.md`
(guarantee table), `concepts/routing.md` (route fields), `concepts/exactly-once.md`, `limitations.md` (SQS and SNS,
Redis), `operations/monitoring.md` (`walle.sink.request.retries`), `security.md` (sink credentials), `deployment/helm.md`
(IRSA and Pod Identity), `deployment/compose.md` (profiles `aws` and `redis`) and `getting-started/installation.md` (slim
build). Branch `claude/plan-13a-sinks-d0f1f0`; nothing was pushed, tagged or released; the version stays `0.1.0-alpha.N`.

**Design.**
- **Core (Task 1).** A shared wave engine, `walle_core::sink::waves::deliver_in_waves` (`WaveSender`, `WaveLimits`):
  wave *n* holds the *n*-th change of every key, packed into requests of at most `max_entries` and `max_request_bytes`
  with up to `max_in_flight` in flight; a key's next change is sent only after its previous one was accepted, a failed key
  stops (later changes get `EARLIER_KEY_FAILED`), and the next wave starts after the previous one finished. The fence is
  checked before every request. `NameTemplate` (`{source}`, `{namespace}`, `{schema}`, `{table}`, `{key}`), `key_token`
  (moved, unchanged, to `walle_core::group_key`) and `EARLIER_KEY_FAILED` live in core; Kafka and NATS only import them.
  Telemetry gets `walle.sink.request.retries{sink,reason}` (`SinkRequestMetrics`).
- **AWS (Tasks 3 to 5): one crate `walle-sink-aws`**, features `sqs` and `sns` (`crates/sinks/aws`). `aws-config`
  1.13.4, `aws-sdk-sqs` 1.123.0, `aws-sdk-sns` 1.125.0 pinned; rustls with aws-lc-rs, no `ring`, OpenSSL or native-tls.
  - Shared: `AwsConfig` (`region`, `endpoint_url`, `auth {profile, assume_role}`, timeouts, `max_attempts`,
    `max_in_flight`, `max_message_bytes`), the lazy client (built at the first delivery), `attrs` (the attribute set
    capped at 10: `walle-idempotency-key`, `walle-op`, `walle-source`, `walle-payload-version`, the fencing trio, and
    `traceparent`, so at least two remain for `route.attributes`), `body` (payload v1 JSON, with U+FFFE and U+FFFF written
    as `\ufffe` and `\uffff`: D18), `classify`, `retry`, `logging` (rate-limited ERROR), `redact`.
  - **SDK retries are off** (D17); the sink retries a whole request up to `max_attempts` (default 3) for throttling,
    5xx, timeouts and dispatch failures, with full-jitter backoff (100 ms base, 2 s cap), checking the fence before
    every attempt and after waiting for an in-flight slot (R1). Per-entry failures go back to the worker's parking.
  - FIFO targets (name ends in `.fifo`): `MessageGroupId` is `key_token` or `route.message_group_id`,
    `MessageDeduplicationId` is the idempotency key (D20); a route group on a standard SNS topic is Fatal. Standard
    targets are unordered.
  - Targets are fixed strings plus `route.queue_url` / `route.topic_arn` (D14); a request never mixes targets and a key
    routed to several keeps its order (R10). Credentials: the default chain (env, profile with SSO and
    `credential_process`, IRSA, Pod Identity and ECS, EC2) with no IMDS region lookup, plus `auth.profile` and
    `auth.assume_role`; STS and credential providers never use `endpoint_url` (set `AWS_ENDPOINT_URL_STS` for an
    emulator with `assume_role`).
  - **Region order (R11).** Config `region` (a mismatch with the target's region refuses to start and is a `walle check`
    Fail) then the region in `queue_url`/`topic_arn` then env/profile only for a target without a region (R8, R9);
    a routed target in another region is Fatal for that change.
  - Errors (D13): `SenderFault` entries and local checks (size, attributes, group id, characters) are Fatal;
    throttling, 5xx, a missing queue or topic, `AccessDenied`/`AuthorizationError` and KMS errors are Retryable, the
    operator-fixable ones logged at ERROR every 10 s.
- **Redis (Tasks 6 and 7): `walle-sink-redis`** (`crates/sinks/redis`), `redis` 1.8.4 pinned, BSL-1.0 allowed for
  `xxhash-rust` (owner ruling D1). One `XADD` per change (`payload` plus the Kafka header set, then `route.fields`),
  stream key from a template or `route.stream`, optional `MAXLEN ~` (`max_len`, off by default), pipelines of
  `max_pipeline` sent one at a time, per-change outcomes, optional `WAITAOF` after each pipeline (`wait_aof`, off by
  default: D9). Standalone and Cluster (D11); no Sentinel. A pipeline is split by hash slot under Cluster and
  `WAITAOF` goes per slot (R13). **Client retries are 0** (a Cluster client's default 16 resent `XADD`s after the fence
  check) so slot migration (`MOVED`/`ASK`/`TRYAGAIN`) surfaces as Retryable redelivery noise; a standalone reconnect begun
  by a concurrent delivery can delay a pipeline up to `connect_timeout_ms`. A connection-level error stops the batch and
  resets the connection. `tls.ca_file` replaces the native roots (R12). URL: only the `protocol` query parameter,
  no `#fragment`, a numeric `/db`; secrets are scrubbed from every message.
- **Capabilities (all three):** `at_most_once` and `at_least_once`, per-message outcomes; `exactly_once` is refused at
  startup (D4). Redis has no idempotent `XADD` (D10): consumers dedup on `walle-idempotency-key`.
- **Check (Task 8):** `SinkFactory::check` for each kind. AWS: `connect` (region, credentials, optional STS identity
  bounded to 2 s, off the service endpoint), `queue`/`topic` (attributes; Fail when missing, Warn when
  `GetQueueAttributes`/`GetTopicAttributes` is denied), `max_message_bytes`, `subscriptions` (SNS), `order`. Redis:
  `connect` (version and mode, cluster mismatch), `eviction`, `persistence` (Fail for `wait_aof.local` without AOF),
  `stream` (`TYPE`; ACL-denied is Ok "unknown").
- **Binary (Task 8):** features `sqs`, `sns`, `redis` are default-on (owner ruling D7); the release binary is
  61,017,072 B without them and 75,684,800 B with them (+14.7 MB, +24%). The installation page documents
  `cargo build --release -p walle --no-default-features --features <kinds>`. `walle:dev` (dist profile) is 91.5 MB
  against 79.4 MB before.
- **Testkit (Task 2, 8):** `walle_testkit::moto` (`motoserver/moto:5.2.7`) and `walle_testkit::redis`
  (`valkey/valkey:9.2.1-alpine`; `WALLE_TEST_REDIS` is a tag, or a full image reference when it holds `:` or `/`, for
  example `redis:8.6-alpine`), one labelled container per test, the server process restarted inside the supervisor
  (never the container), TLS from `fixtures/nats/tls`. Servers: plain, ACL, TLS and mTLS, maxmemory, AOF, single-node
  Cluster. CI pulls the two images in the docker job.
- **Compose (Task 9):** profile `aws` (`moto`, one-shot `aws-init` from `amazon/aws-cli:2.43.3` creating the FIFO queue
  and FIFO topic `cdc.fifo` with a raw-delivery subscription; `walle.sqs.yaml`, demo credentials in the shared env) and
  profile `redis` (`valkey/valkey:9.2.1-alpine --appendonly yes`; `walle.redis.yaml` with `wait_aof: {local: true}`).
  `deploy/compose/smoke.sh` checks both (`receive-message`, `XRANGE`).

**Rulings (R1 to R13, short; the decisions file has ruling, why and cost).**
- R1 `send` gets the fence. R2 the moto fidelity check runs first in Task 3. R3 Redis parts of Task 8 after Task 7.
  R4 the timeout-then-redelivery test does not assume the first attempt landed. R5 moto stays; per-entry `Failed` through
  the real SDK is tested with wiremock. R6 extra AWS crates pinned exactly. R7 `aws-smithy-mocks` dropped (it turns on
  `serde_json/preserve_order`). R8 no IMDS region. R9 synchronous region pre-check at build. R10 one wave loop, requests
  split by target. R11 region order (config, target, env/profile). R12 `ca_file` replaces roots. R13 Cluster pipelines
  split by slot, client retries 0.
- Owner: D1 (redis-rs, BSL-1.0 allowed) and D7 (the three sinks stay default-on; +14.7 MB accepted).

**Moto fidelity (R5, 5.2.7, real SDK).** FIFO dedup, group order and SNS raw delivery to SQS behave like AWS. Gaps:
moto never returns a per-entry `Failed` (it accepts attribute names such as `aws.x` and control characters), an oversize
batch is one whole-request 400, and `SubscriptionsConfirmed` stays 0. walle checks all of those locally, so no Docker test
needs a server-side per-entry rejection; the mapping is tested against canned responses. Moto's cost per message grows
with queue depth (a 1,000-message FIFO test takes about 28 s: emulator cost, not sink cost).

**Suites** (ignored, Docker; one container per test; Apple M2 Pro, Docker Desktop; times from the task reports).
- `crates/sinks/aws/tests/moto_fidelity.rs` (6 tests, about 3 s).
- `crates/sinks/aws/tests/sqs.rs` (14 tests, 29 to 30 s: `per_key_order_in_fifo_group` is about 28 s of it; the rest
  1.5 to 4.1 s alone, container start included; hot key of 200 changes delivered in about 1.3 s).
- `crates/sinks/aws/tests/sns.rs` (6 tests, 3.2 to 6.4 s as a set), `tests/check.rs` (aws check, 6 tests, 3 s).
- `crates/sinks/redis/tests/redis.rs` (20 tests when measured, 14.4 to 14.6 s sequentially; each 0.25 to 4 s, the restart
  test about 4 s; hot key of 500 changes in 180 to 215 ms; 22 after the fix round, which added the Cluster-retries and
  reply-count tests), `tests/check.rs` (8 tests, 3 s). Also 20/20 on `redis:8.6-alpine` before the fix round.
- `crates/testkit` moto and redis (7 tests, 2.6 s).
- `crates/bin/walle/tests/e2e.rs`: `e2e_sqs_fifo_keeps_per_key_order`, `e2e_sqs_outage_parks_and_recovers_in_order`,
  `e2e_sqs_refuses_exactly_once` (24 s together, the last 6.5 s), `e2e_sns_fifo_to_sqs_keeps_per_key_order` (14.7 s),
  `e2e_redis_keeps_per_key_order` (7.6 s), `e2e_redis_outage_parks_and_recovers_in_order` (9.0 s),
  `e2e_redis_route_stream_per_table` (a few seconds).
- Non-Docker: the aws crate has 91 lib tests (config, attrs, body, classify, retry, client, wiremock wire tests and the
  sink and check tests), the redis crate 33, core's waves 15.

**Deferred.**
- `exactly_once` for Redis (a Lua script plus an offset key, D4); S3 offload for large SQS and SNS messages (D6); Redis
  `IDMP` (D10) and Sentinel (D11); SNS topics with a raised maximum size above 256 KiB; moving Kafka's and NATS's
  template parsers onto `NameTemplate` (D16); per-key pipelining across waves for hot keys (D5); renaming
  `fixtures/nats/tls` to a shared folder (D21); Kinesis and Pub/Sub, which reuse the `walle.sink.request.retries` counter.
- The minors per task are in the decisions file under "Deferred minors" (duplicated URL redactor and test scaffolding,
  connection reset generation check, Cluster with `wait_aof` untested, credential resolution bounded only by
  `request_timeout_ms`, and the rest).
- **The image size gate (owner ruling, 2026-12-08).** Raised to 120 MB for the 91.5 MB image (headroom for the next sink
  batch): `just docker-smoke` is changed on this branch. `.github/workflows/docker.yml` still says 80 MB, because the
  permission classifier refused that edit; the coordinator changes that one line at merge.
- **The tagline (owner ruling, 2026-12-08)** is now "Postgres change data capture to webhooks, queues and streams, with
  per-sink delivery guarantees and horizontal scale-out" in the README, the Dockerfile and workflow image labels, the
  Helm `Chart.yaml` (and its generated README), the binary crate's `description` and the site index description. The
  `cli.rs` about text and the site index title use the short form "Postgres change data capture to webhooks, queues and
  streams". The GitHub repository description is the owner's to update.

**Verification** (Task 9, head `b523b39`, Apple M2 Pro, Docker Desktop; one run each).
- `just ci` (fmt, clippy `-D warnings` for the workspace and for `-p walle --no-default-features`, `cargo test --workspace`):
  exit 0, 2,049 passed, 0 failed, 609 ignored, 7 min 18 s from a clean `target`. `just deny` (advisories, licenses,
  sources), `just secrets` (gitleaks, 81 commits), `just helm-check`, `just docs-check`, `just ui-check`,
  `cargo +1.95 check --workspace --locked` and `cargo check -p walle --no-default-features`: all exit 0. The only warning is the
  known unused `describe_labelled` in the testkit when no container feature is on (also on `main`).
- Full `cargo test --workspace --locked --no-fail-fast -- --ignored`, one PG version at a time: PG 17 609 passed, 0 failed
  in 1,941 s; PG 15 609/0 in 1,885 s; PG 19 609/0 in 1,607 s (the three sinks' Docker suites and e2e included). No test
  containers were left (`docker ps -a` with the `walle.test.*` labels).
- Compose smoke (`deploy/compose/smoke.sh` on a rebuilt `walle:dev`): `WALLE_CONFIG_FILE=walle.redis.yaml --profile redis`
  and `WALLE_CONFIG_FILE=walle.sqs.yaml --profile aws` each reach `smoke: ok`: the insert reached the stream (`XRANGE`) and
  the FIFO queue (`aws sqs receive-message` against moto, with the `walle-*` attributes); `down -v` left nothing. The
  commented SNS variant in `walle.sqs.yaml` was not run.

## Single-container mode (plan 14)

Plan: `docs/superpowers/plans/2026-12-12-single-container.md` (Tasks 1 to 11); rulings S1 to S13 and the execution record
(E1 to E8, deferred minors) are in `2026-12-12-single-container-decisions.md`; briefs, reports and the ledger are in
`.superpowers/sdd/2026-12-12-single-container/`. User-facing: the site page `deployment/single-container.md`, the generated
configuration reference (`system_db`), the Helm values reference (`sqlite.*`, helm-docs), `deployment/compose.md` and
`getting-started/quickstart.md` (the SQLite override), `deployment/helm.md`, `operations/migrations.md`, `limitations.md`
(Single-container mode) and the README. Branch `claude/plan-14-single-container-6c89bd`; nothing was pushed, tagged or
released; the version stays `0.1.0-alpha.N`.

**What it is.** `system_db: sqlite:///var/lib/walle/walle.db` (or `sqlite://rel.db`, `sqlite:rel.db`) keeps the whole system
DB in one local SQLite file: log, offsets, floors, discards, parking/DLQ, schemas, backfills, audit, instances, controls,
sessions and etl's state. The only Postgres is the source, and walle writes nothing to it but its slot. `postgres://` keeps
selecting Postgres, which is unchanged (`walle-log-sql` was not touched).

**Rulings (short; the decisions file has ruling, why and alternatives).**
- S1 SQLite only, through sqlx's `sqlite-bundled` (never the full `sqlite` feature); WAL, `synchronous = FULL`,
  `fullfsync`/`checkpoint_fullfsync` ON, `foreign_keys` ON, `busy_timeout` 5 s, `auto_vacuum = INCREMENTAL`. S13: not
  configurable. Rejected: fjall plus SQLite (no atomic commit across two engines), a custom segment log, rusqlite.
- S2 a sibling crate behind the existing `walle_core` traits, proved by the same `walle-testkit` conformance suites; no
  shared SQL layer. One composition point in the binary (`system.rs`).
- S3 the backend is chosen by the `system_db` scheme; query parameters and `sqlite::memory:` are refused; the file and its
  directory are created on the first `run`/`migrate` (`verify`: a missing file is an error).
- S4 feature matrix: everything above the traits works (all sinks, `exactly_once`, backfills, DLQ, retention and janitor,
  namespaces, controls, API/UI/OIDC sessions, metrics, the operator CLI). Refused: `cluster.mode: distributed`,
  `walle cluster`, a second `walle run` on the file. `system_db_pool` is ignored with one warning.
- S5 one writer connection (`BEGIN IMMEDIATE` for every write), a reader pool of `min(partitions + 4, 32)`; wakeups by an
  in-process `watch` signalled after commit plus the existing poll fallback (so CLI writes are seen); try-locks always
  succeed inside one process.
- S6 an OS file lock on `<db>.lock` held by `walle run` for its life (released by the OS on any exit, `kill -9` included);
  operator commands do not take it. E4 amends it for `walle migrate`.
- S7 an independent SQLite migration set from `0001`. S8 etl's state store as walle's own `SqliteStateStore`. S9 sessions
  as `SqliteSessions` (not `tower-sessions-sqlx-store`). S10 no data migration between backends. S11 packaging (image
  directory, compose override, Helm `sqlite` block). S12 tests on both backends, no benchmarks.
- Execution: E1 Helm asserts one replica and `Recreate`, storage warnings, bounded CLI pick-up, steady-state disk test.
  E2/E3 the etl cache reload reads on the single writer connection, and `WRITER_CONNECTIONS = 1` is enforced at build
  time. E4 `walle migrate` takes the lock only when something is pending (a no-op migrate works beside `walle run`; a
  pending one is refused while `run` holds the lock, whatever `--require-stopped` says). E5 the e2e set runs on both
  backends. E6 image size and `SQLITE_TMPDIR`. E7 the Helm PVC carries `helm.sh/resource-policy: keep`. E8 the docs'
  exact refusal strings and the `exactly_once` step of moving to Postgres.

**File layout.**
- `crates/log-sqlite` (`walle-log-sqlite`): `url.rs` (`SqliteUrl`), `db.rs` (`SqliteDb`: the writer and reader pools, fixed
  pragmas, foreign-file refusal, `WRITER_CONNECTIONS`), `lock.rs` (`DataFileLock`), `migrations.rs` (status, apply, the
  newer-database guard; `apply_up_to` is `#[doc(hidden)]` for tests), `log.rs` and `namespace.rs` (`SqliteLog`),
  `retention.rs` (trim in chunks of at most 256 batches or 16 MiB, `vacuum` = `PRAGMA incremental_vacuum` then
  `wal_checkpoint(TRUNCATE)`, `physical_bytes` = pages plus `-wal`), `parking.rs`, `backfills.rs`, `audit.rs`,
  `instances.rs`, `controls.rs`, `schemas.rs`, `sessions.rs`.
- Migrations `crates/log-sqlite/migrations/`: `0001_meta` (`walle_meta`), `0002_log` (heads, batches, starts, writer epochs
  and positions, consumer offsets, floors, namespaces, legacy), `0003_stores` (audit, instances, controls, schemas),
  `0004_retention` (orphans, discards), `0005_parking_backfills` (parked, discarded, redelivery, backfills, ranges,
  initial snapshots, throttle), `0006_parked_heads` (the index that makes `due` read only key heads),
  `0007_sessions_etl` (sessions and etl's three tables).
- `crates/sources/postgres/src/sqlite_store.rs` (`SqliteStateStore`; `StateStoreConfig { Postgres | Sqlite }`).
- `crates/bin/walle/src/system.rs` (`SystemDb`, `Purpose::{Run, Cli}`: every store for the configured backend as
  `Arc<dyn …>`); `config.rs` (`SystemBackend`, the distributed refusal, the pool warning); `migrate.rs` (E4);
  `cluster_cmd.rs` (refuses SQLite); `run.rs` (lock before migrations).
- Tests: `crates/log-sqlite/tests/conformance.rs` (every applicable conformance suite on temporary files, plus SQLite-only
  checks such as `append_survives_reopen`, `wakeup_falls_back_to_polling`, `steady_retention_keeps_the_file_bounded`) and
  `tests/sessions.rs`, all in `just ci`; `crates/bin/walle/tests/e2e.rs` (16 tests parametrized with a `_sqlite` twin);
  `crates/bin/walle/tests/single_container.rs` (`kill_9_mid_batch_loses_nothing_and_keeps_order`,
  `kill_9_with_exactly_once_kafka_delivers_each_change_once`, `second_run_on_the_same_file_is_refused`,
  `noop_migrate_beside_a_running_process_succeeds`, `migrate_with_pending_beside_a_lock_holder_is_refused`,
  `distributed_with_sqlite_refuses_to_start`, `cli_writes_beside_a_running_process`, `api_ui_and_oidc_sessions_on_sqlite`,
  `backfill_on_sqlite_completes_in_order`, `sqlite_run_delivers_insert_update_delete_in_order`); shared helpers in
  `tests/common/`.
- Packaging: `Dockerfile` (`/var/lib/walle` owned by 65532, `SQLITE_TMPDIR`), `deploy/compose/docker-compose.sqlite.yml`
  and a SQLite pass in `smoke.sh` (restart, `kill -s KILL` mid-burst), Helm `sqlite.*`, `templates/pvc-sqlite.yaml`,
  helm-unittest cases, `ci/sqlite-values.yaml` and the kind e2e's `e2e/sqlite-values.yaml`; `licenses/C-LIBRARIES.md`
  (SQLite, public domain).

**Feature matrix.**

| Feature | Postgres system DB | SQLite system DB |
| --- | --- | --- |
| Reader, workers, every sink, `exactly_once` | yes | yes |
| Filters, routes, transforms | yes | yes |
| Backfills, initial snapshots, DLQ and parking | yes | yes |
| Retention, backlog limits, janitor, namespaces | yes (`VACUUM`) | yes (incremental vacuum and WAL checkpoint) |
| Pipeline controls, API, UI, tail, audit, OIDC sessions | yes | yes |
| Operator CLI (`log`, `dlq`, `backfill`, `schemas`, `describe`, `check`, `migrate`) | yes | yes, beside the running process |
| `cluster.mode: distributed`, `walle cluster` | yes | refused |
| Roles split across processes | yes | refused (one `walle run` per file) |
| `system_db_pool` | used | ignored, one warning |
| `walle migrate --require-stopped` | heartbeat check | the lock: a pending migrate is always refused while `run` holds it |
| Helm `migrations.strategy` | `auto`, `hook`, `initContainer` | `auto` only |

**Measured locally (measurements, not claims).** `docker build` on linux/arm64 (Docker Desktop on macOS, 2026-12-10): the
image is 97,967,353 bytes (98 MB), under the 120 MB gate; the binary in it is 56,776,960 bytes (E6). The compose smoke's
SQLite pass and the kind e2e with `sqlite-values.yaml` (kill -9 of the walle process, `Recreate` rollout) passed locally.
No throughput or latency was measured for SQLite, and the docs make no performance claim.

**Open items** (the controller finalizes this list in the final review).
- `lock::tests::lock_is_released_on_drop` (`crates/log-sqlite/src/lock.rs`) is flaky; to be fixed in the final wave.
- Deferred minors from the task reviews, listed in the decisions file under "Deferred minors"; triaged in the final review.
- Restore fingerprint (plan 15, L8): a restored backup keeps the log identity, so identity cannot tell it from the original; a fingerprint of the entry at K - 1 in the sink commit is a follow-up (`docs/superpowers/plans/2026-12-13-log-identity-decisions.md`).

## Python functions (plan 16c, 2026-12-14)

Pipelines can run typed Python functions (`pipelines[].functions`) in the `walle:<version>-python` image,
built from the Dockerfile's `python` target with the `python` cargo feature; the default binary and image have no
Python. Design, rulings and the execution record are in `docs/superpowers/plans/2026-12-14-transforms-decisions.md`
(P1 to P16, "Plan 16c execution record"); the user guide is `site/src/content/docs/concepts/python.md`.

**Release process changes.**
- `release.yml` also builds, scans (grype, same gate), smokes and pushes `walle:<version>-python` per architecture,
  merges it under `<version>-python`, and attests and signs it in `sign`; `edge.yml` publishes `:edge-python` and
  `:sha-<7>-python`.
- The SDK (`python/walle-sdk`, distribution `walle-sdk`) goes to PyPI from the `pypi` job, the only job that
  publishes there. It runs last (after every artifact job, `sign` and the draft release), only for a release tag
  push, never a dispatch, through the trusted publisher registered for `release.yml` and the `pypi` environment.
  **The upload waits for the owner's approval**: the owner sets required reviewers on the GitHub `pypi`
  environment (R33). An upload cannot be taken back.
- Before tagging `0.1.0-alpha.N`, set `python/walle-sdk/pyproject.toml`'s version to `0.1.0aN`:
  `scripts/sdk-version-check.sh` (in `just sdk-check` and release.yml's `version` job) fails on a mismatch.
- The `-python` image's size gate is 535 MB (owner-approved, R33); the default image keeps 120 MB.

## Developer loop (plan 16d, 2026-12-18)

A pipeline's transforms can be tried on the newest changes the log still retains, from the web UI (the Try tab),
the API (`POST /api/v1/pipelines/{pipeline}/dry-run`, `GET /api/v1/pipelines/{pipeline}/samples`) and the CLI
(`walle dev run`, `walle dev export`). Nothing is delivered, parked or committed. Design, rulings and the execution
record are in `docs/superpowers/plans/2026-12-14-transforms-decisions.md` (D1 to D11, P1 to P16, "Plan 16d
execution record"); the user guide is `site/src/content/docs/guides/developing-transforms.md`.

**What to know when you pick this up.**
- History is only what `log.retention.keep` keeps (default `0s`); with fewer samples than asked for, a request waits
  up to `wait` (API at most 20 s, CLI at most 10 min).
- The API and UI run the **deployed** pipeline; `walle dev` runs the **edited** config and function files, reading
  the log and the sources read-only.
- In an api-only process the API role has its own `PyStep` per pipeline; in a combined process it shares the
  workers' steps (and the interpreter lock), with its own `Chain` and stuck-call budget. It always has its own
  enrichment pool (at most 2 connections per enrichment database, lazily opened). An api-only
  process opens no dry-run enrichment connection at start; `walle check --connect` prepares the queries.
- An api-only process (any process without workers) loads its dry runs' functions at start: it starts the
  interpreter and reads the catalog of each source whose pipelines have functions, as a worker does. It loads them
  with a no-op meter (no `walle.transform.*` series, D11) and its type check messages start with `dry run: `. A
  pipeline whose functions fail that load gets no dev loop: one ERROR at start, and its dry run and export answer
  `503` "dry runs are unavailable: functions failed to load: <reason>"; the process still starts (ruling P15).
  Workers keep 16c's fatal load.
- The export is oldest first and holds row changes only (its `limit`/`--last` counts them), the dry run newest
  first. A partial export is flagged (`walle-skipped`, and `walle-skipped-reason` with the stage only, never the
  message; the CLI's exit code 3 unless `--allow-partial`; the UI's confirm). An empty export never overwrites
  anything (ruling P16): the CLI writes nothing and exits 4, the API answers an empty body with a `walle-hint`
  header, the UI says "Nothing to download".
- `walle dev` must not hold the stderr lock while it runs: other threads (the Python load, the type check
  thread, SQLite's connection threads) log to stderr. `crates/bin/walle/tests/dev_cmd.rs` runs the binary to
  guard it.
- The export golden (`crates/bin/walle/tests/golden/devloop_export.jsonl`) is read by the SDK's pytest harness;
  regenerate it with `WALLE_BLESS_DEVLOOP=1`.

**Release process changes.** None. No CI, `deny.toml`, `about.toml` or dependency change; the default build stays
Python-free.

**Open items.**
- Awaiting the coordinator's verification and the squash merge.
- Dry runs are measured by no benchmark, by design (no performance claims, no benchmarks on CI runners).
