---
title: Backfills
description: Copy a table's current rows to a source's pipelines, through the same log and workers as the stream.
sidebar:
  order: 6
---

A backfill copies a table's current rows to the pipelines of its source, through the same log and
workers as the stream. Use it to seed a new sink, to re-send a table after a sink was wrong, or to
snapshot everything when a source is first connected.

## What a sink receives

Every copied row is a change with `op: read` and `origin.kind:
backfill` (with the `backfill_id`, and `pipelines` when the backfill is limited to some pipelines;
a pipeline not named never sees the row). The row has the key and `after` of the stream's
changes, decoded exactly like a streamed row, and no `before`.

## Guarantees

- _Per-key order._ For one primary key, a sink sees every change from transactions that finished
  before the chunk's snapshot, then the row read, then every change from transactions that
  finished after it. A copied row never arrives after a newer change of its key, never overwrites
  one, and never makes a stream change disappear. A row whose key changed in the stream while its
  chunk was waiting is dropped from the chunk (it is counted as `evicted`); the stream already
  carries its newer state.
- _At-least-once._ A backfill that is redone (the reader restarted, a chunk was abandoned or its
  append failed) re-sends rows from its last durable cursor, so a sink can see a row twice. Sinks
  should upsert; `read` rows of one backfill with the same key carry the same state or a newer one.
- _Not a point-in-time snapshot of the table._ Each chunk is read in its own read-only
  transaction, so one backfill is consistent per chunk and per key, not across the whole table.
- _Primary key required._ The table must be published by the source's publication and have a
  primary key. Otherwise the backfill fails, and `walle backfill status` shows why. A backfill
  also fails when its filter is rejected by the source, or its table is dropped.
- _Nothing is written to the source._ Chunks are read in `READ ONLY` transactions; the backfill
  state lives in walle's system DB (schema `walle`).

## Starting

The commands are [`walle backfill`](/walle/reference/cli/#walle-backfill). Backfills are copied by the reader of the source, so it must be running. The CLI
only records the request (it does not connect to the source), and the reader picks it up within a
second.

```bash
# One backfill per table (schema.table); optionally rows matching a SQL filter, and only for some
# pipelines of the source. Prints id, table and state per backfill.
walle backfill start --source main --table public.users --table public.orders \
  --filter 'id > 1000' --pipeline users-to-hook --config walle.yaml
# All backfills, optionally of one source, or in some states (pending, running, completed,
# cancelled, failed); --json prints one array.
walle backfill list --source main --state running pending --config walle.yaml
# One backfill: state, rows, chunks, evicted rows, estimated rows and progress %, cursor, error,
# and times. The estimate is the planner's (`pg_class.reltuples`), so progress is approximate.
walle backfill status bf-1 --config walle.yaml
# Stop a pending or running backfill. Rows already delivered stay delivered. A finished backfill
# cannot be cancelled (an error).
walle backfill cancel bf-1 --config walle.yaml
```

`start` checks the source id and every `--pipeline` against the config (a pipeline must read that
source); it cannot tell whether a table exists, so an unknown table fails its backfill instead.
`--table` takes `schema.table` only, with unquoted names, and one backfill is made per table.

## Initial snapshot

With `initial_snapshot: true` on a source, the first start of the reader
with that setting creates a backfill of every table the publication holds at that moment, for
every pipeline of the source. On a pipeline, `initial_snapshot: true` does the same for that
pipeline only (so adding a pipeline later can seed just its sink). It happens once per setting:
later starts, and tables published later, copy nothing. To copy more, use `walle backfill start`.
The request is created before the stream starts, but the copy runs behind it like any backfill.

## Config

Per source, all optional (see [`sources[].backfill`](/walle/reference/configuration/#sourcesbackfill)):

```yaml
sources:
  - id: main
    initial_snapshot: false # true: every published table, all pipelines, on the first start
    backfill:
      chunk_size: 5000 # rows per chunk, 1 to 1,000,000
      max_tables: 2 # tables copied at once, 1 to 64
      max_pending_chunks: 2 # chunks between read and durable, 1 to 16
      max_rows_per_second: null # rows read per second across the source's tables, null: unlimited
      statement_timeout: 5min # limit of each chunk query, 0 (no limit) or 1ms to 24h
pipelines:
  - id: users-to-hook
    initial_snapshot: false # true: every published table of its source, this pipeline only
```

`statement_timeout` is set in each chunk's transaction, in place of the 30 s the reader's source
connections use otherwise. A chunk that exceeds it fails and is retried with a backoff; while a
backfill retries, `walle backfill status` shows the last error (cleared by the next durable chunk).
The tenth failure in a row of one kind (one SQLSTATE, such as a statement timeout) fails the
backfill; the source being unreachable never does. A filter that cannot use an index on a large
table is the usual cause: raise the timeout, set it to 0, or lower `chunk_size`.

## Idle sources

A chunk is placed in the log once the stream has passed the chunk's snapshot
point. When the source has no traffic, the reader only learns that from the replication slot's
confirmed position, which moves when Postgres sends a keepalive after some WAL activity (walle's
own log writes count when the system DB is on the same cluster). On a source with no WAL at all,
a backfill can therefore wait until the next write or keepalive; it is not stuck, and it
proceeds as soon as the position moves.

## Through the API and the web UI

The same operations are in the [management API](/walle/operations/api-and-tokens/#endpoints):
[start](/walle/reference/api/operations/start_backfills/),
[list](/walle/reference/api/operations/list_backfills/),
[status](/walle/reference/api/operations/get_backfill/) and
[cancel](/walle/reference/api/operations/cancel_backfill/). A backfill's `filter` is row data:
reading it needs `data:read` (see [Roles](/walle/operations/api-and-tokens/#roles-and-dataread)).
The [web UI](/walle/operations/web-ui/) has a backfills page. Known edge cases are under
[Known limitations](/walle/limitations/#backfills).
