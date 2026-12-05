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

- _Per-key order._ For one key, a sink sees every change from transactions that finished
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
- _A unique key is required._ The table must be published by the source's publication and have
  a key the backfill can read it in: its primary key, its replica identity index, or a unique key
  you declare (see [Tables without a primary key](#tables-without-a-primary-key)). Otherwise the
  backfill fails, and `walle backfill status` shows why. A backfill also fails when its filter is
  rejected by the source, or its table is dropped.
- _Nothing is written to the source._ Chunks are read in `READ ONLY` transactions; the backfill
  state lives in walle's system DB (schema `walle`).

## Tables without a primary key

A backfill reads its table in key order, one chunk after the other, so it needs a unique key
without NULLs. It uses, in this order:

1. The key declared with `walle backfill start --key a,b` (or `key` in the API and the web UI's
   start dialog). It must be the columns, in this order, of a unique btree index that is valid, not
   partial, not on expressions and not deferrable, over `NOT NULL` columns. Otherwise the backfill
   fails, and the message names each candidate index and why it does not fit. A declared key
   overrides the primary key.
2. The primary key.
3. The replica identity index (`ALTER TABLE ... REPLICA IDENTITY USING INDEX <index>`); Postgres
   already requires it to be unique, non-partial and over `NOT NULL` columns.

With none of these, the backfill fails with a message naming `--key`. `walle backfill status`
shows the key a backfill reads in, for example `key: replica_identity (id)`. The key is resolved
when the backfill starts and checked again at every chunk, at that chunk's snapshot. If it changed
in between (the index was dropped, or the primary key replaced), the chunk is retried, and after
five retries the backfill fails with the reason
(`walle.backfill.chunks{outcome="abandoned",reason="key_changed"}` counts the retries); the
cursor is never reinterpreted in another key.

**The table's changes must carry a key too.** A backfill orders its rows against the stream per
key, so a table whose changes carry no key cannot be backfilled, whatever key the backfill would
read in. That is a table with `REPLICA IDENTITY NOTHING`, `REPLICA IDENTITY DEFAULT` without a
primary key, or `REPLICA IDENTITY USING INDEX` whose index was dropped. Its changes would all share
one empty key, so any concurrent change would evict whole chunks and lose their rows. Such a
backfill fails at once, with a message naming the fix: `ALTER TABLE ... REPLICA IDENTITY USING
INDEX <index>` (a unique index over `NOT NULL` columns) or `ALTER TABLE ... REPLICA IDENTITY
FULL`. walle never alters the source. A table that becomes keyless while it is copied fails the
same way at its next chunk. A `REPLICA IDENTITY FULL` table without a primary key or replica
identity index needs `--key`.

The publication must also replicate the columns the changes key by. Postgres 15+ accepts a
publication column list that leaves out the replica identity's columns (the primary key under
`DEFAULT`, the index's columns under `USING INDEX`) when the publication publishes only inserts;
the changes then key by whatever identity columns remain, none or not unique. A backfill of such a
table fails at once naming the columns left out, as does a chunk after the list changes; under
`REPLICA IDENTITY FULL` the list must keep the backfill's key. Add the columns to the publication's
column list (`ALTER PUBLICATION ... SET TABLE t (...)`) or change `REPLICA IDENTITY`.

`initial_snapshot` copies the tables that have a primary key or a replica identity index (and whose
changes carry a key, with the publication replicating its columns). It skips the others and names them in one warning, which points to
`walle backfill start --key`.

## Unchanged TOAST columns and follow-ups

Under the default replica identity, an update that leaves a TOASTed column unchanged carries NULL
for it and leaves it out of `changed` (see [Known limitations](/walle/limitations/#backfills)).
When such a partial update evicts a key from a chunk (the update came after the chunk's snapshot),
the stream alone would never give the sink that column's value. So the backfill remembers the key,
together with the chunk that evicted it, and reads it again in a _follow-up chunk_ before its next
chunk. A follow-up chunk reads only those keys, at a new snapshot, and is ordered against the
stream like any other chunk, with the same guarantees. Keys evicted by a full change (an insert, an
update carrying every column) or a delete are not read again: the stream already carries their
whole newer state.

A key that a partial update evicts again is retried, up to three attempts in all. Then it is given
up (`gave_up`): counted in a WARN log (the backfill and how many keys, never the keys), in
`walle.backfill.followups{outcome="gave_up"}` and in the backfill's stored count. Giving up loses
and reorders no change, since every change of the key reaches the sink from the stream. The sink
only lacks that key's unchanged TOAST columns until an update changes them, or until another
backfill of the key. A backfill with given-up keys still ends `completed`, and its status shows them: `walle backfill
status` prints `gave up: <count>` and the most recent keys, one `(a, b)` per line, and `--json` and
the API's `gave_up` field carry `count` and `recent_keys`. The list holds at most the last 100 keys,
oldest first, with the count exact; it says "last 100 of <count>" when it is cut. The keys are row
data: the API leaves `recent_keys` out without `data:read` (the `x-walle-redacted` header names it)
and keeps the count. The UI shows the count on the backfill's row, with the keys in an expandable
list. At most 50,000 keys per
backfill wait for a follow-up at once; keys over that are given up at once. In the tests, a 20,000
row table under four writers of partial updates gave up no key (see the
[follow-up metric](/walle/operations/monitoring/) for the other outcomes).

The keys waiting for a follow-up are stored with the backfill, so a restarted or failed-over reader
reads them again.

## Starting

The commands are [`walle backfill`](/walle/reference/cli/#walle-backfill). Backfills are copied by the reader of the source, so it must be running. The CLI
only records the request (it does not connect to the source), and the reader picks it up within a
second.

```bash
# One backfill per table (schema.table); optionally rows matching a SQL filter, and only for some
# pipelines of the source. Prints id, table and state per backfill.
walle backfill start --source main --table public.users --table public.orders \
  --filter 'id > 1000' --pipeline users-to-hook --config walle.yaml
# A table without a primary key or replica identity index: declare a unique key to read it in.
walle backfill start --source main --table public.events --key tenant_id,event_id --config walle.yaml
# All backfills, optionally of one source, or in some states (pending, running, completed,
# cancelled, failed); --json prints one array.
walle backfill list --source main --state running pending --config walle.yaml
# One backfill: state, key, rows, chunks, evicted rows, given-up keys (count and the last 100),
# estimated rows and progress %, cursor,
# error, and times. The estimate is the planner's (`pg_class.reltuples`), so progress is approximate.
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
      chunk_size: 5000 # most rows per chunk, 1 to 1,000,000
      chunk_bytes: 8MiB # bytes a chunk aims at, 64KiB to 1GiB
      max_tables: 2 # tables copied at once, 1 to 64
      max_pending_chunks: 2 # chunks between read and durable, 1 to 16
      max_rows_per_second: null # rows read per second across the source's tables, null: unlimited
      statement_timeout: 5min # limit of each chunk query, 0 (no limit) or 1ms to 24h
pipelines:
  - id: users-to-hook
    initial_snapshot: false # true: every published table of its source, this pipeline only
```

### Chunk size

A chunk is sized by bytes. The first chunk of a table reads at most 100 rows (or `chunk_size`, if
lower). Then each chunk's row limit becomes `chunk_bytes` divided by the average size of the rows
read so far (the received text of the replicated columns, weighted towards the latest chunk). The
limit grows at most four times per chunk, shrinks at once, and is never above `chunk_size`, which
stays the row cap. So narrow rows read in chunks of `chunk_size` rows after a few chunks, as
before, and wide rows, such as large TOASTed values, read fewer rows per chunk.

A chunk also stops reading after the row that brings it to `chunk_bytes`, even below its row
limit. That bounds the first chunk, read before any row was measured, and a chunk whose rows are
wider than the ones before. So a keyset chunk holds at most `chunk_bytes` plus one row. A
follow-up chunk reads every key it names (at most the sizer's row limit of keys), so it is bounded
by that limit times the row size instead; the limit follows the measured rows, so it stays near
`chunk_bytes` unless the keys' rows are much wider than the table's average. The reader's
memory for a source's backfills is about `max_tables × max_pending_chunks × chunk_bytes` (32 MiB
with the defaults) plus working copies. In the tests, 2,000 rows of 1 MiB with `chunk_bytes:
8MiB` read in chunks of about 8 MiB, and the reader's memory grew by 53 to 67 MiB.
`walle.backfill.chunk.bytes` shows the sizes read.

### Statement timeout

`statement_timeout` is set in each chunk's transaction, in place of the 30 s the reader's source
connections use otherwise. A chunk that exceeds it fails and is retried with a backoff; while a
backfill retries, `walle backfill status` shows the last error (cleared by the next durable chunk).
The tenth failure in a row of one kind (one SQLSTATE, such as a statement timeout) fails the
backfill; the source being unreachable never does. A filter that cannot use an index on a large
table is the usual cause: raise the timeout, set it to 0, or lower `chunk_size`.

## Idle sources

A chunk is placed in the log once the stream has passed the WAL position read with the chunk's
snapshot. When the source has no traffic, the reader learns that from the replication slot's
confirmed position. Postgres sends it a keepalive as soon as it has decoded WAL the slot has not
confirmed yet, so on an idle source a chunk usually waits well under a second (measured about
0.2 s after the last commit and 0.1 to 0.24 s after a `CHECKPOINT`, on a cluster nothing else
writes to).

One case waits longer: a chunk read right after the source switched to a new WAL segment with
`pg_switch_wal()`. Its position is the start of the new segment, where no record ends yet, so it
waits for the next record. Postgres's background writer writes one within about 15 seconds
(measured 7 to 13 s on Postgres 15 and 17). The backfill is not stuck; it proceeds as soon as the
position moves. A segment switch from `archive_timeout` on a quiet server is likely to behave the
same way, but that was not measured.

`wal_sender_timeout` does not shorten these waits, so there is no reason to lower it for
backfills. An idle walsender also sends a keepalive every `wal_sender_timeout / 2`, but the
keepalive that matters here comes right after new WAL: measured with the default 60 s and with
5 s, the waits were the same. walle never changes it; it stays the setting that decides how fast
Postgres detects a dead replication connection.

## Through the API and the web UI

The same operations are in the [management API](/walle/operations/api-and-tokens/#endpoints):
[start](/walle/reference/api/operations/start_backfills/),
[list](/walle/reference/api/operations/list_backfills/),
[status](/walle/reference/api/operations/get_backfill/) and
[cancel](/walle/reference/api/operations/cancel_backfill/). A backfill's `filter` is row data:
reading it needs `data:read` (see [Roles](/walle/operations/api-and-tokens/#roles-and-dataread)).
The [web UI](/walle/operations/web-ui/) has a backfills page. Known edge cases are under
[Known limitations](/walle/limitations/#backfills).
