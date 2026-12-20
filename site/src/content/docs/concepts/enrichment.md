---
title: Enrichment
description: Attach rows from a database table to each change, with one read-only query per batch, before the change is shaped and routed.
sidebar:
  order: 4.2
---

`enrich` attaches rows of a database table to the changes of the tables it matches. walle runs one
query per enrichment per batch, for the distinct join values of the batch, never one query per
change. The rows go in the change's `enriched` field, under the enrichment's name.

```yaml
pipelines:
  - id: orders-to-kafka
    source: main
    enrich:
      - name: customer # the key in `enriched`: a CEL identifier, unique in the pipeline
        tables: [ public.orders ] # schema-qualified globs
        query: "SELECT id, name, plan FROM customers WHERE id = ANY($1::int8[])"
        key: id # the result column matched against the join value
        join_on: "after.customer_id" # a delete gives null: no lookup (see `join_on` below)
        required: false # default; true fails a change that has no row
        dsn: postgres://reader:${REPLICA_PASSWORD}@replica:5432/app # default: the source's connection
        timeout: 5s # default; 1ms to 60s
        max_connections: 4 # default; 1 to 64
    columns:
      - tables: [ public.orders ]
        compute:
          {
            plan: "enriched.customer == null ? 'none' : enriched.customer.plan",
          }
    sink:
      kind: kafka
      config: { brokers: "localhost:9092", topic: "cdc.{table}" }
```

Enrichment runs after `filter` and before the [column rules](/walle/concepts/transforms/#column-rules)
and [Python transforms](/walle/concepts/python/), so both can read the looked-up rows (see
[Order](/walle/concepts/transforms/#order)).

Each change of `public.orders` is delivered with an `enriched` field right after `after`:

```json
"enriched": { "customer": { "id": 7, "name": "Ada", "plan": "pro" } }
```

`enriched` maps each enrichment that matches the change's table to its row, or to `null` when no
row matched or the join value was null. A change that no enrichment matches has no `enriched`
field, so a pipeline without `enrich` delivers exactly what it did before.

## The query

- The query takes exactly one parameter, `$1`. walle binds it as a `text[]` that holds the batch's
  distinct join values as text, so cast it as the column needs: `id = ANY($1::int8[])`,
  `id = ANY($1::uuid[])`, or `code = ANY($1)` for a text column.
- walle wraps the query as `SELECT (q.<key>)::text, to_jsonb(q) FROM (<query>) AS q`. `key` must
  be a column of the result, and each row reaches the change as its `to_jsonb` object: column
  names to JSON values. Select only the columns you need.
- A row matches the changes whose join value, as text, equals the `key` column's text exactly:
  `7` matches `7`, never `07`.
- When several rows have one key, the first in result order wins, and walle logs a WARN naming
  the enrichment at most once a minute. Use `DISTINCT ON` or `ORDER BY` to choose the row.
- At start walle prepares the wrapped query (it describes it, it never runs it). A syntax error, an
  unknown table or column, a type error, a parameter count other than 1, or a `key` the result
  lacks stops the start with an error that names `pipelines[i].enrich[j]`. A data-modifying CTE
  (`WITH d AS (DELETE ...)`) cannot be part of the wrapper's subquery, so it is rejected at start
  as an invalid query. `walle check --connect` runs the same check.

## `join_on`

`join_on` is a CEL expression on the change as read. It reads the same variables as `filter`; it
cannot read `enriched` or `out`. Its value selects the row.

- It must return an int, a string or a bool. A `uuid` or `numeric` column reads as a string in
  CEL, so it works as is. Any other value fails the change (stage `enrich`) with
  `join_on returned <type>; use int, text, uuid, decimal or bool`.
- A null value means no lookup: the enrichment is `null` in `enriched`.
- For a column that is not part of the key, use a plain `after.customer_id`. A delete has no
  `after`, so it gives null: no lookup and no error, and the delete is delivered with `null` in
  `enriched`.
- Under the default `REPLICA IDENTITY`, a delete's `before` is null too: its key columns are only
  in `key`. To join on a key column, use `key.<column>` (for example `key.id`), which every
  change has, deletes included.
- To enrich deletes on a non-key column, the table needs `REPLICA IDENTITY FULL`, so that
  `before` holds the deleted row. Guard both rows:
  `after != null ? after.customer_id : (before != null ? before.customer_id : null)`. Without the
  `before != null` guard the expression fails every delete under the default identity, since
  reading a column of a null `before` inside a condition is an error (see the next point).
- Only a plain `after.x` or `before.x` on a null row, or a column the row lacks, gives null. A
  missing column also logs a WARN at most once a minute per enrichment, since it is likely a
  typo. Every other error, `has()` on a null row included, fails the change with stage
  `enrich`, so a mistake is never a silent `null`.

## The `enriched` variable

`compute`, `drop_if`, `explode` and every `route` expression can read `enriched`: a map of
enrichment name to the row (a map) or `null`. `out.enriched` is the same map. `filter` and
`join_on` run before the lookup, so `enriched` there is a startup error
(`` `enriched` is not available in filter or join_on ``). A filter on an enriched value is a
`drop_if`.

## `required`

With `required: false` (the default) a change whose join value matches no row gets `null`. With
`required: true` it fails under `on_transform_error`, stage `enrich`, with
`enrich <name>: no row for key <value>`.

## Failures

A lookup that fails (a query error, a timeout or a lost connection) fails every change of the
batch that needed that enrichment. It is a retryable failure, handled like a sink failure under
the pipeline's guarantee:

- `at_least_once`: the change is parked retrying behind its key, counted in `walle.retries` and
  `walle.parked`, with `last_error` `enrich <name>: <message>`. Changes that needed no failing
  enrichment are delivered.
- `exactly_once`: nothing is written or committed for the batch. The write, lookups included, is
  retried after the backoff of a sink transaction retry (100 ms doubling to 30 s). On the log
  path a failed lookup counts only in `walle.enrich.errors`; on the retry path each parked change
  that needed it also counts in `walle.retries`.
- `at_most_once`: the change is tombstoned `transform_failed`. Changes that needed no failing
  enrichment are delivered.

An enrichment database that cannot be reached at start does not stop walle. The start waits at
most 2 s for the enrichment queries; one with no answer by then counts as unreachable. The
workers start, and their lookups fail with `connect` (handled as above) until the database
answers. walle
keeps preparing the query with the backoff it uses for its other connections (100 ms doubling to
30 s) and logs a WARN per failed attempt (at most one per 30 s per enrichment). Until the query is
prepared, `/readyz` is not ready, with the component `enrich:<pipeline>/<name>` not ready, and the
gauge `walle.enrich.ready` is 0. `walle check --connect` reports it as a warning,
`cannot reach the enrichment database`. A query found invalid only once the database answers
cannot stop a running process: walle logs it as an ERROR, the enrichment stays not ready, and its
lookups keep failing as retryable until the query or the schema is fixed.

## Read-only and cost

- Enrichment never writes. Every enrichment session is read-only
  (`default_transaction_read_only=on`, `application_name` `walle_enrich`), and each lookup runs in
  `BEGIN READ ONLY` with `SET LOCAL statement_timeout` set to `timeout`. A query that tries to
  write fails the batch as a query error and never commits.
- Each process opens one small pool per distinct DSN, shared by every enrichment on that DSN
  across pipelines, and sized by the largest `max_connections` among them. That pool serves every
  partition of every pipeline on that DSN in the process, so size `max_connections` to the
  partitions that look up at the same time. A pool that runs out shows as `connect` errors in
  `walle.enrich.errors`.
- Each batch that needs a lookup adds one query round trip per enrichment it needs. A pipeline
  without `enrich` runs no query. The `transform` phase of `walle.worker.phase.duration` includes
  the lookup time.
- `dsn` points an enrichment at another database, such as a read replica, to keep the queries off
  the primary. It is a `postgres://` or `postgresql://` URL, read like a source `connection`.
  `walle describe`, the API and errors show it as `<redacted>`, always. `query` and `join_on` are
  shown as written, with `${NAME}` references intact.
- walle keeps no copy of the rows it reads: nothing a query returns outlives its batch, so every
  batch reads the database.

## Point in time

Enrichment reads the row as of delivery time, not as of the change's position in the source's
history. A retry or a redelivery runs the lookup again, so it can see different data than the
first attempt. On a read replica the row can also be behind the source. Under `exactly_once`, the
enriched output can differ between a failed attempt and its redelivery, while the idempotency
keys stay the same.

## Metrics

Each records the labels `pipeline` and `enrichment`:

- `walle.enrich.duration`: histogram, seconds, one lookup.
- `walle.enrich.keys`: counter, distinct join values looked up.
- `walle.enrich.rows`: counter, rows the lookups matched.
- `walle.enrich.errors`: counter of failed lookups, with `kind` (`timeout`, `query` or `connect`).
- `walle.enrich.ready`: gauge, 1 once the query is prepared, 0 until then. It means "query
  prepared", not "database reachable": it stays 1 through a later outage, which shows in
  `walle.enrich.errors{kind="connect"}` instead.

## Limitations

- Enrichment reads the row at delivery time, so a redelivery can carry newer data (see
  [Point in time](#point-in-time)).
- Enrichment reads Postgres only, through the `dsn` given or the source's own connection.
