---
title: Filtering and routing
description: Choose which changes reach a sink, shape their columns, and route them with CEL expressions.
sidebar:
  order: 4
---

A pipeline can choose which changes of its source reach the sink (`tables`, `ops`, `filter`),
what they carry from other tables (`enrich`), what they look like (`columns`) and where they go
(`route`). Filters and routes are
[CEL](https://cel.dev) expressions evaluated per change by the worker, after it reads the log,
so the log and the source are untouched. With none of these set, a pipeline passes every change
as is, at no added cost. Typed Python functions can transform changes too, after `columns` and
before `route` (see [Python functions](/walle/concepts/python/)).

The keys are in the configuration reference under
[`pipelines`](/walle/reference/configuration/#pipelines),
[`pipelines[].tables`](/walle/reference/configuration/#pipelinestables) and
[`pipelines[].columns[]`](/walle/reference/configuration/#pipelinescolumns). Because the worker
applies them, a changed config applies to the same history (see [Config changes](#config-changes)).

```yaml
pipelines:
  - id: orders-to-kafka
    source: main
    tables:
      include: [ public.orders, "sales.*" ] # schema-qualified globs; omitted: every table
      exclude: [ "public.*_audit" ] # exclude wins over include
    ops: [ insert, update, delete, read ] # omitted: all six
    filter: "op == 'delete' || after.status != 'draft'"
    columns: # the first rule whose tables match a change applies
      - tables: [ public.orders ]
        exclude: [ internal_note ] # or include: [...], not both
        rename: { customer_email: email }
    route: # fields are what the sink declares
      topic: "'cdc.' + schema + '.' + table"
      headers: "{'tenant': string(after.tenant_id)}"
    on_transform_error: dead # dead (default) | skip
    sink:
      kind: kafka
      config: { brokers: "localhost:9092", topic: "cdc.{table}" }
```

Order of evaluation per change: `tables`, `ops`, `filter`, `enrich` (one query per batch, see
[Enrichment](#enrichment)), then `columns` and `route`. `filter` and
`route` see the change as read from the source (every column, source names); `columns` shapes only
what the sink receives. `route` can also read `out`, the change as delivered (see
[Transforms](#transforms)). Filtering decisions are made per change, so an expression runs once for
every change that reaches it. See [Route errors](#route-errors) for which error comes first.

## Tables and ops

- `tables.include` / `tables.exclude`: globs of the form `schema.table`. `*` matches any run of
  characters except `.`, `?` one character except `.`; a pattern needs exactly one `.` (`users`
  or `a.b.c` is a startup error). Matching is case-sensitive on the stored names (unquoted
  Postgres names are lowercase). `exclude` wins. Omitted `include` means every table.
- `ops`: any of `insert`, `update`, `delete`, `truncate`, `message`, `read` (`read` is a
  backfill's row). Omitted means all.
- An empty `ops: []`, `tables.include: []`, a column rule with `tables: []` or `include: []` is a
  startup error (it would match nothing; omit the field instead). To pause a pipeline, use
  `filter: "false"`.

Table names containing a `.` cannot be matched by `tables` globs (the `.` separates schema and
table).

## `filter` and `route` (CEL)

Expressions are [CEL](https://cel.dev). `filter` must return `true` for the change to pass.
Standard functions plus the strings, math, lists, sets, encoders and bindings extensions are
available. Variables:

| name                        | type                   | value                                                                                                     |
| --------------------------- | ---------------------- | --------------------------------------------------------------------------------------------------------- |
| `op`                        | string                 | `insert`, `update`, `delete`, `truncate`, `message`, `read`                                               |
| `source`, `schema`, `table` | string                 | `schema` is the namespace (CEL reserves the word `namespace`)                                             |
| `key`                       | map                    | primary-key column name to value                                                                          |
| `before`, `after`           | map or null            | column name to value; `null` when the change carries no such row (`before` needs `REPLICA IDENTITY FULL`) |
| `changed`                   | list of string or null | names of the columns an update changed                                                                    |
| `schema_version`            | int                    |                                                                                                           |
| `txn`                       | map or null            | `id` int, `commit_time` timestamp, `seq` int, `last` bool                                                 |
| `origin`                    | map                    | `kind` (`stream` or `backfill`) and, for backfills, `backfill_id`                                         |

A change whose schema is unknown (`schema_version` 0) has positional column names `"1"`, `"2"`,
... as in the [webhook payload](/walle/sinks/webhook/).

### Values

Value mapping from Postgres types: null to null, bool to bool, integers to int, floats to double,
`numeric` to string (use `double(after.price)`), text and `uuid` (hyphenated lowercase) to string,
`bytea` to bytes, `json`/`jsonb` to the matching CEL map, list, int, double, string, bool or null,
`timestamp`/`timestamptz` to timestamp (UTC), `date` to timestamp at 00:00 UTC, `time` to duration
since midnight, `timetz` to string `HH:MM:SS.ffffff+hh:mm`, arrays to lists. `infinity` and
`-infinity`, and dates or timestamps outside the range walle can represent, read as the strings
`"infinity"` and `"-infinity"`, so a timestamp comparison on them fails (see [Errors](#errors))
instead of quietly passing.

### Checking

At startup walle checks that an expression parses, that every variable it reads is one of the
names above (or bound by a macro) and that every function exists. It does not type-check: a
`filter` that returns something other than a bool, a route field of the wrong type, or
`after.missing_column` on a row without it is found only when it runs, on a change, and goes
through `on_transform_error`. Try an expression on real data before relying on it.

### Null rows

Null rows are the usual trap. `after.x` fails on a null row: deletes and truncates have no
`after`, and `before` is null unless the table has `REPLICA IDENTITY FULL`. With the defaults
(`on_transform_error: dead`, `exhausted: block`) a filter such as `after.status == 'active'` parks
every delete dead and blocks its key. Guard it: `op == 'delete' || after.status == 'active'`, or
`after != null && after.status == 'active'`. Likewise `changed` is null for most Postgres changes
(it is set only when an update has unchanged TOAST columns), so write
`changed != null && 'x' in changed`; an unchanged TOAST column reads as null in `after`.

`before`, `after` and `changed` are converted only when an expression reads them.

## `columns`

A list of rules; the first whose `tables` match a change applies (a change no rule matches passes
unchanged). A rule has `include` or `exclude` (not both) and an optional `rename` map, all on the
source column names, applied to `before`, `after` and `changed`.

- Primary-key columns always stay: `include` without one keeps it, `exclude` naming one keeps it
  and logs a WARN. `rename` of a key column renames it in `key`, `before` and `after`.
- **A misspelled name in `exclude` fails open.** A column that does not exist is ignored: the
  change is delivered with the column you meant to hide, and walle logs one WARN per partition and
  table version. Check the names against `walle schemas`, and watch for that WARN after a schema
  change.
- A change whose schema is unknown cannot be projected safely, so a change a rule matches but whose
  schema is missing is a transform error (stage `columns`).
- `message` changes carry no rows and pass unchanged.

## `route`

`route` maps field names to CEL expressions that run per change; the fields are what the sink
declares, and an undeclared field is a startup error that lists the declared ones. An expression
that returns `null` leaves its field unset (the sink's default applies).

| sink      | field              | type                     | effect                                                                                                                                                                                                                                                       |
| --------- | ------------------ | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `kafka`   | `topic`            | string                   | replaces the `topic` template for this record; an illegal name is a fatal delivery error                                                                                                                                                                     |
| `kafka`   | `headers`          | map of string to string  | added to the record; a name starting with `walle-` or equal to `traceparent` is rejected                                                                                                                                                                     |
| `kafka`   | `key`              | string                   | replaces the record key with these bytes; an empty one is a Fatal error for that record (see [Re-keying](#re-keying))                                                                                                                                        |
| `nats`    | `subject`          | string                   | replaces the `subject` template for this message (see [Subjects and keys](/walle/sinks/nats/#subjects-and-keys))                                                                                                                                             |
| `nats`    | `headers`          | map of string to string  | added to the message (see [Message](/walle/sinks/nats/#message) for the rules)                                                                                                                                                                               |
| `sqs`     | `queue_url`        | string                   | replaces the configured `queue_url` for this message; a malformed URL, or one in another region than the sink's client, is a fatal delivery error (see [Target and routing](/walle/sinks/sqs/#target-and-routing))                                           |
| `sqs`     | `message_group_id` | string                   | replaces the key-derived `MessageGroupId` on a FIFO queue (1 to 128 characters of letters, digits and punctuation)                                                                                                                                           |
| `sqs`     | `attributes`       | map of string to string  | added to the message as `String` attributes, within the 10-attribute cap (see [Message](/walle/sinks/sqs/#message) for the rules)                                                                                                                            |
| `sns`     | `topic_arn`        | string                   | replaces the configured `topic_arn` for this message (see [Target and routing](/walle/sinks/sns/#target-and-routing))                                                                                                                                        |
| `sns`     | `message_group_id` | string                   | replaces the key-derived `MessageGroupId` on a FIFO topic; on a standard topic it is a fatal delivery error                                                                                                                                                  |
| `sns`     | `attributes`       | map of string to string  | added to the message, as for `sqs`                                                                                                                                                                                                                           |
| `redis`   | `stream`           | string                   | replaces the `stream` template for this entry (a key of 1 to 1024 bytes; see [Streams and keys](/walle/sinks/redis/#streams-and-keys))                                                                                                                       |
| `redis`   | `fields`           | map of string to string  | added to the entry as further fields; `payload`, `walle-*` and `traceparent` names are reserved                                                                                                                                                              |
| `webhook` | `path`             | string starting with `/` | appended to the configured URL's path; must not contain `?`, `#`, `\`, or `.`/`..` segments (also percent-encoded) and must stay under the base path, else a fatal delivery error                                                                            |
| `webhook` | `headers`          | map of string to string  | merged over the configured headers (a route header replaces a configured one of the same name); a name starting with `walle-`, `idempotency-key`, `traceparent`, `content-type`, `content-length`, `transfer-encoding`, `host` and `connection` are rejected |
| `stdout`  | none               |                          |                                                                                                                                                                                                                                                              |

Without a `key` route, the Kafka record key stays walle's group key. The webhook always POSTs and cannot be routed beyond its path.
A webhook batch whose changes route differently is split into consecutive runs of equal route,
posted in order. A failed run fails the whole batch (the sink takes a batch all or nothing), so
earlier runs of that batch may be delivered again on retry.

### Ordering

walle hands one key's changes to the sink in log order. If a route depends on row values, one
key's changes can go to different topics, subjects or paths (an update that moves a row from
status `a` to status `b`), and no consumer can see an order across them. walle logs a WARN at
startup for each pipeline whose route reads any variable other than `source`, `schema`, `table`
and `key` (so `op`, `origin`, `txn`, `schema_version`, `before`, `after` and `changed` all count:
an insert and a delete of one key can route differently). Only a route built from `source`,
`schema`, `table` and `key` keeps one key on one target.

## Transforms

A `columns` rule can also compute, convert, hide, hash, add, drop and fan out. These are fields of
the rule, next to `include`, `exclude` and `rename`. They are built in, run per change, and need
no code. Each rule can have a `name`, which labels its [metrics](#metrics); the default is
`columns[<index>]`.

```yaml
columns:
  - tables: [ public.orders ]
    name: orders
    compute: # new columns, from CEL expressions on the change as read
      total: "after.price * double(after.qty)"
    cast: { qty: int } # text, int, float, decimal, bool or json
    mask: { card_number: { keep_last: 4 } } # 5551234567 becomes ****4567
    hash: # lowercase hex HMAC-SHA256; the same value and key give the same hash
      columns: [ email ]
      key: ${HASH_KEY} # at least 16 bytes
    set: { source_system: billing } # a fixed value; ${NAME} reads the environment
    drop_if: "out.after.status == 'test'" # true drops the change
    explode: # one change per list element
      expr: "after.lines"
      as: line
```

- `compute` adds a column to `after`. The expression reads the change as read, like `filter`, and
  may return any type; a list or map becomes JSON.
- `cast` converts a column to `text`, `int`, `float`, `decimal`, `bool` or `json`. A value that
  cannot be converted fails the change. A null stays null.
- `mask` keeps `keep_first` characters at the start and `keep_last` at the end, and replaces the
  rest with `****`. The result is text. A short value becomes just `****`. A `mask` on a key
  column fails the change: it would merge distinct keys. Use `hash` there (see
  [Re-keying](#re-keying)).
- `hash` replaces the listed columns with a keyed hash. The key is shown as `<redacted>` by
  `walle describe`, the API and errors, always.
- `set` adds a column with a fixed value: a string, number, boolean or null.
- `drop_if` is a CEL expression returning a bool. When it is true, the change is filtered out
  (reason `drop_if`).
- `explode` is a CEL expression returning a list. Each element goes in the column named by `as`,
  and each becomes one output change. An empty list filters the change out (reason
  `explode_empty`). A change with no `after` (a delete) is not fanned out.

Each column is shaped by only one of `cast`, `mask` and `hash`. `mask`, `hash` and `cast` are
applied to `key`, `before` and `after`, so shaping a key column changes the record key (see
[Re-keying](#re-keying)).

### The `out` variable

`drop_if`, `explode` and `route` can read `out`: the change as it will be delivered, with
renamed, masked, cast, computed and static columns. `out` has the same fields as the other
variables (`op`, `key`, `before`, `after` and so on). `after`, `before` and `key` keep meaning the
change as read, with source names: a `route` or `drop_if` written before these fields existed
means what it did.

```yaml
columns:
  - tables: [ public.users ]
    rename: { email: contact }
    drop_if: "out.after.contact.endsWith('@test.example')"
route:
  headers: "{'tier': string(out.after.tier)}"
```

### Order inside a rule

1. `compute`, on the change as read.
2. `cast`, `mask` and `hash`, on the source-named columns.
3. `include`, `exclude` and `rename`.
4. The computed and `set` columns are appended to `after` only. `include`, `exclude` and `rename`
   never touch them, so an `include` list does not drop a computed column.
5. `drop_if`, then `explode`, on the shaped change.

`route` then runs per output. `drop_if` and `explode` run after the rule's shaping, so `out` has
the shaped columns.

A computed or `set` name that is already a column of the table fails the change. `mask` or `hash`
naming a column the table lacks also fails the change, so a typo never delivers the real column.
`cast` on a missing column logs a WARN and leaves the change as is.

### Route errors

A `route` that does not read `out` is evaluated after `filter` and before the column rule, on the
change as read. Its errors come before `columns`, `compute`, `drop_if` and `explode` errors, and
before `drop_if` and `explode` filtering. So a `drop_if` cannot guard it: a route that fails on a
change fails it even if `drop_if` would drop it. A `filter` can guard it, because `filter` runs
first: a change `filter` rejects never reaches the route. A route that reads `out` runs after the
rule, and the rule's errors come first.

### Fan-out

`explode` turns one input into several outputs.

- The outputs of one input are delivered together, in order, in the input's place in the log, so
  per-key order holds.
- Each output after the first carries `output_index` (0-based): the payload field `output_index`
  and the `walle-output-index` header or field. They are present only when the index is above 0, so
  a change that is not fanned out looks exactly as before. Each output has its own idempotency key.
- A receiver that needs exact order and applies a change only when it is newer must compare
  `(offset, output_index)`, not `offset` alone (see
  [Delivery](/walle/concepts/delivery/#per-key-order-and-stale-deliveries)).
- An input's outputs succeed or fail as one unit. Under `at_least_once`, if one fails, walle parks
  the input and redelivers all of its outputs; the ones that were delivered carry the same
  idempotency keys. Under `exactly_once`, a rejection of one output rejects all of them.
- Under `exactly_once`, one input may have at most `max_batch` outputs. More than that fails the
  input under `on_transform_error`. Transactions are cut at input boundaries, never inside a
  fan-out. Outside `exactly_once`, one input's fan-out size is not capped.
- `walle tail` shows every output of a fan-out under the entry's one event id, and its `limit`
  counts outputs.

### Re-keying

The Kafka `key` route field sets the record key. Partitioning still follows the source key, so two
source keys that share a new key can be on different partitions, and their order is not
guaranteed. walle logs a WARN at load for each pipeline whose route sets `key`. walle's own
ordering and failure handling keep using the source key.

Shaping a key column also changes the delivered `key`, and with it the Kafka record key:

- `hash` keeps distinct keys distinct, and is allowed.
- `cast` can give two source keys one new key (`07` and `7` both cast to the `int` 7). walle logs
  a WARN once per table and schema version: partitioning still follows the source key, so the
  order across source keys that share a new key is not guaranteed.
- `mask` would merge distinct keys, so it fails the change (stage `columns`) with
  `mask on key column <name> would merge distinct keys; use hash`.

### Determinism

Transforms must be deterministic: the same input must give the same outputs. walle runs them again
whenever a change is redelivered (see [Config changes](#config-changes)). The built-ins are
deterministic. The `hash` key must stay stable: if it changes, so do the hashes. Enrichment is the
one exception: a redelivery reads the database again (see [Point in time](#point-in-time)).

### Metrics

Each rule records `walle.transform.duration` (histogram, seconds) and `walle.transform.outputs`
(counter) with the labels `pipeline` and `function`, which is the rule's `name` or `columns[i]`.
`walle.transform.duration` covers rules with a transform step (`compute`, `cast`, `mask`, `hash`,
`set`, `drop_if` or `explode`); a rule with only `include`, `exclude` and `rename` is not timed.
`walle.transform.outputs` counts what the rule produced, not what was delivered. A change that a
later step or the sink drops is still counted, and an `exactly_once` tick that stalls and is
redone counts its batch again. Errors count in `walle.transform.errors`; see
[Monitoring](/walle/operations/monitoring/#metrics).

## Enrichment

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

Each change of `public.orders` is delivered with an `enriched` field right after `after`:

```json
"enriched": { "customer": { "id": 7, "name": "Ada", "plan": "pro" } }
```

`enriched` maps each enrichment that matches the change's table to its row, or to `null` when no
row matched or the join value was null. A change that no enrichment matches has no `enriched`
field, so a pipeline without `enrich` delivers exactly what it did before.

### The query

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

### `join_on`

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

### The `enriched` variable

`compute`, `drop_if`, `explode` and every `route` expression can read `enriched`: a map of
enrichment name to the row (a map) or `null`. `out.enriched` is the same map. `filter` and
`join_on` run before the lookup, so `enriched` there is a startup error
(`` `enriched` is not available in filter or join_on ``). A filter on an enriched value is a
`drop_if`.

### `required`

With `required: false` (the default) a change whose join value matches no row gets `null`. With
`required: true` it fails under `on_transform_error`, stage `enrich`, with
`enrich <name>: no row for key <value>`.

### Failures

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

### Read-only and cost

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

### Point in time

Enrichment reads the row as of delivery time, not as of the change's position in the source's
history. A retry or a redelivery runs the lookup again, so it can see different data than the
first attempt. On a read replica the row can also be behind the source. Under `exactly_once`, the
enriched output can differ between a failed attempt and its redelivery, while the idempotency
keys stay the same.

### Enrichment metrics

Each records the labels `pipeline` and `enrichment`:

- `walle.enrich.duration`: histogram, seconds, one lookup.
- `walle.enrich.keys`: counter, distinct join values looked up.
- `walle.enrich.rows`: counter, rows the lookups matched.
- `walle.enrich.errors`: counter of failed lookups, with `kind` (`timeout`, `query` or `connect`).
- `walle.enrich.ready`: gauge, 1 once the query is prepared, 0 until then. It means "query
  prepared", not "database reachable": it stays 1 through a later outage, which shows in
  `walle.enrich.errors{kind="connect"}` instead.

## Errors

A filter or route expression that errors, a non-bool filter result, a bad route value, a column
rule that cannot be applied (stage `columns`, or `compute` for `compute`, `drop_if` and `explode`
expressions), or a `join_on` that fails or a `required` enrichment with no row (stage `enrich`) is
a transform error for that change. It is counted in
`walle.transform.errors`, logged as a WARN (at most one per minute per partition, with the number
suppressed) and handled by
[`on_transform_error`](/walle/reference/configuration/#pipelines):

- `dead` (default): the change is parked dead with `last_error` `<stage>: <message>`, so
  `walle dlq list` shows it and later changes of its key follow `on_failure.exhausted` (see
  [Dead-letter queue](/walle/concepts/dlq/)). Under `at_most_once`, which does not park, it leaves
  a `transform_failed` tombstone instead.
- `skip`: the change is committed past, with a `transform_skipped` tombstone.

An expression's error names its kind and the types involved, never a value, key or the
expression (`route: topic: cel: unsupported operator add (string, int)`).

Under `at_most_once`, the tombstones of transform errors are written before the batch commits, so
a crash re-writes one rather than losing it.

## Config changes

Parked changes keep the change as read. When a parked change is retried, the current transform runs
again: one the new config filters out is removed from the parked store (counted in
`walle.filtered`), one that now fails is handled by `on_transform_error`. Changes already delivered
are not revisited. Changes of the same pipeline already in the log are filtered by the new config
from the next read.

## Cost

Measured with `crates/transform/examples/bench.rs`, release build, Apple M2 Pro, 10-column insert,
each figure includes about 0.5 µs of the benchmark's own clone of the change:

| configuration                             | per change |
| ----------------------------------------- | ---------- |
| none (identity)                           | 0.50 µs    |
| `tables` / `ops` only                     | 0.55 µs    |
| `columns` exclude and rename              | 0.76 µs    |
| `route.topic`                             | 1.1 µs     |
| `filter` on `op` and `after.status`       | 1.7 µs     |
| `filter` with `endsWith` and an age check | 2.2 µs     |
| all of them                               | 3.4 µs     |

## Limitations

- Expressions are not type-checked at startup (see [Checking](#checking)).
- A misspelled name in a column rule's `exclude` delivers the column it was meant to hide.
- A route that depends on row values can send one key's changes to different targets, and their
  order across targets is not kept.
- A webhook batch that routes to several paths is posted as several requests; if one fails, the
  batch is retried and the requests before it can be delivered again.
- Enrichment reads the row at delivery time, so a redelivery can carry newer data (see
  [Point in time](#point-in-time)).
