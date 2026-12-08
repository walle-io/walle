---
title: Filtering and routing
description: Choose which changes reach a sink, shape their columns, and route them with CEL expressions.
sidebar:
  order: 4
---

A pipeline can choose which changes of its source reach the sink (`tables`, `ops`, `filter`),
what they look like (`columns`) and where they go (`route`). Filters and routes are
[CEL](https://cel.dev) expressions evaluated per change by the worker, after it reads the log,
so the log and the source are untouched. With none of these set, a pipeline passes every change
as is, at no added cost.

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

Order of evaluation per change: `tables`, `ops`, `filter`, `route`, `columns`. `filter` and
`route` see the change as read from the source (every column, source names); `columns` shapes only
what the sink receives. Filtering decisions are made per change, so an expression runs once for
every change that reaches it.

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

The Kafka record key stays walle's group key, and the webhook always POSTs; neither can be routed.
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

## Errors

A filter or route expression that errors, a non-bool filter result, a bad route value, or a
column rule that cannot be applied is a transform error for that change. It is counted in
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
