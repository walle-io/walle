---
title: Transforms
description: Reshape changes before they reach the sink, with built-in column rules, enrichment and Python, and how walle orders and delivers what they produce.
sidebar:
  order: 4.1
---

Transforms change what a sink receives: which columns a change carries, what their values look
like, extra fields computed from the row or looked up elsewhere, and how many changes one input
becomes. walle runs them in the worker, per pipeline, after it reads the internal log, so the log
and the source stay untouched. A pipeline with no transforms delivers every change as it was read,
at no added cost.

There are three ways to transform, and a pipeline can combine them:

- **Column rules** (`columns`): built-in, declared in `walle.yaml`, no code. They select, rename,
  compute, cast, mask, hash, add, drop and fan out columns and changes. This page covers them.
- **[Enrichment](/walle/concepts/enrichment/)** (`enrich`): attaches rows read from a database
  table to each change, one query per batch.
- **[Python transforms](/walle/concepts/python/)** (`functions`): typed Python functions, per
  change or per batch with Polars, for anything the built-ins don't cover.

To try a pipeline's transforms on real changes before deploying them, see
[Developing transforms](/walle/guides/developing-transforms/).

## Order

For each change, walle runs the stages in this order:

1. `tables` and `ops` select the changes the pipeline takes.
2. `filter` drops changes, on the change as read (see [Filtering and routing](/walle/concepts/routing/)).
3. `enrich` looks up rows for the changes still wanted, one query per batch.
4. The `columns` rule that matches the change's table shapes it.
5. Python `functions` run in list order, each on the previous one's outputs.
6. `route` runs per output and picks its topic, path, headers or key.

A stage that fails a change hands it to `on_transform_error` (see [Errors](#errors)).

## Column rules

`columns` is a list of rules. The first whose `tables` match a change applies; a change no rule
matches passes unchanged.

### Selecting and renaming columns

A rule has `include` or `exclude` (not both) and an optional `rename` map, all on the source
column names, applied to `before`, `after` and `changed`.

```yaml
columns:
  - tables: [ public.orders ]
    exclude: [ internal_note ] # or include: [...], not both
    rename: { customer_email: email }
```

- Primary-key columns always stay: `include` without one keeps it, `exclude` naming one keeps it
  and logs a WARN. `rename` of a key column renames it in `key`, `before` and `after`.
- **A misspelled name in `exclude` fails open.** A column that does not exist is ignored: the
  change is delivered with the column you meant to hide, and walle logs one WARN per partition and
  table version. Check the names against `walle schemas`, and watch for that WARN after a schema
  change.
- A change whose schema is unknown cannot be projected safely, so a change a rule matches but whose
  schema is missing is a transform error (stage `columns`).
- `message` changes carry no rows and pass unchanged.

### Computing and shaping values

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

## The `out` variable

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

## Order inside a rule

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

## Fan-out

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

## Re-keying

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

## Determinism

Transforms must be deterministic: the same input must give the same outputs. walle runs them again
whenever a change is redelivered (see [Config changes](#config-changes)). The built-ins are
deterministic. The `hash` key must stay stable: if it changes, so do the hashes. Enrichment is the
one exception: a redelivery reads the database again (see [Point in time](/walle/concepts/enrichment/#point-in-time)).

## Metrics

Each rule records `walle.transform.duration` (histogram, seconds) and `walle.transform.outputs`
(counter) with the labels `pipeline` and `function`, which is the rule's `name` or `columns[i]`.
`walle.transform.duration` covers rules with a transform step (`compute`, `cast`, `mask`, `hash`,
`set`, `drop_if` or `explode`); a rule with only `include`, `exclude` and `rename` is not timed.
`walle.transform.outputs` counts what the rule produced, not what was delivered. A change that a
later step or the sink drops is still counted, and an `exactly_once` tick that stalls and is
redone counts its batch again. Errors count in `walle.transform.errors`; see
[Monitoring](/walle/operations/monitoring/#metrics).

## Errors

A filter or route expression that errors, a non-bool filter result, a bad route value, a column
rule that cannot be applied (stage `columns`, or `compute` for `compute`, `drop_if` and `explode`
expressions), a `join_on` that fails or a `required` enrichment with no row (stage `enrich`), or a
Python function that raises or returns an output walle cannot deliver (stage `python`) is a
transform error for that change. A failed enrichment lookup or a Python timeout is not: those are
retried like a sink failure (see [Enrichment](/walle/concepts/enrichment/#failures) and
[Python transforms](/walle/concepts/python/#failures-and-timeouts)). A transform error is counted in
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
