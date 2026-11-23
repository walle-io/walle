# walle

Open-source, horizontally scalable change data capture: Postgres → durable internal log → workers → sinks.
Built in Rust on top of [supabase/etl](https://github.com/supabase/etl).

Status: early scaffold. Design record: [HANDOFF.md](HANDOFF.md).

## Running

`walle --roles=all --config walle.yaml` runs reader, log, worker and sink in one process; see
`examples/walle.yaml`. String values in the config may use `${ENV_VAR}`.

Source and system DB URLs accept only the `sslmode` (`disable`, `prefer`, `require`, `verify-ca`,
`verify-full`) and `sslrootcert` query parameters. With `require` or a `verify-*` mode,
`sslrootcert` (a PEM file) is mandatory: the replication connection verifies the server against
those roots, hostname included. `prefer` streams without TLS.

### Delivery and failure handling

Per pipeline, `sink.delivery` and an optional `on_failure` block:

```yaml
pipelines:
  - id: users-to-hook
    source: main
    sink: { kind: webhook, delivery: at_least_once, config: { url: http://localhost:9000/hook } }
    on_failure:                       # all optional; the values shown are the defaults
      retry: { initial: 1s, max: 10m, max_attempts: null }
      exhausted: block
      limits: { max_messages: 100000, max_bytes: 256MiB, max_age: null }
      discard: block
```

- `sink.delivery`: `at_least_once` (default) or `at_most_once`. `exactly_once` is rejected: no
  sink supports it yet. Under `at_most_once` a failed change is dropped (tombstoned), never
  retried; with a sink that takes a batch all or nothing (the webhook sink), any failure drops the
  whole batch.
- `retry`: a failed change is parked and retried with exponential backoff from `initial` up to
  `max` (about 15 % jitter). After `max_attempts` delivery attempts it goes dead; `null` or
  omitted retries forever. Later changes of the same key wait behind a parked change, so order
  per key holds.
- `exhausted`: `block` (default) keeps a dead change blocking its key until an operator retries
  or removes it; `skip` lets later changes of the key flow past it.
- `limits`: bounds on the pipeline's parked changes. `max_age` applies to dead changes only and
  deletes them once they have been dead that long (counted from when they went dead, not from
  when they were parked); omitted or `null` means they never expire.
- `discard`: what happens when a limit is reached. `block` (default) stops advancing the
  partition until there is room (backpressure); `old` deletes the pipeline's oldest parked
  changes to make room. Every deleted change leaves a tombstone (no payload) in `walle.discarded`.
  Under `block`, one batch whose failures alone exceed a limit is parked only once the
  pipeline's parked store is empty; until then its partition waits.
- A dead change under `exhausted: block` keeps collecting its key's later changes behind it. A
  busy key can so fill the limits by itself and, under `discard: block`, hold back the whole
  pipeline: watch `walle dlq list --status dead`.
- Durations take `500ms`, `1s`, `10m`, `7d`; sizes take plain bytes or `64KiB`, `256MiB`.
  `max >= initial > 0`, `max_attempts >= 1`, `max_messages >= 1` and `max_bytes >= 1KiB` are
  checked at startup.

### Operating the dead-letter queue

`walle dlq` inspects and acts on a pipeline's parked changes (`retrying` and `dead`) straight in
the system DB, so it works whether or not walle is running. Every command takes the pipeline id and
the config file (default `walle.yaml`, for `system_db` and the pipeline's settings):

```sh
# Show parked changes, oldest first (50 by default; --limit for more): id, partition, offset,
# key (hex), status, attempts, next attempt, last error.
walle dlq list --pipeline users-to-hook --config walle.yaml
walle dlq list --pipeline users-to-hook --status dead --partition 3 --limit 20
walle dlq list --pipeline users-to-hook --json        # one JSON array, with each full change

# Retry now: attempts reset, due immediately.
walle dlq retry --pipeline users-to-hook --id 12 --id 15
walle dlq retry --pipeline users-to-hook --all-dead

# Give up on changes; each leaves a tombstone (no payload) in walle.discarded.
walle dlq skip --pipeline users-to-hook --id 12                 # reason skipped_by_operator
walle dlq discard --pipeline users-to-hook --id 12 --id 15      # reason discarded_by_operator
walle dlq discard --pipeline users-to-hook --all-dead
walle dlq discard --pipeline users-to-hook --all --yes          # retrying entries too; needs --yes

# What left the pipeline undelivered, most recent first (50 by default).
walle dlq tombstones --pipeline users-to-hook --limit 20 --json
```

Each tombstone records why its change left the pipeline undelivered:

| reason | meaning |
|---|---|
| `discarded_old` | purged to make room under `discard: old` |
| `expired` | dead for longer than `limits.max_age` |
| `at_most_once_failed` | delivery failed under `sink.delivery: at_most_once` (never retried) |
| `skipped_by_operator` | removed with `walle dlq skip` |
| `discarded_by_operator` | removed with `walle dlq discard` |

`walle dlq retry` makes changes due at the CLI host's clock; if that host's clock runs ahead of
the walle host's, the retry starts that much later.

With `exhausted: block`, a dead change keeps blocking its key until it is retried or removed. With
`exhausted: skip`, retrying a dead change delivers it after later changes of the same key, and
`walle dlq retry` prints a warning saying so. Commands exit non-zero on any error (unknown
pipeline, unreachable system DB); with `--json`, only the JSON goes to stdout, logs go to stderr.

## Known limitations (spike)

- **Run walle under a restart policy** (systemd, Kubernetes, ...). A fatal sink error no longer
  stops the process: the change is parked as dead (see `on_failure`). walle still exits non-zero
  on log or fencing errors rather than limping on, and etl's retry budget for a failing table
  does not reset within a process.
- **DDL on a published table makes walle restart.** After e.g. `ALTER TABLE ... ADD COLUMN`, the
  reader fails on the table's next change and walle exits; on restart it re-reads every published
  table's schema and resumes without loss. Changes replayed from before the DDL carry the new
  schema (an added column is simply absent from them). Dropping or renaming a column can fail
  again on restart if changes from before the DDL are still unacknowledged.
- **No initial snapshot.** Only changes made after walle first starts on a publication are
  streamed; existing rows are not copied.
- **Adding a table to the publication needs a restart.** Changes to a table added while walle runs
  are lost until walle restarts; restart walle before writing to the new table.
- **TRUNCATE is not ordered with row changes on other partitions.** Order holds per primary key;
  a TRUNCATE has no key, lands in one partition for its table, and may arrive before or after
  earlier row changes of that table that live in other partitions.
- **A primary-key-changing UPDATE loses the old key.** The change carries the new key only (the old
  row is in `before` only under `REPLICA IDENTITY FULL`) and is ordered with the new key's changes,
  so a receiver keyed on the primary key does not see the old key go away.
- **Webhook rows are positional.** Rows carry values in column order without column names.
- **Every pipeline of a source receives all of that source's tables.** Table filters arrive with
  CEL.
- **A publication must not include walle's own tables** (schemas `walle` and `etl`); walle refuses
  to start if it does, e.g. `FOR ALL TABLES` when the system DB is the source DB.
- **A source whose positions go backwards loses changes silently.** The log drops replayed
  changes by source position: per reader and partition it remembers the last position appended
  and skips any change at or below it. After a point-in-time restore or a standby promotion of
  the source, or with the source id repointed at another cluster, new changes can sit below that
  position and are all skipped. walle logs a warning (`append skipped changes ... as replayed`, at
  most once a minute per reader and partition) with the stored position and the first skipped
  one; a few skips right after a restart are normal, a steady stream is not. To start over from
  the source's new positions, stop walle and run
  `DELETE FROM walle.writer_positions WHERE writer = 'reader:<source_id>';` in the system DB.

## Webhook sink

Each delivered batch is one `POST` with a JSON body:

```json
{"changes": [{"idempotency_key": "3be738d67db0037a66d822c3ef322f4e", "source_id": "main",
              "namespace": "public", "table": "users", "op": "update",
              "key": [{"t": "int", "v": 1}], "before": null,
              "after": [{"t": "int", "v": 1}, {"t": "text", "v": "new"}], "...": "..."}]}
```

Each element is one change's fields plus `idempotency_key`: 32 lowercase hex characters that are
identical on every redelivery of that change, so receivers can drop duplicates (delivery is
at-least-once). The `idempotency-key` header identifies the whole batch the same way. Rows
(`key`, `before`, `after`) are positional lists of tagged values, in the table's column order;
column names are not sent yet.

## Development

```bash
just ci   # fmt + clippy + tests
```

Licensed under Apache-2.0.
