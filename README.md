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

## Known limitations (spike)

- **Run walle under a restart policy** (systemd, Kubernetes, ...). walle exits non-zero on fatal
  errors rather than limping on, and etl's retry budget for a failing table does not reset within
  a process.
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
