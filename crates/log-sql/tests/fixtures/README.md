# Test fixtures

## `shared-log-0016.sql.gz`

A system DB written by walle before log namespaces (migration 0017, plan 12c): a plain
`pg_dump --schema=walle --schema=etl --no-owner --no-privileges`, gzipped. Used by
`tests/shared_log_upgrade.rs`, which restores it, applies 0017 through `PgLog::connect` and checks
that every piece of state survives.

- **Revision:** walle `22a8d1d` (the `main` commit before plan 12c), built with
  `--no-default-features` (only the webhook sink is needed), `cluster.mode: single`.
- **Command:** `scripts/shared-log-fixture.sh 22a8d1d` (needs git, cargo, docker, curl and python3;
  about a minute with the binary cached under `target/old-bin/`). It overwrites this file and
  `shared-log-0016.expected.json`. Each run produces different bytes (timestamps, epochs, LSNs);
  the tests check properties, not exact values, so a regenerated fixture passes them as well.
- **Servers:** the sources run on `postgres:17`, the system DB on `postgres:15`, dumped with its own
  `pg_dump` 15, so the dump restores on every supported server (tested on 15, 17 and 19).

### What it holds

`log.partitions: 4`, two sources (`a`, `b`, each a database with table `items`; `b` also has
`bulk`, 4000 rows) and webhook pipelines to a local receiver:

| State                     | How it was produced                                                                                                                                                                                      |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Shared range of both sources | inserts of keys 1..12 and updates of 1..12 on `a`, keys 13..20 on `a` after a restart; keys 1..5 and 100..159 on `b`; one transaction per row. Retention trimmed what every group had passed (31 batches retained, heads 45 to 64). |
| `pa_alo` (source `a`)     | the receiver answers 500 to any batch holding key 7; `max_attempts: 3`, so key 7's insert is parked **dead** and its update parked behind it (2 `parked` rows).                                           |
| `pa_paused` (source `a`)  | paused through the API after keys 1..12 and never resumed: it holds a backlog across the upgrade (its committed offsets are 3 to 5).                                                                    |
| `pb_old` (source `b`)     | `backlog: { discard: old, max_messages: 20 }`, paused while 60 rows were inserted, until the janitor raised its floors (`log_floors`, `log_discards` with kind `floor_raised`), then resumed.              |
| `pa_gone` (source `a`)    | the orphan: in the first run's config, removed for the second run. Its `consumer_offsets` rows stay behind with a backlog and `log_orphans` records it.                                                 |
| Backfill `bf-1` of `b`    | `walle backfill start --source b --table public.bulk` at 50 rows/s in chunks of 25; the process was killed (`SIGKILL`) mid-way, so the row is `running` (125 rows, 5 chunks) and `writer_positions` holds `backfill:bf-1`. |
| etl state                 | schema `etl` as the old binary's etl left it (replication slot and table states of both sources).                                                                                                       |

Not covered here: exactly-once state (Task 9's tests; it lives in the sink and in
`consumer_offsets`, which this fixture covers), and `walle.leases` (empty: single mode takes no
leases).

## `shared-log-0016.expected.json`

What the receiver got while the fixture was produced: `{"revision", "received": {pipeline: [...]}}`,
one record per change per request in arrival order, with `partition`, `offset`, `source`, `table`,
`op`, `key`, `origin`, `idempotency_key` and the `status` the receiver answered (500 for `pa_alo`
batches holding key 7, else 200). Redeliveries appear once per attempt.
