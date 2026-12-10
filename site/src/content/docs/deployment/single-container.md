---
title: Single-container mode
description: Run walle as one container with its system DB in a local SQLite file, so it needs no Postgres of its own. What works, what is refused, storage, backups, the data-file lock and moving to Postgres later.
sidebar:
  order: 6
---

In single-container mode walle keeps its whole system DB in one local SQLite file instead of a
Postgres database. That covers the log, offsets, parked changes, schemas, backfills, the audit log,
sessions and etl's replication state. The only Postgres left is your source, and walle writes
nothing to it except its replication slot, as in every mode.

## When to use it

- One walle process, reading one source or a few.
- You want as little infrastructure as possible: one container and one volume, with no database
  of walle's own to run, size and back up.
- You do not need readers that fail over or workers that scale out across processes. For those,
  use a Postgres system DB and [distributed mode](/walle/concepts/scaling/).

## Turning it on

Point [`system_db`](/walle/reference/configuration/#system_db) at a file:

```yaml
system_db: sqlite:///var/lib/walle/walle.db
```

- `sqlite:///var/lib/walle/walle.db` is an absolute path. `sqlite://walle.db` and
  `sqlite:walle.db` are relative to the working directory.
- `postgres://` and `postgresql://` still select Postgres. `WALLE_SYSTEM_DB` works for both, so
  `system_db: ${WALLE_SYSTEM_DB}` lets the environment choose.
- The first `walle run` or `walle migrate` creates the file and its directory. Under
  [`system_db_migrations: verify`](/walle/reference/configuration/#system_db_migrations) a missing
  file is an error, as an empty Postgres is.
- These are refused, each with its own message:
  - query parameters: `system_db: sqlite URLs take no query parameters`;
  - an in-memory database: `system_db: sqlite::memory: is not durable; give a file path`;
  - a path starting with `~`, which is not expanded:
    ``system_db: `~` is not expanded in sqlite URLs; write an absolute path``;
  - no file path (`sqlite:`, `sqlite://`, or `sqlite:///`):
    `system_db: the sqlite URL has no file path; write sqlite:///absolute/path/walle.db`.
- A `system_db` file that is not a walle system DB is refused before walle writes to it:
  another application's SQLite file (`… is not a walle system DB: it holds tables but no walle
  migrations; point system_db at a new file (or the right one)`) or a file that is not SQLite at
  all (`… is not a SQLite database (or it is damaged); point system_db at a new file (or the right
  one)`). An empty file is fine: walle creates its tables in it.

The SQLite settings are fixed and cannot be configured. walle uses WAL journaling with
`synchronous = FULL` (and `fullfsync` on macOS), so a change is on disk before walle acknowledges
it to the source's slot. A `kill -9` or a power loss loses nothing that was acknowledged.

The container image already has an empty `/var/lib/walle` owned by its non-root user (`65532`), so
a volume mounted there is writable. The image's root filesystem is read-only in the compose file
and the Helm chart, so the image sets `SQLITE_TMPDIR=/var/lib/walle`: SQLite's temporary files
go to the volume too.

## What works and what is refused

Everything that does not need several walle processes working together works on SQLite:

- the CDC reader, workers and every sink (webhook, Kafka including `exactly_once`, NATS, SQS, SNS,
  Redis Streams, stdout);
- filters, routes and transforms;
- backfills and initial snapshots, the DLQ and parking;
- log retention, backlog limits and the janitor, and log namespaces;
- pausing and resuming pipelines;
- the management API, web UI, tail, audit log, token sign-in and OIDC sessions;
- metrics and traces;
- the operator CLI: `walle log`, `dlq`, `backfill`, `schemas`, `describe`, `check --connect` and
  `migrate`.

These are refused, with a message that names the fix:

| What                                                  | Message                                                                                                          |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `cluster.mode: distributed` with a SQLite `system_db` | `cluster.mode: distributed needs a postgres:// system_db (single-container mode stores the system DB in SQLite)` |
| `walle cluster …`                                     | `walle cluster needs a Postgres system DB; this one is SQLite (<file>)`                                          |
| a second `walle run` on the same file                 | `another walle process is running on <file> (lock <file>.lock)`                                                  |

A second `walle run` is refused whatever its roles, so splitting roles across processes needs
Postgres. One process can still run any subset of roles with `--roles`.

[`system_db_pool`](/walle/reference/configuration/#system_db_pool) is accepted and ignored, with
one warning at startup: SQLite uses one writer connection and a fixed pool of readers.

## Storage

Put the file on **local disk or block storage**: a local directory, a Docker volume, or a
Kubernetes `ReadWriteOnce` volume backed by a block device. SQLite's WAL mode relies on file
locks and shared memory that network filesystems do not provide correctly. **Do not use NFS, SMB,
or CSI drivers that are network filesystems underneath.** On those, a database can be corrupted.

The directory holds:

| File            | What it is                                                                 |
| --------------- | -------------------------------------------------------------------------- |
| `walle.db`      | the database                                                               |
| `walle.db-wal`  | the write-ahead log: transactions committed since the last checkpoint      |
| `walle.db-shm`  | the WAL index, shared memory for the processes that open the file          |
| `walle.db.lock` | the data-file lock (see [below](#one-process-per-file-the-data-file-lock)) |

Never delete `walle.db-wal` by hand. It can hold committed changes that are not yet in
`walle.db`.

## Disk use

The file grows with the retained backlog: the log entries that some pipeline has not delivered
yet, plus parked changes, backfill state and the audit log. It does not grow without bound:

- [Retention](/walle/concepts/retention/) deletes delivered log entries in short, bounded
  transactions, so an append never waits for a whole trim. SQLite puts the deleted pages on its
  free list, and later appends reuse them.
- After trims, the janitor returns free pages to the filesystem with an incremental vacuum and
  then checkpoints the WAL, which writes the changes back into `walle.db` and empties
  `walle.db-wal` ([`log.retention.vacuum_every`](/walle/reference/configuration/#logretention)).
- So the file follows the retained backlog: it grows while a pipeline falls behind and shrinks
  again once it catches up and retention has trimmed.
- `walle.db-wal` grows between checkpoints, so expect it to swing up and down.

[Backlog limits](/walle/concepts/retention/#backlog-limits) cap how far behind one pipeline may
fall, and with them the file. Size the volume for the largest backlog you will allow, plus room
for parked changes. `walle log status` prints what the system DB takes on disk (the database and
its `-wal` file) next to the log's payload bytes, and the `walle.log.*` gauges are the same as on
Postgres (see [Monitoring](/walle/operations/monitoring/)).

## One process per file: the data-file lock

`walle run` takes an exclusive lock on `<file>.lock` (for example
`/var/lib/walle/walle.db.lock`) before it opens the database, and holds it until it exits. While
the lock is held, a second `walle run` on the same file fails at once with
`another walle process is running on <file> (lock <file>.lock)`. This also covers a container
restarted before the old one died. The operating system releases the lock when the process exits,
`kill -9` included, so there is no stale lock to clean up.

Operator commands do not take the lock. `walle dlq retry`, `walle backfill start`,
`walle log forget-group` and the others open the file beside the running process, wait for its
writer when they have to, and the running process picks up what they changed. In a container, run
them in the same container so they see the same file:

```bash
docker compose exec walle walle dlq list
```

## Migrations and upgrades

`walle run` applies pending migrations itself (`system_db_migrations: auto`, the default) after it
has taken the lock, so a migration never runs beside another process on the same file.

`walle migrate` on SQLite:

- **Nothing pending:** it prints `walle: up to date (…)` and exits `0` without taking the lock. So
  a migrate step that always runs (a compose one-shot, a CI step) works beside a running
  `walle run`.
- **Migrations pending:** it takes the lock, reads the status again, and applies what is still
  pending. While a `walle run` holds the lock it applies nothing and exits `1` with the lock's
  message. This is what stops a newer binary from migrating the file under an older process
  that is still running.
- **`--require-stopped`:** on SQLite that refusal always applies, with or without the flag, because
  the lock already tells walle whether a process runs on the file. (On Postgres the flag checks
  heartbeats instead, and without it a migration runs beside live instances.)
- **`--dry-run`** only reads, and never takes the lock.

To upgrade, stop walle, back up the file (see [Backups](#backups)), then start the new version. It
migrates when it starts. That backup is for the case where the new version fails before it runs:
once it has started streaming, restoring the backup is no longer safe (see
[Restoring](#restoring)). The general procedure is on
[System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version). An older walle
refuses a file that a newer one migrated, and a file that is not a walle database (another
application's SQLite file) is refused before anything is written to it.

## Backups

- **Stop walle, then copy the directory.** This is the simplest consistent backup. A backup taken
  after the stop matches the slot's confirmed position at that moment, so restoring it loses
  nothing **as long as no walle has run on the source since** (see [Restoring](#restoring)).
- **Online, without stopping:** make a copy with SQLite itself, either the `sqlite3` shell's
  `.backup` command or `VACUUM INTO`:

  ```bash
  sqlite3 /var/lib/walle/walle.db ".backup /backup/walle.db"
  sqlite3 /var/lib/walle/walle.db "VACUUM INTO '/backup/walle.db'"
  ```

  The walle image has no shell and no `sqlite3`. Run these from another container or the host,
  on the same machine, with the volume mounted read-write (SQLite needs to write `walle.db-shm`
  even to read).

- **Never copy `walle.db` of a running process with `cp`,** and never copy it without its
  `walle.db-wal`. The copy can be torn halfway through a write, and `walle.db` on its own lacks
  every transaction committed since the last checkpoint.

An online backup is a consistent database, but it is older than the slot's confirmed position by
the time you restore it. Changes walle logged after the backup, and that the slot has already
released, are not in it and cannot be read from the source again. Use online copies for
inspection or as a last resort. For a backup you intend to restore, stop walle first.

### Restoring

A backup is safe to restore only if no walle has run on the source since it was taken. The
source's replication slot is not part of the backup. A walle that runs after the backup reads
changes, writes them to its log and acknowledges them to the slot, which then moves past them.
Postgres keeps WAL only from the slot's confirmed position on, so those changes cannot be read
again. Restore the older file and walle resumes from the slot, not from the backup:

- changes made on the source between the backup and the slot's position are missing from the
  restored log, so no pipeline delivers them;
- the restored log hands out offsets that were already used after the backup, so an
  `exactly_once` sink, whose stored position is a log offset, is ahead of the log and new entries
  up to that position would be skipped.

What to do instead:

- If the new version (or any walle) has already run, do not restore: roll forward, with a fixed
  config or a newer version.
- If you must restore anyway, treat the gap as lost: re-copy the affected tables with a
  [backfill](/walle/operations/backfills/) (it sends their current rows, so rows deleted in the gap
  are not recovered), and give every `exactly_once` pipeline a new sink position, as in step 5 of
  [Moving to Postgres later](#moving-to-postgres-later).

### A sink offset ahead of the log

An `exactly_once` sink stores its position as an offset of walle's log. When it moves to another
system DB (after a move to another backend, or a new or replaced one), resuming at the sink's
offset _K_ would skip or misattribute the entries the new log writes below it, so walle refuses,
on SQLite and Postgres alike, before it delivers anything or moves walle's committed offset. With
`cluster.mode: single`, `walle run` stops with the error; in distributed mode the partition halts
and is retried with backoff, logging the error each time, until the sink is given a new position.
Which error depends on the position:

- **A position this version stamped against another system DB** stops with `SinkLogMismatch`,
  whether _K_ is past the new log's end or not. Every `exactly_once` commit carries the identity of
  the walle log it was written against (see
  [Log identity](/walle/concepts/exactly-once/#log-identity)), and this check comes first. The
  message starts `the sink's committed position (offset {K}) belongs to walle log …`.
- **A position with no identity** (written before walle recorded log identities) past the new
  log's end stops with `SinkAheadOfLog`, as does a position past the end of a log restored from a
  backup that is shorter than the sink's offset:

  ```text
  worker for pipeline {pipeline}: pipeline {pipeline}, partition {p}: the sink has committed offset {K} but walle's log ends at {end} (walle has committed {W}): the sink's position belongs to another log (a new or restored system DB), and resuming at it would skip entries; nothing was delivered. Give the pipeline a new sink position (Kafka: new `transactions.group_prefix` and `transactions.transactional_id_prefix`; NATS: a new `transactions.offsets_prefix`), then restart
  ```

- **A position with no identity inside the log**, for a group the log did not hold when it gained
  its identity at the upgrade, stops with `SinkPositionUnidentified`.

The fix is the same for all three: a new sink position. Change the Kafka sink's
`transactions.group_prefix` and `transactions.transactional_id_prefix`, or the NATS sink's
`transactions.offsets_prefix`, then start walle again. There is no setting that skips the checks.

The identity cannot catch a restore from backup: the restored file has the original's identity.
For that case, see [Restoring](#restoring).

## Compose

[`deploy/compose/docker-compose.sqlite.yml`](https://github.com/walle-io/walle/blob/main/deploy/compose/docker-compose.sqlite.yml)
is an override for the demo stack. It points walle at a file on a named volume. The `postgres`
service stays only as the demo source:

```yaml
services:
  walle:
    environment:
      WALLE_SYSTEM_DB: sqlite:///var/lib/walle/walle.db
    volumes:
      - walle-data:/var/lib/walle

volumes:
  walle-data:
```

```bash
cd deploy/compose
docker compose -f docker-compose.yml -f docker-compose.sqlite.yml up -d --wait
docker compose exec postgres psql -U postgres -d app -c "insert into orders values (1, 'new', 9.5)"
docker compose logs receiver
docker compose -f docker-compose.yml -f docker-compose.sqlite.yml down -v   # -v deletes the system DB
```

Without compose, the same is one `docker run` with a volume:

```bash
docker run -d --name walle \
  -v $PWD/walle.yaml:/etc/walle/walle.yaml:ro -v walle-data:/var/lib/walle \
  -e WALLE_SYSTEM_DB=sqlite:///var/lib/walle/walle.db -e WALLE_SOURCE_DB \
  ghcr.io/walle-io/walle:edge
```

## Helm

`sqlite.enabled` turns the chart's single mode into single-container mode (see
[Helm](/walle/deployment/helm/) and the [values reference](/walle/deployment/helm-values/)):

```yaml
# my-values.yaml
mode: single
sqlite:
  enabled: true
  persistence:
    size: 1Gi
    storageClass: "" # empty: the cluster default; it must be local or block storage
    existingClaim: "" # an existing ReadWriteOnce claim to mount instead
secrets:
  existingSecret: walle # WALLE_SOURCE_DB and the API secrets; no WALLE_SYSTEM_DB
config:
  sources:
    - id: main
      kind: postgres
      connection: ${WALLE_SOURCE_DB}
      publication: walle_pub
  pipelines:
    - id: orders-to-hook
      source: main
      sink:
        kind: webhook
        delivery: at_least_once
        config:
          url: https://example.com/hooks/walle
```

What the chart does with it:

- It renders a `ReadWriteOnce` PersistentVolumeClaim named `<fullname>-sqlite` (unless
  `existingClaim` is set), mounts it at `/var/lib/walle`, and sets
  `WALLE_SYSTEM_DB=sqlite:///var/lib/walle/walle.db`. `config.system_db` defaults to
  `${WALLE_SYSTEM_DB}`. It may also be set to `${WALLE_SYSTEM_DB}` or to the volume's file,
  `sqlite:///var/lib/walle/walle.db`, written out; any other value fails the render.
- The Deployment has one replica and the `Recreate` strategy. A rolling update would start a
  second pod on the volume, which the lock would refuse. The pod gets an `fsGroup`, so a fresh
  volume is writable by the non-root user.
- `migrations.strategy` must be `auto` (or empty, which means `auto` in single mode). `walle run`
  migrates the file under its lock. A hook Job would need the volume before the release exists.
  `mode: distributed` fails the render.
- The claim carries `helm.sh/resource-policy: keep`, so **`helm uninstall` keeps the data**: the
  file holds parked changes and log entries the source's slot has already moved past, which
  cannot be read again. A reinstall with the same release name and namespace adopts the claim.
  `kubectl delete pvc <fullname>-sqlite` is how you discard the system DB on purpose. An
  `existingClaim` is never touched.

To upgrade, scale to zero with `suspend=true`, back up the volume, then `helm upgrade` with
`suspend=false` and the new version. walle migrates when it starts.

## Moving to Postgres later

There is no data migration between the two backends. To scale out, start a new walle on a
Postgres system DB. The source's replication slot carries over if you keep it: the slot's name
comes from the source's `id`, so a new walle with the same source `id` resumes from the slot's
confirmed position. Everything else starts empty: the log, offsets, parked changes, backfills, the
audit log and sessions.

1. Settle backfills first, while walle still runs with every role: backfills run in the reader, so
   they make no progress once the reader is stopped. Wait until `walle backfill list` shows none
   pending or running: a pending backfill has not started yet, and it is lost in the move just as
   a running one is. Let each finish, or cancel the ones you do not need (`walle backfill
   cancel`). Their state does not move to the new system DB.
2. Let the backlog drain. walle acknowledges a change to the slot once it is in the log, not once
   it is delivered, so entries still in the SQLite log would be lost. Restart walle with
   `--roles=worker,api` (no reader, so the slot holds new changes) and wait until
   `walle log status` shows no backlog for any pipeline. Deal with the DLQ (`walle dlq list`):
   retry or discard what is parked, since parked changes do not move either.
3. Stop walle.
4. Prepare the Postgres system DB (see
   [Installation](/walle/getting-started/installation/#what-the-databases-need)) and point
   `system_db` at it, keeping the same source `id`s. Turn off
   [`initial_snapshot`](/walle/operations/backfills/#initial-snapshot) on sources and pipelines
   (`sources[].initial_snapshot`, `pipelines[].initial_snapshot`) unless you want every published
   table copied again: whether a snapshot was taken is recorded in the system DB, so a new one
   takes it again on the first start.
5. For `exactly_once` pipelines, give the sink a new position. The sink stores its offset as a log
   offset, and the new log starts again at 0. Change the Kafka sink's
   `transactions.group_prefix` and `transactions.transactional_id_prefix`, or the NATS sink's
   `transactions.offsets_prefix`. If you skip this step, the partition refuses to start and
   nothing is delivered: with `SinkLogMismatch` for a position stamped with the old log's
   identity; for a position written before walle recorded log identities, with `SinkAheadOfLog`
   if it is past the new log's end, otherwise with `SinkPositionUnidentified` (see
   [A sink offset ahead of the log](#a-sink-offset-ahead-of-the-log)).
6. Start the new walle. Add `cluster: { mode: distributed }` when you want to scale out (see
   [Scaling out](/walle/concepts/scaling/)).
