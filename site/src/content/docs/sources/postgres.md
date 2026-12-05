---
title: Postgres
description: What a Postgres source needs, how walle connects to it, and how to handle schema changes.
---

A source is one Postgres database read through logical replication. walle creates nothing in it
except its replication slot, and nothing ever migrates a source. Its keys are in the configuration
reference under [`sources`](/walle/reference/configuration/#sources).

## What the source needs

- `wal_level = logical`, with a free replication slot and a free WAL sender.
- A role with the `REPLICATION` attribute (on managed Postgres, membership in `rds_replication`
  also counts) and `SELECT` on the published tables.
- A publication (`publication:` in the source config) that holds the tables to stream.

```sql
CREATE ROLE walle_replicator LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders TO walle_replicator;
CREATE PUBLICATION walle_pub FOR TABLE public.orders;
```

This is the compose demo's setup (`deploy/compose/init/01-source.sql`), adapted.

Optionally, `GRANT pg_monitor TO walle_replicator;` lets the
[backfill throttle](/walle/operations/backfills/#throttling) read other roles' sessions: the
`max_active_backends`, `max_query_age` and `max_replay_lag` signals need it. Without it those
signals are unavailable and ignored (a WARN names each one once, and
`walle.backfill.throttle.signal_unavailable` counts them); the default signals (slot lag, lock
waiters, walle's own backlog) and yielding to DDL work without it. walle never grants it itself.

## walle's source sessions

Besides its replication connection, the reader opens `walle_backfill` sessions (their
`application_name`) for backfill chunk reads and for its own bookkeeping. On each, walle sets
`client_connection_check_interval = 500ms` for that session only (`set_config(…, false)`;
nothing is written to `postgresql.conf` or the database, and it ends with the session). It makes
the backend check every half second whether walle's side of the connection is still open. When
walle [yields to DDL](/walle/operations/backfills/#throttling), it cancels its own chunk read by
closing that connection; without the check, a query that sends nothing for a while (a long scan,
a slow filter) keeps running, and keeps its lock, until it next writes to walle. With it, the
query ends within about half a second.

Postgres supports the check only where the operating system reports closed sockets (Linux among
them). Elsewhere setting it fails; walle logs that at DEBUG and goes on without it, and a yielded
read then ends at its next write or at the backfill's `statement_timeout`.

A publication must not include walle's own tables (schemas `walle` and `etl`); walle refuses to
start if it does, for example `FOR ALL TABLES` when the system DB is the source DB.

Adding a table to the publication needs a restart: changes to a table added while walle runs are
lost until walle restarts, so restart walle before writing to the new table.

`walle check --connect` verifies the source (WAL level, role, publication, slot room, primary
keys) and the system DB without writing anything (see the
[CLI reference](/walle/reference/cli/#walle-check)).

## The system DB

walle's own state lives in a second database, the system DB
([`system_db`](/walle/reference/configuration/#system_db)):

- Postgres 15 or later, and a database the walle role can `CREATE` schemas in (`walle` and `etl`).
- Put it on its own cluster when you can. On the source's cluster its writes become WAL that the
  source's slot then has to read past: every change walle logs generates more WAL for walle.

## Connection URLs and TLS

Source and system DB URLs accept only the `sslmode` (`disable`, `prefer`, `require`, `verify-ca`,
`verify-full`) and `sslrootcert` query parameters. With `require` or a `verify-*` mode,
`sslrootcert` (a PEM file) is mandatory: the replication connection verifies the server against
those roots, hostname included. `prefer` streams without TLS.

Keep passwords out of the file with `${ENV}` references, for example
`connection: ${WALLE_SOURCE_DB}`.

## Primary keys and replica identity

- Order holds per primary key. A `TRUNCATE` has no key: it lands in one partition for its table,
  and may arrive before or after earlier row changes of that table that live in other partitions.
- A primary-key-changing `UPDATE` carries the new key only (the old row is in `before` only under
  `REPLICA IDENTITY FULL`) and is ordered with the new key's changes, so a receiver keyed on the
  primary key does not see the old key go away.
- An update that leaves a TOASTed column unchanged carries NULL for it and leaves it out of
  `changed`. Use `REPLICA IDENTITY FULL` where a receiver needs `before` or whole rows: under it
  the update carries the column's value, filled by etl from the full old row.
- A `REPLICA IDENTITY FULL` table without a primary key keys its changes by the whole row, so
  identical rows share one key. A delete (or update) of one of several identical rows reaches a
  sink keyed by the row as a change of that whole key: such a sink cannot tell the copies apart.
  This predates backfills; give the table a unique key if the copies matter.
- Backfills read in the primary key, the replica identity index or a declared unique key, and
  refuse tables whose changes carry no key (`REPLICA IDENTITY NOTHING`, or `DEFAULT` without a
  primary key, or a publication column list that leaves out the replica identity's columns); see [Tables without a primary key](/walle/operations/backfills/#tables-without-a-primary-key).

On a source with little or no traffic, a backfill chunk waits for the replication slot's position
to move; see [Idle sources](/walle/operations/backfills/#idle-sources) for how long, and why
`wal_sender_timeout` does not change it.

## Schema changes (DDL)

At every start the reader decodes each table with the union of its current columns and every
schema version that changes still unacknowledged on the slot were written with, so changes from
before a `DROP COLUMN` or `RENAME COLUMN` keep their old columns. Adding or renaming a column
while walle runs restarts the reader inside the process (a few seconds of added latency). Several
DDL statements on one table inside one unacknowledged window can stop the reader permanently;
[Known limitations](/walle/limitations/#ddl-on-a-published-table) has every case and what to do.

The table schema history the reader registers is listed by `walle schemas`.

### Forgetting a table's schema history

[`walle schemas forget`](/walle/reference/cli/#walle-schemas-forget) drops one table's registered
schema versions from the history the reader seeds from, so its next start decodes the table with
its current columns only (the versions still resolve for changes already in walle's log, and their
numbers are never reused). It is the escape for one case: a column dropped and re-added under the
same name, which the reader refuses while changes from before the drop are unacknowledged. To make
such DDL without decoding anything into the wrong columns:

1. With walle running and caught up, stop writes to the table.
2. Stop walle.
3. Run the DDL.
4. Run `walle schemas forget --source pg --table public.items --config walle.yaml`.
5. Start walle.

If the reader already refused to start, forgetting lets it start, but the table's changes written
before the DDL and still unacknowledged on the slot then decode with the current columns, possibly
into the wrong ones.

`forget` is **not** an escape when the reader stops because it cannot reconstruct a column set
(several DDL statements in one unacknowledged window, see
[Known limitations](/walle/limitations/#ddl-on-a-published-table)): it only removes column sets the
reader still needs.
