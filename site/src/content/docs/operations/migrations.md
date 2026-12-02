---
title: System DB migrations
description: How walle migrates its system DB, the auto and verify modes, and the procedure for a new version.
sidebar:
  order: 7
---

walle keeps its state in the system DB under two migration sets: its own (schema `walle`) and
etl's state store (schema `etl`). Migrations are forward-only and each runs in one transaction.
Nothing ever migrates a source.

## Modes

[`system_db_migrations`](/walle/reference/configuration/#system_db_migrations) picks when they run:

- **`auto`** (the default): a start applies pending migrations.
- **`verify`**: a start refuses while any are pending, and
  [`walle migrate`](/walle/reference/cli/#walle-migrate) applies them as a separate step, with the
  same config file and environment. `walle migrate --dry-run` only reports (it exits `1` while
  anything is pending, `0` when current), and `--json` prints the status.

`walle migrate --require-stopped` refuses to apply anything while a walle process still runs on the
system DB: when migrations are pending and any instance has sent a heartbeat in the last 30 seconds,
it applies nothing and exits `1`, naming the running hostnames. A migration must run with every old
walle process stopped, because old and new versions must not share a changing schema. With nothing
pending it exits `0` whatever runs. The Helm chart's pre-install and pre-upgrade hook passes this flag (see [Helm](/walle/deployment/helm/#migrations)).

Mode precedence is `WALLE_SYSTEM_DB_MIGRATIONS` (`auto` or `verify`, when set and non-empty), then
`system_db_migrations` in the YAML, then `auto`. A single container keeps `auto` and migrates when
it starts. A split deployment runs `walle migrate` as an init job or init container and sets
`WALLE_SYSTEM_DB_MIGRATIONS=verify` on the long-running pods. Under `verify` a first install has
no schemas yet, so it needs `walle migrate` once before the first start (a Kubernetes Job, or the
compose [`migrate` one-shot](/walle/deployment/compose/#migrations-as-a-separate-step)).

[`walle check --connect`](/walle/reference/cli/#walle-check) reports pending migrations: a
warning under `auto`, a failure under `verify`.

## Safety checks

- Every start and `walle migrate` refuse a system DB holding migrations this walle does not know
  (it was migrated by a newer walle) or whose applied migrations were edited.
- The operator commands `dlq`, `backfill` and `schemas` never migrate: they refuse a system DB with
  pending migrations (run `walle migrate` first).
- walle processes applying migrations take turns on one advisory lock in the system DB and wait at
  most 120 s for it, so concurrent starts are safe.

## Upgrading to a new version

1. Read the release notes. Run the new version's `walle migrate --dry-run` (same config and
   environment) to see what is pending.
2. Stop every walle process of the deployment.
3. Back up the system DB now, after the stop. Taken then, the backup is consistent with the slots'
   confirmed positions. A backup taken while walle runs can miss log entries whose source changes
   the slot has already released, and those changes would be lost on a restore.
4. Apply the migrations, in one of two ways:
   - start the new version with `system_db_migrations: auto` (the default), which migrates on
     start; or
   - run `walle migrate` with the new version as a Kubernetes Job, an init container or
     `docker compose run --rm walle migrate`, and keep the long-running pods on `verify`, so they
     refuse to start until it has run.
5. Start the new version.

Some versions have their own notes, listed under [Upgrades](/walle/operations/upgrades/).

With the Helm chart, steps 2 to 5 are `helm upgrade` with `suspend=true`, waiting until no walle
pod remains, the backup, and `helm upgrade` with `suspend=false`; the chart's hook runs `walle
migrate --require-stopped`. See
[Helm](/walle/deployment/helm/#upgrades).

## Rollback

An older walle refuses a system DB that a newer one migrated, and names the versions (it will not
run on a schema it does not know). Roll forward, or restore the backup from step 3 and start the
old version.
