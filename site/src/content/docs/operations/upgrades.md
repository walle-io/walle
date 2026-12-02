---
title: Upgrades
description: Exit codes, restarts, and the notes for upgrading across specific walle versions.
sidebar:
  order: 8
---

Every upgrade follows the procedure under
[System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version): stop every walle
process, back up the system DB, apply the migrations, start the new version. This page collects
what the process reports when it stops, and the notes for specific versions.

## With Helm

The chart follows the same procedure with `suspend`: within a version a plain `helm upgrade`
works, and to a version with migrations you upgrade the old chart version with `--set suspend=true`,
wait until no walle pod remains, back up the system DB, then upgrade to the new version with
`--set suspend=false` (pass your values file both times). A forgotten suspend fails the hook and
changes nothing. See [Helm](/walle/deployment/helm/#upgrades).

## Exit codes

| Exit code | When                                                                                                                                                                                           |
| --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0`       | a graceful stop finished: SIGTERM or SIGINT, `/readyz` turned `503`, readers and workers finished their current batch                                                                          |
| `1`       | the stop was not done within [`shutdown_timeout`](/walle/reference/configuration/#shutdown_timeout) (top-level, default `25s`, `1s` to `10min`), counted from the signal; walle logs one error |
| `130`     | a second SIGTERM or SIGINT, which exits at once                                                                                                                                                |

Nothing is lost either way: unacknowledged changes are redelivered on the next start. Keep the
orchestrator's grace period (for example Kubernetes `terminationGracePeriodSeconds`, or compose's
`stop_grace_period`) above `shutdown_timeout`.

walle also exits non-zero on log or fencing errors rather than limping on, so run it under a
restart policy (see [Known limitations](/walle/limitations/#running-walle)).

## Mixed versions

- **Pause needs every worker upgraded.** Workers older than the release that added pausing ignore
  pauses and keep delivering, and they write no heartbeat, so the pipeline status cannot show
  them. Upgrade every worker before relying on [pause](/walle/operations/api-and-tokens/#pausing-a-pipeline).
- **The log's fencing change needs every process stopped first.** See
  [Known limitations](/walle/limitations/#running-walle).

## Single to distributed, and back

Distributed mode (`cluster.mode: distributed`, see [Scaling out](/walle/concepts/scaling/)) needs
the migration `0016_cluster`, which adds the lease and member tables. They stay empty in single
mode, and a config without a `cluster` block runs exactly as before.

To go **from single to distributed**:

1. Upgrade as usual (see [System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version)):
   stop every process, back up, migrate.
2. Add `cluster: { mode: distributed }` to the config every process uses, and size the system DB's
   `max_connections` for the processes you will run (see
   [Tuning](/walle/operations/tuning/#system-db-connections)).
3. Start the processes: for example `--roles=reader` ×2, `--roles=worker` ×N and `--roles=api`
   ×N (see [Splitting roles](/walle/deployment/kubernetes/#splitting-roles)). Nothing moves: the
   log, the offsets, parked changes and backfills are the same tables.

The modes guard each other. A distributed process refuses to start (exit code 1) while a live
single-mode process with the reader or worker role is listed, and a single-mode process refuses
while a distributed one is live. A single-mode process that crashed is listed until its
heartbeat is stale, about 30 s, so a distributed start right after such a crash waits for that.
Do not run two single-mode processes at once: they keep their newest-wins behaviour.

To go **back to single**, stop every distributed process, remove the `cluster` block (or set
`mode: single`) and start one process. Epochs stay increasing across the switch, so the
single process is not fenced by leases the distributed ones left. `walle cluster status` and
`walle check --connect` show which mode each instance runs.

**Rolling upgrades.** In distributed mode, processes can be replaced one at a time within a
version, but an upgrade that adds a migration follows the stop-everything procedure above.
Mixed config versions are reported as drift (`walle.cluster.config_drift`), not blocked.

## Upgrading to a version with delivery fencing

Deliveries gain context for receivers that need exact per-key order (see
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries)).
All of it is additive, in single and distributed mode:

- **New headers.** Webhook requests, Kafka records and NATS messages carry `walle-pipeline`,
  `walle-partition` and `walle-epoch`.
- **New payload field.** Every change has an `offset` (payload v1, after `position`). Payload v1
  grows only by adding fields, so consumers must ignore fields they do not know.
- **Larger deliveries.** The headers add about 60 bytes per request, record or message (more with
  a long pipeline id), and `offset` about 15 bytes per change. A change that was just under NATS
  `max_payload` or its header limit, or Kafka's `message.max.bytes`, can now be rejected as too
  large.
- **Webhook config headers.** A `config.headers` name that walle sets (`walle-*`,
  `idempotency-key`, `traceparent`, `content-type`, `content-length`, `transfer-encoding`,
  `connection`) now stops walle at startup; remove it from the config before upgrading. A
  configured `host` override keeps working.

## Upgrading to a version with retention

Migration `0015_log_retention` adds the byte accounting and the retention tables (see
[Retention and backlog limits](/walle/concepts/retention/)).

- It **backfills `log_batches.start_byte` in one transaction**, which rewrites every row of the
  heap, O(rows). The heap is small (payloads are TOASTed), but with a large log run the migration
  in a maintenance window (`walle migrate`).
- **Restart every instance after migrating.** A binary from before 0015 that is still running
  fails its appends on the `NOT NULL` `start_byte` column. Follow the stop-everything procedure
  under [System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version).
- A system DB that grew without retention is trimmed by the janitor's first ticks in bounded
  steps (`batch` batches per partition per tick), so the first minutes after the upgrade show
  heavy deletes and `VACUUM` work. A pipeline that was lagging by more than its default
  `max_bytes` (10 GiB) is blocked from the start: raise its limit, or set `discard: old`, in the
  config you deploy.
- **After `walle migrate` and before starting, run
  [`walle log status`](/walle/reference/cli/#walle-log-status).** It lists every consumer group
  with its backlog and flags the ones in no config: groups left behind by pipelines you removed
  before this version. Forget those with
  [`walle log forget-group <id>`](/walle/reference/cli/#walle-log-forget-group). An orphaned group
  never blocks a reader, but it holds retention (the log keeps everything it has not read) until
  it is forgotten, automatically after `log.orphan_grace` (24 h by default) or by hand.
- An older `worker`-only process still running reports no pipelines (see the upgrade note under
  [Orphaned groups](/walle/concepts/retention/#orphaned-groups)).
