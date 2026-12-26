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

## Log namespaces (migration 0017)

Migration `0017_log_namespaces` gives each source its own part of the internal log (see
[Namespaces](/walle/concepts/internal-log/#namespaces)). It changes only metadata (two small
tables, two nullable columns and a trigger) and takes well under a second; it rewrites no log
entry. Existing entries stay where they are, as the **shared range**, frozen: from the upgrade on,
every source appends to its own namespace, and every pipeline first reads what it had not
delivered of the shared range, then its namespace. Offsets, per-key order and `exactly_once`
continue across the switch, and nothing is lost.

**Stop every walle process first**, as for any migration (see
[System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version)), and back up the
system DB after the stop.

- **Single mode** (one process): nothing more to do. Stop it, back up, start the new version; it
  applies the migration at start.
- **Helm:** the suspend procedure under [With Helm](#with-helm): `helm upgrade` the old chart
  version with `--set suspend=true`, wait until no walle pod remains, back up, then upgrade to the
  new version with `--set suspend=false`. The migration hook (`walle migrate --require-stopped`)
  refuses while an old pod still runs.
- **Several processes started by hand** (distributed mode without the chart) with
  `system_db_migrations: auto`: walle guards this migration on its own. A starting process that
  finds 0017 pending and another walle process that heartbeated within the last 30 s waits up to
  30 s for it to go away (a process killed just before, whose row a clean stop would have removed,
  goes stale meanwhile), then refuses to start with exit code 1 and an error naming the hosts and
  this section. Only this migration and
  [0020](#log-identity-in-exactly_once-commits-migrations-0020-and-0008) have this guard. A binary from before 0017 that is still
  running cannot append once the migration is in (a trigger refuses its writes to the frozen
  range); its source position is not acknowledged, so the new version replays it. The migration
  locks the log heads first, so an append of that binary already in progress when it starts is
  waited for and kept in the shared range.

**The drain.** After the start, each pipeline reads its remaining part of the shared range, other
sources' entries included (skipped as before), and then moves to its namespace. While entries
remain, [`walle log status`](/walle/reference/cli/#walle-log-status) lists the shared range first:

```text
namespace shared: 2 entries, 200 B, oldest 60s
  written before log namespaces: each pipeline reads its source's entries here first (its backlog's shared part), then its own namespace
```

A pipeline's backlog includes its shared remainder, shown as `backlog.shared_changes` in
`GET /api/v1/pipelines/{pipeline}`, in the web UI's backlog panel ("written before log
namespaces") and as `walle.backlog.shared.changes`. The remainder never triggers `discard: block`
(holding the source cannot shrink it), but it counts towards `discard: old`. Once every pipeline
is past it, the janitor trims the shared range to empty and it costs nothing more. A pipeline that
was far behind at the upgrade is the one to watch; one that was caught up has nothing to drain.

After the upgrade, a `discard: block` limit holds only its pipeline's source, a source with no
pipeline is bounded by `log.backlog` (see
[Namespaces no pipeline reads](/walle/concepts/retention/#namespaces-no-pipeline-reads)), and a
pipeline whose `source` was changed in the config is refused (see
[Internal log](/walle/concepts/internal-log/#the-shared-range)). `walle check --connect` reports the
last two before you start.

**No downgrade.** An older binary refuses to start on the migrated system DB (it does not know
0017). To go back, stop walle, restore the backup taken before the upgrade and start the old
version. The backup is consistent with the sources' slots only as long as the new version has not
run: once it has read changes, their slots have moved past them, so changes it appended since are
lost with the restore (and changes it had delivered are delivered again by the old version, from
the backup's offsets). Decide before the start, or roll forward.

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

## Upgrading to a version with backfill follow-ups (migration 0018)

Migration `0018_backfill_ranges` stores each backfill's progress and the keys it reads again (see
[Unchanged TOAST columns and follow-ups](/walle/operations/backfills/#unchanged-toast-columns-and-follow-ups)).
Follow the stop-everything procedure under
[System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version).

- **API clients.** The backfill responses gain a `gave_up` field (`count`, `recent_keys`), the
  `parallelism`, `ranges` and `followups` fields, and the source status gains `backfill_throttle`
  (see [Key ranges](/walle/operations/backfills/#key-ranges) and
  [Throttling](/walle/operations/backfills/#throttling)). Without `data:read`, `recent_keys` and
  the `lo` and `hi` bound of each range are left out like `filter`, so the `x-walle-redacted`
  header of those responses is now `filter,gave_up.recent_keys,ranges.lo,ranges.hi` (it was
  `filter`). A client that compares the header's whole value should split it on commas instead.

## Upgrading to a version with backfill throttling (migration 0019)

Migration `0019_backfill_throttle` adds the table `walle.backfill_throttle`, which holds one row per
source: the throttle's state, its reasons and the reads it allows now (see
[Throttling](/walle/operations/backfills/#throttling)). It is additive. Follow the
stop-everything procedure under
[System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version). Backfills
in flight resume where they were; the source's status shows `backfill_throttle` as `null` until a
reader leader of the new version records its state.

- **Behaviour on the source.** With the defaults a backfill reads one key range at a time
  (`parallelism: 1`), but the throttle is on, so it can slow a backfill down where it used to run
  flat out, and `yield_to_ddl` cancels walle's own chunk read when a session waits on a lock it
  holds. Walle's source sessions now set `client_connection_check_interval = 500ms` (see
  [walle's source sessions](/walle/sources/postgres/#walles-source-sessions)). Set
  `backfill.throttle.enabled: false` and `yield_to_ddl: false` to keep the old behaviour.
- A `REPLICA IDENTITY FULL` table without a unique key is still refused (declare `--key`, or give
  it a replica identity index).

## Behaviour change: the initial snapshot no longer skips tables

`initial_snapshot` used to create no backfill for a published table it could not copy (no primary
key or replica identity index, changes that carry no key, a column list that leaves out the
identity) and only logged a warning. It now creates a backfill for every published table, and an
unusable one ends `failed` with the reason in `walle backfill status`, the API and the UI. After
upgrading, a source that starts a new initial snapshot shows those tables as failed backfills
instead of silently leaving them out. Snapshots already taken are not repeated.

## Log identity in `exactly_once` commits (migrations 0020 and 0008)

The Postgres migration `0020_log_identity` and the SQLite migration `0008_log_identity` give the
system DB a log identity and record which consumer groups already have offsets in it (see
[Log identity](/walle/concepts/exactly-once/#log-identity)). Follow the stop-everything procedure
under [System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version). On
Postgres with `system_db_migrations: auto`, walle guards 0020 as it guards
[0017](#log-namespaces-migration-0017): a starting process that finds it pending while another walle
process heartbeated within the last 30 s waits up to 30 s, then refuses to start with exit code 1
and an error naming the hosts and this section. An older process still running would commit a
group's first offsets after the migration recorded which groups existed, so the new version would
refuse that group's sink position with `SinkPositionUnidentified`, and it would read the new
version's commits (`walle:3` Kafka metadata, version 2 NATS markers) as foreign and advise a new
sink position, which redelivers.

- **`exactly_once` pipelines keep running.** A sink position written before the upgrade has no
  identity. For a group that existed in this system DB at the upgrade, walle accepts it, and the
  next transaction of the partition stamps it. Nothing is redelivered and no config changes.
- **A position that did not come from this system DB is refused.** If it has no identity and the
  group was not in this system DB at the upgrade, the partition stops with
  `SinkPositionUnidentified`; if it carries another log's identity, with `SinkLogMismatch`.
- **A group whose offsets were deleted before the upgrade is not recorded.** If the janitor or
  [`walle log forget-group`](/walle/reference/cli/#walle-log-forget-group) removed a group's
  offsets before the upgrade and its pipeline is added back with its old sink position, the
  partition stops with `SinkPositionUnidentified`; give it a new sink position as the message says.
- **No downgrade across the migration.** As with any migration, an older walle refuses a system DB
  that this version migrated (see
  [Rollback](/walle/operations/migrations/#rollback)).

## `~` reserved in pipeline ids (migrations 0021 and 0009)

**Before you stop anything, look for `~`** in the pipeline ids of your configs and in the groups of
`walle log status`. No check of the old version warns of it, and only the migration itself refuses it,
when every process is stopped already.

The Postgres migration `0021_replays` and the SQLite migration `0009_replays` add the `replays`
table for [change replay](/walle/operations/replay/), and to `log_starts` what trims record of the
entries they delete. They are additive. A replay reads the log as the consumer group
`<pipeline>~<replay id>`, so a pipeline id may no longer contain `~`: the config is refused with
``pipeline id "a~b": `~` is reserved for replays``.

If the system DB still holds the offsets of a pipeline with `~` in its id, the migration stops,
names the pipelines and changes nothing. With the previous version, let the pipeline catch up,
rename it (a renamed pipeline is a new consumer group, which starts at the log start) or remove
it, and forget the old group with
[`walle log forget-group`](/walle/reference/cli/#walle-log-forget-group). Then upgrade.

- **Rolling upgrades.** Follow the stop-everything procedure under
  [System DB migrations](/walle/operations/migrations/#upgrading-to-a-new-version). If an older process
  still runs beside a new one, live delivery is not affected, but start no replay until every process
  runs the new version: the older one does not know what a replay holds, and can end it. Such a
  replay fails and skips nothing; start it again.
- **Set `log.retention.keep`** if you want to replay. At the default `0s` delivered entries are deleted
  at once (see [Set `keep` before you need it](/walle/operations/replay/#set-keep-before-you-need-it)).
- **Receivers.** Replayed messages have no `walle-epoch` and a new `replay` field in the payload. Check
  receivers that reject by epoch or refuse unknown fields before the first replay (see
  [Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages)).
- **API clients.** The pipeline status gains `replay_targets`, and error bodies can carry `code` and
  `partitions`. The groups in `GET /log` now include those of replays (`<pipeline>~<replay id>`), and
  leases have a new kind, `replay`: a client that takes each group for a pipeline, or knows only the
  older kinds, must expect them.
- **Time ranges from before the upgrade.** The older version kept no record of what it trimmed, so a
  replay with a `--since` before the upgrade can be refused for a quiet partition of which nothing was
  deleted. A later one is affected only where a process of the older version trimmed after the migration (see
  [When part of it is already deleted](/walle/operations/replay/#when-part-of-it-is-already-deleted)).
- **Tokens.** Every `operator` token and group can start and cancel replays.
