# walle

Open-source, horizontally scalable change data capture: Postgres → durable internal log → workers → sinks.
Built in Rust on top of [supabase/etl](https://github.com/supabase/etl).

Status: early scaffold. Design record: [HANDOFF.md](HANDOFF.md).

## Running

`walle --roles=all --config walle.yaml` runs reader, log, worker and sink in one process; see
`examples/walle.yaml`. String values in the config may use `${ENV_VAR}`. An error loading the
config, building a pipeline's sink or transform from it, or connecting at start shows an
interpolated value (as written, escaped or percent-encoded) as its `${ENV_VAR}` reference; a
value under 8 characters only where it is a whole token, so `5432` in `:5432/` is masked but not
in `x5432y`. A short value can therefore mask an unrelated word of the message.

Source and system DB URLs accept only the `sslmode` (`disable`, `prefer`, `require`, `verify-ca`,
`verify-full`) and `sslrootcert` query parameters. With `require` or a `verify-*` mode,
`sslrootcert` (a PEM file) is mandatory: the replication connection verifies the server against
those roots, hostname included. `prefer` streams without TLS.

walle keeps its state in the system DB under two migration sets, its own (schema `walle`) and
etl's state store (schema `etl`); nothing ever migrates a source. With `system_db_migrations: auto`
(the default) a start applies pending migrations; with `verify` it refuses to start while any are
pending, and `walle migrate` (same config file and environment; `--dry-run` only reports,
`--json` prints the status) applies them as a separate step. `WALLE_SYSTEM_DB_MIGRATIONS=auto` or
`verify`, when set and non-empty, wins over the YAML, which wins over the default `auto`. Every
start and `walle migrate` refuse a system DB holding migrations this walle does not know (it was
migrated by a newer walle) or whose applied migrations were edited. The operator commands `dlq`,
`backfill` and `schemas` never migrate: they refuse a system DB with pending migrations (run
`walle migrate` first). walle processes applying
migrations take turns on one lock in the system DB and wait at most 120s for it, so concurrent
starts are safe.

### Stopping and exit codes

SIGTERM or SIGINT starts a graceful stop: `/readyz` turns `503`, readers and workers finish their
current batch and the process exits `0`. A stop gets `shutdown_timeout` (top-level, default `25s`,
`1s` to `10min`), counted from the signal; if it is not done by then walle logs one error and
exits `1`. Nothing is lost either way: unacknowledged changes are redelivered on the next start.
A second SIGTERM or SIGINT exits at once with `130`. Keep the orchestrator's grace period (for
example Kubernetes `terminationGracePeriodSeconds`) above `shutdown_timeout`.

`--config` can also come from `WALLE_CONFIG`. `--log-format json` (or `WALLE_LOG_FORMAT=json`)
writes one JSON object per log line; the default is `text`.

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

- `sink.delivery`: `at_least_once` (default), `at_most_once` or `exactly_once`. `exactly_once`
  needs a sink that supports transactions: only the Kafka sink does (see "Exactly once" under
  "Kafka sink"); `stdout` and `webhook` reject it at startup. Under `at_most_once` a failed change is dropped (tombstoned), never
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
| `transform_failed` | the transform failed under `sink.delivery: at_most_once` (see "Filtering and routing") |
| `transform_skipped` | the transform failed with `on_transform_error: skip` |

`walle dlq retry` makes changes due at the CLI host's clock; if that host's clock runs ahead of
the walle host's, the retry starts that much later.

With `exhausted: block`, a dead change keeps blocking its key until it is retried or removed. With
`exhausted: skip`, retrying a dead change delivers it after later changes of the same key, and
`walle dlq retry` prints a warning saying so. Commands exit non-zero on any error (unknown
pipeline, unreachable system DB); with `--json`, only the JSON goes to stdout, logs go to stderr.
The same operations are in the [management API](#management-api), with roles and an audit log.

### Forgetting a table's schema history

`walle schemas forget` drops one table's registered schema versions from the history the reader
seeds from, so its next start decodes the table with its current columns only (the versions still
resolve for changes already in walle's log, and their numbers are never reused). It is the escape
for one case: a column dropped and re-added under the same name, which the reader refuses while
changes from before the drop are unacknowledged. To make such DDL without decoding anything into
the wrong columns:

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
[Known limitations](#known-limitations-spike)): it only removes column sets the reader still needs.

## Log retention and backlog limits

walle's internal log lives in the system DB (`walle.log_batches`). Without a bound it would grow
with every change for as long as one pipeline lags. Two things bound it: **retention** deletes
what every pipeline has delivered, and **backlog limits** cap how far behind one pipeline may
fall.

### What is kept

A log *entry* is one change; a *batch* is one append (1 to about 1,000 entries), and a batch is
the unit of storage, trimming and byte counts. Every source's readers append to the same
partitions, and every pipeline's workers read all of them, so the log is shared by all sources.

- A **consumer group** is a pipeline (its id is the group id). Each group has a committed offset
  per partition. A delivered entry is one the group has committed past.
- Retention deletes a batch once it lies below every group's position in its partition, and is
  older than `log.retention.keep`. The slowest pipeline of any source decides.
- Nothing else reads a committed entry: replay dedupe lives in `writer_positions`, parked changes
  are copies in `walle.parked`, `exactly_once` never reads below its sink's offset, and the live
  tail reads from the end. Parked changes are not part of the log and keep their own limits
  (`on_failure.limits`).
- A pipeline added later starts at the log start, the oldest retained entry. Earlier history
  comes from `initial_snapshot` or a backfill, as before.

With the defaults (`keep: 0s`) a delivered entry is deleted on the next tick, so a log whose
pipelines keep up stays a few MiB. Set `keep` for a debugging window; it is a minimum, and it
counts from when the batch was appended.

### Backlog limits

A pipeline's **backlog** is every entry from its position to the end of the log, summed over
partitions. It includes other sources' entries in the shared partitions, because the pipeline has
to read past them (a pipeline filtered to one source still pins every source's entries).

| Limit | Measures |
|---|---|
| `max_messages` | entries in the backlog |
| `max_bytes` | the batches' payload bytes (logical, uncompressed JSON, whole batches) |
| `max_age` | age of the oldest batch in the backlog, by the system DB's clock |

`log.backlog` sets the default for every group; `pipelines[].backlog` overrides it field by
field. An omitted field inherits, and an explicit `null` removes the inherited limit. Two
policies say what happens at a limit (`discard`):

| `discard` | At a limit |
|---|---|
| `block` (default) | every reader and backfill of **every source** waits; nothing is lost |
| `old` | the janitor raises the group's floor past the oldest whole batches until the backlog is under its limits; the worker skips the gap |

**What `block` stops.** Partitions are shared, so stopping only the pipeline's own source would
not bound anything: another source would keep filling the backlog. While any pipeline is over a
`block` limit, every reader of every source holds its next append (and every backfill its next
chunk) and resumes at the first tick that finds all pipelines under their limits. The held
sources' WAL is retained on each source meanwhile, so watch `walle.source.slot.lag` and the
sources' disks. The way out is to fix or resume the pipeline, raise its limit, or set
`discard: old` on pipelines whose data may be dropped. A blocked instance stays ready:
`/readyz` keeps its status code and gains a `blocked` field in its body (pipelines and limits),
because its workers must keep running to drain the backlog and a not-ready instance would stall a
rolling deploy. walle logs a WARN naming the pipeline and the limit every 60 s while blocked.
Probed on PG 17 with `wal_sender_timeout = 10s`: a reader held for 3 minutes was neither
disconnected nor restarted, lost nothing, and delivered all of its rows once, in order, after
release.

Per-source log namespaces, which would let a block stop only one source, are not built (see
HANDOFF).

**What `old` records.** A discard is never silent:

- the janitor records a `floor_raised` range (the intent) and the worker, when it finds its next
  offset trimmed, records a `skipped` range (the exact loss): pipeline, partition, `[from, to)`,
  entries, the limit reached and the time, in `walle.log_discards`;
- `walle.log.discarded{pipeline, reason}` counts skipped entries and `walle.log.floor.raised`
  counts raised ones; a WARN is logged at most once a minute per partition;
- `GET /api/v1/pipelines/{pipeline}/discards`, the pipeline's `backlog.discarded` and the web UI's
  discards table show them.

Entries are log entries of every source in those partitions, counted before the pipeline's table,
op and CEL filters, so the count can exceed what the pipeline would have delivered. Under
`exactly_once` the skip is an empty sink transaction that advances the sink's offset to the floor,
so the sink's offset and walle's never diverge.

### Orphaned groups

A group whose pipeline no running instance's config has (a pipeline removed from the YAML) is
*orphaned*. It still holds retention back and is measured against the default `log.backlog`
limits, but it **never blocks**: an orphan over a `block` limit stops no reader, its WARN says so,
and the log grows until it is forgotten. walle reports it: a WARN at start and every 10 minutes, `walle.log.orphans`, `GET /api/v1/log`,
the web UI overview, `walle log status` and `walle check --connect`. It then **forgets it
automatically** after `log.orphan_grace` (default `24h`; `null` never forgets, and `walle check`
warns): the group's offsets and floors are deleted, with an audit record (actor `walle`, kind
`system`, action `log.forget_group`) and `walle.log.orphans.forgotten`.

The grace timer is stored in the system DB, so it survives restarts. A pipeline configured again
within the grace period resumes from its committed offset; after it was forgotten it starts at the
log start. Orphans are judged from the running instances' heartbeats, which carry each instance's
pipeline ids; with no instance listed, nothing is judged that tick (and until a process has
judged once, a group not in its own config never blocks it). A group configured on any
running instance is not an orphan, so a deploy that removes a pipeline starts its grace once the
last instance that has it is gone.

When upgrading from a version without log retention, readers must restart (see
[Upgrading](#upgrading-to-a-version-with-retention)); only an older process with the `worker`
role alone can keep running for a while. It reports no configured pipelines, so a group
configured only on it can start its orphan grace. Restart it within `log.orphan_grace` (24 h by
default) and nothing is forgotten; a group that was forgotten by mistake restarts at the log
start.

```sh
walle log status --config walle.yaml           # size, who blocks, every group's backlog, orphans
walle log status --json --config walle.yaml    # the shape of GET /api/v1/log
walle log forget-group old-pipeline --config walle.yaml   # now, instead of waiting (asks; --yes skips)
```

`walle log status` lists every consumer group with its backlog (entries, bytes, oldest age) and
flags the ones in no running instance's config nor the YAML given, whether or not they were
judged orphans yet (`groups` in the JSON). `forget-group` refuses a pipeline that is configured in
the YAML given or on any running instance (it names them), and writes an audit record with actor
kind `cli`. `walle log status --json` prints `{"started":false}` when the log
has not started yet (a migrated system DB no walle process has run against); `status` and
`forget-group` never create the log. `walle describe` prints each pipeline's effective limits, and
`walle check --connect` lists every group's backlog, warns at 80 % of a limit, fails while a
pipeline is blocked, and warns about each group in no running instance's config and each
orphan.

### Settings

All optional; the values shown are the defaults.

```yaml
log:
  partitions: 16
  orphan_grace: 24h       # null: never forget an orphaned group (1m to 365d)
  retention:
    keep: 0s              # delivered entries stay at least this long (at most 365d)
    interval: 1s          # janitor tick (100ms to 60s)
    batch: 5000           # batches deleted per partition per tick (at least 100)
    vacuum_every: 5s      # VACUUM after trims (1s to 10min)
  backlog:                # the default of every group
    max_messages: null    # at least 1
    max_bytes: 10GiB      # at least 1MiB
    max_age: null
    discard: block        # block | old
pipelines:
  - id: orders
    backlog: { max_bytes: 1GiB, discard: old }   # field by field over log.backlog
```

**Sizing.** `max_bytes` is the limit that bounds the system DB's disk, so it is the one set by
default. 10 GiB is about 30 minutes at 6 MB/s (30k changes/s of about 200 bytes) and hours for
most deployments. With limits set on every pipeline, the log never holds more than the largest
limit plus `keep` plus about one tick of ingest; a pipeline with every limit `null`, and an
orphaned group (which never blocks), bound nothing. `max_messages` says little about disk, since
entry sizes vary, and a quiet pipeline can have an old oldest entry without anything being wrong,
which is why neither `max_messages` nor `max_age` is set by default. Pick `max_age` for a "never fall behind more than this" alarm, and
`discard: old` only where dropping data is acceptable. Both policies act on whole batches and
at the next tick, so a limit can be overshot by about one tick of ingest (6 MB at the rate above).

### What the janitor costs

Every process with the `reader` or `worker` role runs one janitor. Each tick it reads usage in one
query (about `groups x partitions` index probes), publishes the block state to its readers, and
trims. Per-partition trims and floor raises take advisory try-locks, so one instance does each
piece and the others skip it. Nothing is leader-elected, and an instance that dies just stops
taking locks.

- A trim is a `DELETE` of up to `batch` batches per partition, starting at the stored log start.
  It locks the partition's start row and the deleted rows only, never the head row every append
  holds, so appends do not wait for it. In a measurement it added about 15 to 19 % WAL (TOAST
  chunk deletes and full-page images): the system DB's WAL volume matters most when it shares a
  cluster with a source.
- Bloat is bounded by the janitor's `VACUUM (SKIP_LOCKED) walle.log_batches`, run by one instance
  at a time every `vacuum_every` when something was trimmed. A `VACUUM` holds one connection of
  the worker pool (`system_db_pool.worker`) for its run. Autovacuum is also tuned for the table
  (scale factor 0, threshold 1,000, no cost delay) as a backstop. In the D1 measurement, which
  kept a retained window of the last 20,000 offsets per partition (about 65 MB live), the table
  held at about 1.5x its live data (97 MB) against 430 MB with autovacuum alone.
- Byte counts need no scan: each batch stores its starting byte position, so the backlog's bytes
  are one index probe per group and partition.
- Measured with `walle-bench` (HANDOFF has the numbers): a paced 20k rows/s run held the table at
  1.6 to 3.3 MiB with retention on against 108 MiB growing with it off, with no worse append or
  read latency. The unpaced 2 % gate was inconclusive on a loaded host.

### Observing it

Metrics are in the [table](#metrics). Every janitor reports the same gauges
(`walle.log.size`, `walle.log.entries`, `walle.log.age`, `walle.backlog.*`, `walle.log.orphans`),
read from the system DB: **aggregate them across instances with `max`**, never `sum`. The counters
count what each instance did, so those are summed. While the janitor cannot read the system DB it logs a WARN (at most once a minute) and the last
block state stays in force: a blocked reader stays blocked (fail closed).

In the API: `GET /api/v1/log` (partitions, size on disk, who blocks, orphans),
`GET /api/v1/pipelines` and `/{pipeline}` carry `backlog` (changes, bytes, oldest age, effective
limits, `state` of `ok`, `blocking` or `discarding`, entries discarded), a source carries
`blocked`, and `GET /api/v1/pipelines/{pipeline}/discards` lists the ranges (`limit` default 100,
at most 500; `after` is the last `seq`). In the web UI: a log card on the overview with a blocked
banner, a backlog panel and a discards table on the pipeline page.

### Upgrading to a version with retention

Migration `0015_log_retention` adds the byte accounting and the retention tables.

- It **backfills `log_batches.start_byte` in one transaction**, which rewrites every row of the
  heap, O(rows). The heap is small (payloads are TOASTed), but with a large log run the migration
  in a maintenance window (`walle migrate`).
- **Restart every instance after migrating.** A binary from before 0015 that is still running
  fails its appends on the `NOT NULL` `start_byte` column. Follow the stop-everything procedure
  under [Upgrades](#upgrades-and-system-db-migrations).
- A system DB that grew without retention is trimmed by the janitor's first ticks in bounded
  steps (`batch` batches per partition per tick), so the first minutes after the upgrade show
  heavy deletes and `VACUUM` work. A pipeline that was lagging by more than its default
  `max_bytes` (10 GiB) is blocked from the start: raise its limit, or set `discard: old`, in the
  config you deploy.
- **After `walle migrate` and before starting, run `walle log status`.** It lists every consumer
  group with its backlog and flags the ones in no config: groups left behind by pipelines you
  removed before this version. Forget those with `walle log forget-group <id>`. An orphaned group
  never blocks a reader, but it holds retention (the log keeps everything it has not read) until
  it is forgotten, automatically after `log.orphan_grace` (24 h by default) or by hand.
- An older `worker`-only process still running reports no pipelines (see the upgrade note under
  [Orphaned groups](#orphaned-groups)).

## Deployment

walle is one process (`walle --roles=all`, the default) that needs two Postgres databases: the
source it reads and its own system DB. Nothing else runs next to it.

### What the databases need

The source (nothing in it is created except walle's replication slot):

- `wal_level = logical`, with a free replication slot and a free WAL sender.
- A role with the `REPLICATION` attribute (on managed Postgres, membership in `rds_replication`
  also counts) and `SELECT` on the published tables.
- A publication (`publication:` in the source config) that holds the tables to stream.

The system DB:

- Postgres 15 or later, and a database the walle role can `CREATE` schemas in (`walle` and `etl`).
- Put it on its own cluster when you can. On the source's cluster its writes become WAL that the
  source's slot then has to read past: every change walle logs generates more WAL for walle.

`walle check --connect` verifies all of this without writing anything.

### Install

Versions are prereleases (`0.1.0-alpha.N`).

- Tarball: `walle-<version>-<target>.tar.gz` plus `SHA256SUMS` on the GitHub release. Check with
  `sha256sum -c SHA256SUMS`. Linux tarballs run on glibc 2.36 or later (Debian 12, Ubuntu 22.04);
  there is also an Apple Silicon macOS build. Each tarball holds the binary, `LICENSE`,
  `README.md`, the third-party license page and the C library notes.
- Image: `ghcr.io/walle-io/walle:0.1.0-alpha.N` (linux/amd64 and linux/arm64). The package is
  private: `docker login ghcr.io` with a token that can read packages. The image has no shell,
  runs as user `65532` with `WALLE_CONFIG=/etc/walle/walle.yaml`, and exposes the admin port 9464
  and the management API port 8464; mount the config file at that path.
- From source: `cargo install --path crates/bin/walle`.

### Configuration in a container

Mount the config read-only at `/etc/walle/walle.yaml` (`WALLE_CONFIG` is already set) and feed
secrets through the environment with `${ENV}` references, for example `system_db: ${WALLE_SYSTEM_DB}`.
`--log-format json` (or `WALLE_LOG_FORMAT=json`) gives one JSON object per log line. Operator
commands run in the same image and find the same config:

```bash
docker run --rm -v $PWD/walle.yaml:/etc/walle/walle.yaml:ro -e WALLE_SYSTEM_DB -e WALLE_SOURCE_DB \
  ghcr.io/walle-io/walle:0.1.0-alpha.1 check --connect
```

Before the first start:

- `walle check [--connect] [--json]` validates the config and, with `--connect`, the sources (WAL
  level, role, publication, slot room, primary keys), the system DB (version, `CREATE` right) and
  its migrations. It prints `ok`, `warn` or `fail` per finding and exits `1` on any `fail`.
  Passwords are never printed.
- `walle describe [--connect] [--json]` shows what the config does: sources, pipelines, sinks
  (kind and delivery only), and with `--connect` the tables each pipeline selects. A pipeline's
  `filter` and `route` are shown as written, with their `${ENV}` references uninterpolated.
- `walle health [--url URL] [--live] [--timeout D]` probes `/readyz` (or `/livez`) and exits `0` or
  `1`. Without `--url` it reads the admin address from the config, which it loads and validates
  in full (every `${ENV}` the config references must be set); with `--url` it needs no config. It
  is the container's health command because the image has no shell or `curl`.

### Ports and probes

The admin listener (`admin.listen`, default `0.0.0.0:9464`: `/livez`, `/readyz`, `/metrics`, see
[Admin listener and Prometheus](#admin-listener-and-prometheus)) has no authentication. Keep it on
the cluster network: do not put it behind an Ingress or a public Service. The
[management API](#management-api) (`api.listen`, default `127.0.0.1:8464`) is the authenticated
one; expose it, or the proxy in front of it, only with `tokens` or `proxy` configured.

Kubernetes sketch. Run one replica and replace, never overlap: two processes for the same source
must not run at the same time (see Running).

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: walle }
spec:
  replicas: 1
  strategy: { type: Recreate }
  selector: { matchLabels: { app: walle } }
  template:
    metadata: { labels: { app: walle } }
    spec:
      terminationGracePeriodSeconds: 40   # at least shutdown_timeout (25s) + 10s
      containers:
        - name: walle
          image: ghcr.io/walle-io/walle:0.1.0-alpha.1
          env:
            - { name: WALLE_SYSTEM_DB_MIGRATIONS, value: verify }   # a migrate Job applies them
            - name: WALLE_SYSTEM_DB
              valueFrom: { secretKeyRef: { name: walle, key: system-db } }
            - name: WALLE_SOURCE_DB
              valueFrom: { secretKeyRef: { name: walle, key: source-db } }
          ports: [{ name: admin, containerPort: 9464 }]
          livenessProbe: { httpGet: { path: /livez, port: admin } }
          readinessProbe: { httpGet: { path: /readyz, port: admin } }
          securityContext: { readOnlyRootFilesystem: true, runAsNonRoot: true }
          volumeMounts: [{ name: config, mountPath: /etc/walle, readOnly: true }]
      volumes:
        - { name: config, configMap: { name: walle } }
```

`/readyz` is `503` while starting and once a stop begins; `/livez` stays `200` while the process runs.
A reader is ready once its replication slot exists, is consistent and streaming, so a change
committed after `/readyz` turns `200` is captured. It turns not ready again within about half a
second if the stream drops (the reader reconnects after 10 s), and ready once it streams again.

Under `verify` a first install has no schemas yet, so it needs `walle migrate` once before the
first start (a Kubernetes Job, or the compose `migrate` one-shot).

### Upgrades and system-DB migrations

walle's state lives in the system DB (schemas `walle` and `etl`). Migrations are forward-only and
each runs in one transaction. Concurrent starts are safe: walle processes take turns on one
advisory lock in the database and wait at most 120 s for it. Nothing ever migrates a source.

Procedure for a new version (a release with log retention has its own [upgrade
notes](#upgrading-to-a-version-with-retention)):

1. Read the release notes. Run the new version's `walle migrate --dry-run` (same config and
   environment) to see what is pending. It exits `1` while anything is pending, `0` when current.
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

Rollback: an older walle refuses a system DB that a newer one migrated, and names the versions
(it will not run on a schema it does not know). Roll forward, or restore the backup from step 3
and start the old version.

Mode precedence is `WALLE_SYSTEM_DB_MIGRATIONS` (`auto` or `verify`, when set and non-empty), then
`system_db_migrations` in the YAML, then `auto`. A single container keeps `auto` and migrates when
it starts. A split deployment runs `walle migrate` as an init job or init container and sets
`WALLE_SYSTEM_DB_MIGRATIONS=verify` on the long-running pods. `walle check --connect` reports
pending migrations: a warning under `auto`, a failure under `verify`.

Design note for a future Helm chart (not built yet): a `pre-install,pre-upgrade` hook Job runs
`walle migrate` and the pods run with `WALLE_SYSTEM_DB_MIGRATIONS=verify`; an init container that
runs `walle migrate` is the alternative; a single-container (`--roles=all`) release keeps `auto`.

### Docker Compose

`deploy/compose/` runs Postgres (as source and system DB), walle and a webhook receiver:

```bash
cd deploy/compose
docker compose up -d --wait            # builds walle:dev from this repo unless WALLE_IMAGE is set
docker compose exec postgres psql -U postgres -d app -c "insert into orders values (1, 'new', 9.5)"
docker compose logs receiver
docker compose down -v
```

The management API is published on `127.0.0.1:8464` with one operator token, the public demo
token `walle.demo.IWtyXh4SvBHwnR30IMlx7XLTHglNqbkFr2MzmNYmyeQ` (its hash is the default of
`WALLE_API_TOKEN_DEMO` in `docker-compose.yml`; set your own for anything but a local demo):

```bash
curl -s -H 'authorization: Bearer walle.demo.IWtyXh4SvBHwnR30IMlx7XLTHglNqbkFr2MzmNYmyeQ' \
  http://127.0.0.1:8464/api/v1/pipelines
```

The web UI is on the same port: open <http://localhost:8464> and sign in with that token. The
compose config sets `api.session` with a public demo key and `cookie_secure: false` (plain HTTP
on a non-loopback listener), **for this demo only**. The `oidc` profile adds a demo Dex, see
[Try it with Dex](#try-it-with-dex-compose).

`docker-compose.separate-db.yml` moves the system DB to its own Postgres, and the `kafka` profile
(`WALLE_CONFIG_FILE=walle.kafka.yaml docker compose --profile kafka up -d --wait`) adds a Kafka
sink; the `nats` profile (`WALLE_CONFIG_FILE=walle.nats.yaml docker compose --profile nats up -d --wait`)
adds a JetStream server, creates the `CDC` stream (it binds `cdc.>` and the offset markers) and adds an `at_least_once`
NATS pipeline; `docker compose --profile nats run --rm -T nats-init nats --server nats stream subjects CDC` lists what arrived (`stream get CDC --last-for <subject>` prints a message). The file also holds a commented `migrate` one-shot for the `verify` pattern above.

### Stopping

See [Stopping and exit codes](#stopping-and-exit-codes): SIGTERM drains and exits `0`, the
deadline `shutdown_timeout` (default 25 s) exits `1`, a second signal exits `130`. Compose and
Kubernetes grace periods must stay above the deadline.

## Backfills

A backfill copies a table's current rows to the pipelines of its source, through the same log and
workers as the stream. Use it to seed a new sink, to re-send a table after a sink was wrong, or to
snapshot everything when a source is first connected.

**What a sink receives.** Every copied row is a change with `op: read` and `origin.kind:
backfill` (with the `backfill_id`, and `pipelines` when the backfill is limited to some pipelines;
a pipeline not named never sees the row). The row has the key and `after` of the stream's
changes, decoded exactly like a streamed row, and no `before`.

**Guarantees.**

- *Per-key order.* For one primary key, a sink sees every change from transactions that finished
  before the chunk's snapshot, then the row read, then every change from transactions that
  finished after it. A copied row never arrives after a newer change of its key, never overwrites
  one, and never makes a stream change disappear. A row whose key changed in the stream while its
  chunk was waiting is dropped from the chunk (it is counted as `evicted`); the stream already
  carries its newer state.
- *At-least-once.* A backfill that is redone (the reader restarted, a chunk was abandoned or its
  append failed) re-sends rows from its last durable cursor, so a sink can see a row twice. Sinks
  should upsert; `read` rows of one backfill with the same key carry the same state or a newer one.
- *Not a point-in-time snapshot of the table.* Each chunk is read in its own read-only
  transaction, so one backfill is consistent per chunk and per key, not across the whole table.
- *Primary key required.* The table must be published by the source's publication and have a
  primary key. Otherwise the backfill fails, and `walle backfill status` shows why. A backfill
  also fails when its filter is rejected by the source, or its table is dropped.
- *Nothing is written to the source.* Chunks are read in `READ ONLY` transactions; the backfill
  state lives in walle's system DB (schema `walle`).

**Starting.** Backfills are copied by the reader of the source, so it must be running. The CLI
only records the request (it does not connect to the source), and the reader picks it up within a
second.

```bash
# One backfill per table (schema.table); optionally rows matching a SQL filter, and only for some
# pipelines of the source. Prints id, table and state per backfill.
walle backfill start --source main --table public.users --table public.orders \
  --filter 'id > 1000' --pipeline users-to-hook --config walle.yaml
# All backfills, optionally of one source, or in some states (pending, running, completed,
# cancelled, failed); --json prints one array.
walle backfill list --source main --state running pending --config walle.yaml
# One backfill: state, rows, chunks, evicted rows, estimated rows and progress %, cursor, error,
# and times. The estimate is the planner's (`pg_class.reltuples`), so progress is approximate.
walle backfill status bf-1 --config walle.yaml
# Stop a pending or running backfill. Rows already delivered stay delivered. A finished backfill
# cannot be cancelled (an error).
walle backfill cancel bf-1 --config walle.yaml
```

`start` checks the source id and every `--pipeline` against the config (a pipeline must read that
source); it cannot tell whether a table exists, so an unknown table fails its backfill instead.
`--table` takes `schema.table` only, with unquoted names, and one backfill is made per table.

**Initial snapshot.** With `initial_snapshot: true` on a source, the first start of the reader
with that setting creates a backfill of every table the publication holds at that moment, for
every pipeline of the source. On a pipeline, `initial_snapshot: true` does the same for that
pipeline only (so adding a pipeline later can seed just its sink). It happens once per setting:
later starts, and tables published later, copy nothing. To copy more, use `walle backfill start`.
The request is created before the stream starts, but the copy runs behind it like any backfill.

**Config.** Per source, all optional:

```yaml
sources:
  - id: main
    initial_snapshot: false     # true: every published table, all pipelines, on the first start
    backfill:
      chunk_size: 5000          # rows per chunk, 1 to 1,000,000
      max_tables: 2             # tables copied at once, 1 to 64
      max_pending_chunks: 2     # chunks between read and durable, 1 to 16
      max_rows_per_second: null # rows read per second across the source's tables, null: unlimited
      statement_timeout: 5min   # limit of each chunk query, 0 (no limit) or 1ms to 24h
pipelines:
  - id: users-to-hook
    initial_snapshot: false     # true: every published table of its source, this pipeline only
```

`statement_timeout` is set in each chunk's transaction, in place of the 30 s the reader's source
connections use otherwise. A chunk that exceeds it fails and is retried with a backoff; while a
backfill retries, `walle backfill status` shows the last error (cleared by the next durable chunk).
The tenth failure in a row of one kind (one SQLSTATE, such as a statement timeout) fails the
backfill; the source being unreachable never does. A filter that cannot use an index on a large
table is the usual cause: raise the timeout, set it to 0, or lower `chunk_size`.

**Idle sources.** A chunk is placed in the log once the stream has passed the chunk's snapshot
point. When the source has no traffic, the reader only learns that from the replication slot's
confirmed position, which moves when Postgres sends a keepalive after some WAL activity (walle's
own log writes count when the system DB is on the same cluster). On a source with no WAL at all,
a backfill can therefore wait until the next write or keepalive; it is not stuck, and it
proceeds as soon as the position moves.

## Management API

An HTTP API under `/api/v1` for the status and operations of a deployment: instances, sources,
pipelines, the dead-letter queue, backfills, schemas, pause and resume, a live tail of a
pipeline's changes, and an audit log of every change made through it. It does what `walle dlq` and
`walle backfill` do, from anywhere that reaches the listener, with authentication, roles and an
audit trail. Configuration stays in the YAML: sources and pipelines are read-only resources
(`"managed_by": "yaml"`), named by their YAML ids. Every process serving the API reads the
system DB only; it never connects to a source, and it never returns a secret (sink config,
connection strings and passwords, tokens and their hashes). A pipeline's `filter` and `route`
are served as written: a `${ENV}` in them stays a reference, and its value is never shown, nor
quoted by a config or compile error, nor by an evaluation error (one in a log, `walle dlq` or the
API names only its kind and the types involved, such as `cel: unsupported operator add (string,
int)`). What a route expression returns is delivered, though: a value in a header value is sent
and never quoted, but one in a topic, path or header name can appear in the sink's own errors.
Other text you write into an expression literally, such as a token pasted into a `route.headers`
string, is served to every viewer; put secrets in `${ENV}`.

The contract is [`openapi.json`](openapi.json) (OpenAPI 3.1) at the repository root, also served
at `GET /api/v1/openapi.json`. Errors are `application/problem+json` (RFC 9457: `type`, `title`,
`status`, `detail`, `request_id`), with status `400`, `401`, `403`, `404`, `409`, `413`, `415`,
`429`, `503` or `500`. Every response carries an `x-request-id` (a client's own id is kept when it
is at most 64 printable ASCII characters).

### Enabling

The listener starts when the config has an `api` section and the process runs the `api` role
(`--roles=all`, the default, or a list holding `api`). `api: {}` is a complete section: it listens
on `127.0.0.1:8464` with auth `none`, where every caller is an admin with `data:read`. `none` is
accepted only on a loopback address, so `walle check` and the start refuse `0.0.0.0` or `::`
with it; anywhere else, configure `tokens` or `proxy`. `WALLE_API_AUTH` (comma-separated, for
example `tokens,proxy`) overrides `api.auth.methods` when set and non-empty.

`--roles=api` alone runs only the API: it still applies (or, under `verify`, checks) the system-DB
migrations and keeps its instance heartbeat, so API-only processes can run apart from the readers
and workers. The API has its own pool of `system_db_pool.api` connections (default
`log.partitions + 4`: one tail reader per partition, besides the heartbeat, the rate sampler and
audit writes), and its own log `LISTEN` and notifier connections (see the pool accounting under
Tuning). The image
exposes `8464` next to the admin port `9464`; publish it only with authentication configured.

```sh
walle --config walle.yaml                                       # with `api: {}` in walle.yaml
curl -s http://127.0.0.1:8464/api/v1/me                         # who the API thinks you are
curl -s http://127.0.0.1:8464/api/v1/pipelines
```

### The `api` section

Every key, with the defaults except where marked as an example. Unknown keys are refused.

```yaml
api:
  listen: "127.0.0.1:8464"              # auth none needs a loopback address
  auth:
    methods: [tokens, proxy, oidc]      # example; default [none]. none must be alone
    tokens:                             # example entry; `walle token create` prints one
      - { id: ci-bot, hash: "${WALLE_API_TOKEN_CI_BOT}", role: operator, permissions: [] }
    proxy:                              # example; required with method proxy
      trusted_cidrs: ["10.0.0.0/8", "fd00::/8"]   # the proxy's addresses; required, non-empty
      user_header: x-forwarded-user
      groups_header: x-forwarded-groups # null: no groups
      groups_separator: ","
      allow_any_peer: false             # true lets trusted_cidrs hold 0.0.0.0/0 and ::/0
    group_roles: { walle-admins: admin, walle-ops: operator, walle-view: viewer }   # example
    group_permissions: { walle-data: ["data:read"] }                               # example
    oidc:                               # example; required with method oidc (needs api.session)
      issuer: https://idp.example/realms/walle   # https, or http on loopback (or allow_http)
      client_id: walle
      client_secret: "${WALLE_OIDC_CLIENT_SECRET}"   # omit for a public client
      redirect_url: https://walle.example/auth/callback   # the path must be /auth/callback
      scopes: [groups]                  # on top of openid profile email, always sent
      groups_claim: groups              # an array of strings or one string
      username_claim: email             # falls back to preferred_username, then sub
      userinfo: false                   # true: also read the userinfo endpoint
      id_token_algs: [RS256, ES256]
      post_logout_redirect_url: https://walle.example/signed-out   # default <redirect_url origin>/signed-out
      refresh_interval: 1h              # discovery and signing keys; at least 1m
      allow_http: false
      display_name: Single sign-on      # the sign-in button
  # session: { key, idle_timeout, max_age, cookie_secure }   # required by oidc and the UI's token
  #                                     # sign-in; not shown here so that no key is copy-pasted: see
  #                                     # "Sessions, cookies and CSRF" below
  ui:
    enabled: true                       # false: every path outside /api/v1 and /auth is a 404
    token_sign_in: true                 # the sign-in page's "paste a token" form (method tokens)
    proxy_logout_url: null              # example: https://sso.example/oauth2/sign_out (method proxy)
  cors:
    allowed_origins: ["https://console.example"]   # example; default [] (no CORS). "*" is refused
  rate_limit:
    mutations_per_minute: 60            # per principal
    mutation_burst: 10                  # per principal
    auth_failures_per_minute: 10        # per peer IP
  tail:
    max_streams: 8                      # open live tail streams per process
    max_duration: 1h                    # a stream closes after this long
    buffer: 1024                        # changes queued per stream before a slow client lags
  audit:
    retention: 90d                      # at least 1d; pruned hourly
  tls: { cert_file: /etc/walle/api.crt, key_file: /etc/walle/api.key }   # example; default off
```

### Authentication

`api.auth.methods` is tried in order; the first method that recognizes the caller wins. A method
that recognizes a credential and refuses it ends the request with `401` (a bad token is never
retried as another identity), and a request no method recognizes gets `401` with
`WWW-Authenticate: Bearer realm="walle"`. Unauthenticated callers get `401` on every path,
unknown ones included: a `404` only goes to callers who authenticated, so the routes cannot be
enumerated without a credential.

- **`none`**: no credential; every caller is `anonymous`, an admin with `data:read`. Loopback
  only, for a laptop or a sidecar.
- **`tokens`**: static bearer tokens, `Authorization: Bearer walle.<id>.<secret>`. Make each one
  with `walle token create`, which prints the token once and the config entry holding only its
  Argon2id hash:

  ```sh
  walle token create --id ci-bot --role operator     # --data-read also grants data:read
  # token: walle.ci-bot.…            (shown once; store it in your secret manager)
  # config:
  #   - { id: "ci-bot", hash: "$argon2id$v=19$…", role: operator, permissions: [] }
  ```

  Put the entry under `api.auth.tokens`, with the hash through the environment
  (`hash: "${WALLE_API_TOKEN_CI_BOT}"`) so the file holds no hash. To revoke a token, remove its
  entry and restart. The `<id>` picks the one hash to verify; an unknown id still costs one
  verification against a dummy hash, so timing does not tell which ids exist. That parity
  assumes the default Argon2 cost, which `walle token create` uses: a hash made elsewhere with
  other parameters makes its id distinguishable by timing. A verified token is cached for 5
  minutes, so steady traffic pays the Argon2 cost (a few tens of milliseconds) once per token
  per 5 minutes, and at most one verification per CPU runs at a time.
- **`proxy`**: a reverse proxy in front of walle authenticates the user (OIDC, SSO, mTLS) and
  passes the identity in headers: the user in `user_header`, the groups in `groups_header`,
  split on `groups_separator` (at most 64 groups are kept). The headers are believed only when
  the direct TCP peer, never `X-Forwarded-For`, is inside `trusted_cidrs`; a request carrying the
  user header from any other peer is refused with `401` and a warning, since it means a
  misrouted deployment or a forged identity. A user's role is the highest one its groups map to
  in `group_roles`, and its permissions are the union of `group_permissions`; a user whose groups
  map to no role is authenticated but gets `403` everywhere.
- **`oidc`**: sign-in in the browser against an OpenID Connect provider, into a server-side
  session (needs `api.session`). It is for the [web UI](#web-ui); automation keeps using
  tokens. See [OIDC sign-in](#oidc-sign-in). A session also authenticates the API calls the UI
  makes, and the UI's token sign-in creates the same kind of session. Unsafe requests
  authenticated by a session cookie also need the `x-walle-csrf` header (see
  [Sessions, cookies and CSRF](#sessions-cookies-and-csrf)); bearer tokens and proxy headers do
  not.

A proxy example (nginx with an `auth_request` service such as an OIDC proxy; methods `[proxy]`):

```nginx
location /api/ {
    auth_request /oauth2/auth;
    auth_request_set $user   $upstream_http_x_auth_request_user;
    auth_request_set $groups $upstream_http_x_auth_request_groups;
    proxy_set_header X-Forwarded-User   $user;     # set, never passed through from the client
    proxy_set_header X-Forwarded-Groups $groups;
    proxy_set_header Host $host;                   # keep the browser's Host (see "Browsers")
    proxy_pass http://walle:8464;
}
```

```yaml
api:
  listen: "0.0.0.0:8464"
  auth:
    methods: [proxy]
    proxy: { trusted_cidrs: ["10.0.3.7/32"] }       # the proxy's own address
    group_roles: { platform: operator, sre: admin }
```

Notes on `proxy`:

- The proxy must overwrite both headers on every request. Anyone who can reach the listener from
  inside `trusted_cidrs` can claim any identity, so list the proxy's addresses only and keep
  walle's port unreachable from elsewhere.
- Peers are compared as IPv4 when they arrive IPv4-mapped (`::ffff:10.1.2.3` matches
  `10.0.0.0/8`), and `::ffff:…` entries are refused (write the IPv4 form). The same
  normalization means `::/0` does not cover IPv4 peers: with `allow_any_peer: true`, a catch-all
  needs both `0.0.0.0/0` and `::/0`.
- The authentication-failure budget (10 per minute) is per peer IP, so behind a proxy (or any
  load balancer or ingress) every client shares that hop's budget: a client who keeps failing can
  make the others get `429`. This matters with `[tokens, proxy]`, where token failures through
  the proxy count against it.
- With `[tokens, proxy]`, an `Authorization` header that is not a walle token is refused rather
  than passed on to `proxy`, so a proxy that uses Basic authentication must not forward its
  `Authorization` header.

### Roles and `data:read`

Three roles, each including the ones below it: `viewer` reads status, `operator` also changes
things (DLQ actions, backfills, pause and resume), `admin` also reads the audit log. Row data is
behind a separate permission, `data:read`, that no role implies, admin included: it is granted per
token (`permissions: ["data:read"]`, or `walle token create --data-read`) or per group
(`group_permissions`). Row data means DLQ `change` payloads, group keys (they come from primary
keys, which can be emails), the full `last_error` text (sink errors can quote row values),
backfill `filter`s (SQL that can quote row values) and the live tail.

Without `data:read`, DLQ reads leave out `last_error`, `key` and `change` and name the fields left
out in the `x-walle-redacted` response header (`last_error,key,change`; `key` for tombstones).
`error_kind` (`retryable`, `fatal`, `transform`, or `unknown` for entries that never failed or
predate this release) and `error_status` (the sink's status, such as the webhook's HTTP status)
are always shown, so a viewer can still triage. Backfill responses leave out `filter` the same
way (`x-walle-redacted: filter`); the audit log, which only admins read, keeps it. `GET /api/v1/me` shows the caller's role and
permissions.

### Endpoints

All under `/api/v1`; V = viewer, O = operator, A = admin, D = `data:read` also needed.

| Route | Needs | What |
|---|---|---|
| `GET /me` | V | the caller: subject, kind, role, permissions, groups |
| `GET /openapi.json` | V | the OpenAPI document |
| `GET /instances` | V | every process with a heartbeat: version, roles, readiness, staleness, config digest and whether it matches this instance's |
| `GET /sources`, `GET /sources/{source}` | V | sources with readiness, slot statistics and change rates |
| `GET /sources/{source}/schemas?table=` | V | the registered schema versions of the source's tables |
| `GET /pipelines`, `GET /pipelines/{pipeline}` | V | pipelines with their sink (kind and delivery only), transform, state (`running`, `paused`, `degraded`, `stopped`), log lag, parked usage, rates and pause state |
| `GET /log` | V | the internal log: partitions, size, who blocks appends, orphaned groups, see [Log retention](#log-retention-and-backlog-limits) |
| `GET /pipelines/{pipeline}/discards` | V | ranges the pipeline gave up under `discard: old`: `after` (the last `seq`), `limit` (default 100, at most 500) |
| `GET /pipelines/{pipeline}/dlq` | V (D for row data) | parked changes: `status`, `partition`, `limit` (default 50, at most 1,000), `after` (the last id of the previous page) |
| `GET /pipelines/{pipeline}/dlq/{id}` | V (D for row data) | one parked change |
| `GET /pipelines/{pipeline}/dlq/tombstones` | V (D for keys) | what left the pipeline undelivered |
| `POST /pipelines/{pipeline}/dlq/retry` | O | `{"ids": [12, 15]}` or `{"all_dead": true}`; with `exhausted: skip` the response carries the out-of-order warning |
| `POST /pipelines/{pipeline}/dlq/skip` | O | `{"ids": [12]}` |
| `POST /pipelines/{pipeline}/dlq/discard` | O | `{"ids": [...]}`, `{"all_dead": true}` or `{"all": true, "confirm": true}` |
| `POST /pipelines/{pipeline}/pause`, `…/resume` | O | `{"reason": "..."}` (optional), see below |
| `GET /backfills`, `GET /backfills/{id}` | V (D for `filter`) | backfills, filtered by `source` and `state` |
| `POST /backfills` | O | `{"source": "main", "tables": ["public.orders"], "filter": "...", "pipelines": [...]}`; `201` with one backfill per table |
| `POST /backfills/{id}/cancel` | O | cancel a pending or running backfill |
| `GET /pipelines/{pipeline}/tail` | V + D | the live tail (Server-Sent Events), see below |
| `GET /audit` | A | the audit log, see below |

The operations share their code with `walle dlq` and `walle backfill` and behave the same: a
backfill request only records intent, which the source's reader picks up within its poll interval.
A `POST` must send `Content-Type: application/json` (`415` otherwise), even with an empty body
(`{}`). Request bodies are capped at 64 KiB (`413`) and requests other than the tail time out
after 30 s (`503`).

```sh
TOKEN=walle.ci-bot.…
curl -s -H "authorization: Bearer $TOKEN" http://walle:8464/api/v1/pipelines/users-to-hook
curl -s -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"all_dead": true}' http://walle:8464/api/v1/pipelines/users-to-hook/dlq/retry
```

### Pausing a pipeline

```sh
curl -X POST -H 'content-type: application/json' -d '{"reason": "sink maintenance"}' \
  http://127.0.0.1:8464/api/v1/pipelines/users-to-hook/pause
curl -X POST -H 'content-type: application/json' -d '{}' \
  http://127.0.0.1:8464/api/v1/pipelines/users-to-hook/resume
```

A pause stops the pipeline's workers only. Its reader keeps streaming into walle's log, so the
replication slot keeps advancing, the source's WAL does not grow and nothing changes in the
source. A batch in flight finishes and commits first (under `exactly_once` the pause falls between
sink transactions); then the workers read, deliver and redeliver nothing, parked redelivery
included, and stay ready. The resume delivers everything that arrived meanwhile, in order, once.
The pause is a row in the system DB's `walle.pipeline_controls`, so it holds across restarts and
for every instance: each process listens for changes (`NOTIFY walle_control`) and also re-reads
every 4 s, so a pause applies within that poll even when a notification is missed (plus the time
the batch in flight needs). Repeating a pause or a resume answers `200` and changes nothing but
who, when and the reason; both are audited. `GET /api/v1/pipelines/{pipeline}` shows the
requested state and, per instance, whether it reports the pipeline paused: an instance does so
once its workers have received the pause, while a batch in flight may still be finishing (under
`exactly_once`, possibly a sink transaction being retried). The state is `paused` once every
instance running a worker reports it.

**What a long pause costs.** A paused pipeline's backlog grows by the source's change rate, in the
system DB, until it reaches the pipeline's `backlog` limits (`max_bytes` 10 GiB by default; see
[Log retention and backlog limits](#log-retention-and-backlog-limits)). Under `discard: block`
every source then stops reading and its WAL is retained on the source; under `discard: old` the
oldest changes are dropped and recorded. `on_failure.limits` apply to parked changes only. The
whole backlog that is left is delivered on resume. The pause response and the pipeline status show
the `backlog` (`changes`, the log lag, and `ingest_per_sec`, the source's change rate), and carry a
warning built from the pipeline's limits, for example "while paused the backlog grows by the
source's change rate; at 10 GiB (backlog.max_bytes) every source stops reading and the WAL is
retained on the sources (discard: block)". With every limit `null` the warning says the log keeps
growing.

**Upgrade order.** Workers older than this release ignore pauses and keep delivering, and they
write no heartbeat, so the pipeline status cannot show them. Upgrade every worker before relying
on pause.

### Live tail

`GET /api/v1/pipelines/{pipeline}/tail` streams the pipeline's changes as Server-Sent Events, as
its sink would receive them: after its table and op selection, filter and columns, in payload v1.
It needs viewer and `data:read`. Parameters: `table` (`schema.table`), `op`, and `limit` (close
after that many changes, 1 to 10,000).

```sh
curl -N -H "authorization: Bearer $TOKEN" \
  'http://walle:8464/api/v1/pipelines/users-to-hook/tail?table=public.users&limit=100'
```

- `event: change` has `id: <partition>-<offset>` and the change as `data`.
- `event: lagged` (`{"dropped": n}`) says the client fell behind, or retention trimmed entries
  before the tail read them, and changes were lost. `dropped`
  counts log entries before the pipeline's source and transform are applied, so it is an upper
  bound on the pipeline's changes the client missed. A slow client costs at most `api.tail.buffer`
  changes of memory and never slows the workers or other streams.
- `event: end` is the last one, with `reason` `limit`, `max_duration` or `shutdown`.
- A comment line goes out every 15 s while nothing else does.

A stream starts at the log's end when it opens: no history and no resume (`Last-Event-ID` is
ignored), and changes the filter dropped are not shown. At most `api.tail.max_streams` (default
8) streams are open per process (`429` beyond), and each closes after `api.tail.max_duration`
(default 1 h). One set of log readers per process serves every stream, so another stream adds no
reads of the system DB; they start with the first stream and stop 30 s after the last. Streams are not
audited, but each open and close is logged with the caller and the pipeline.

### Audit

Every mutation through the API is recorded in the system DB's `walle.audit`: who (`actor`, its
kind, the peer address), what (`action`, `resource`, the request parameters with payloads left
out), the request id, when it started and finished, and the result. It is written in two phases:
a row with `result: started` before the change, then the outcome (`ok`, `error` with the status
and detail, or `denied` for a `403`). If the `started` row cannot be written, the change is
refused with `503`: no change is unaudited. Once started, the change runs to the end even if the
client disconnects or the request times out, and the audit row, not the HTTP response, says what
happened. A row left `started` (the process died between the two phases) means the outcome is
unknown: check the resource itself.

Authentication failures are not audited (a flood would fill the table); they are logged, counted
in `walle.api.auth.failures` and rate-limited. A `denied` mutation spends the caller's mutation
budget like an allowed one, so beyond it the caller gets `429` and no row is written; a denied
row stores the `count` of an id list, not the ids. Each audit event is also a `tracing` event on
target `walle::audit` and a count in `walle.api.audit{action,result}`. `GET /api/v1/audit` (admin)
pages newest first: `limit` (default 100, at most 1,000), `after` (the previous page's `next`),
`actor` and `action` (for example `pause_pipeline`). Every API process deletes rows older than
`api.audit.retention` (default 90 days) every hour.

### Rate limits

Mutations are limited per principal (`api.rate_limit.mutations_per_minute`, default 60, with a
burst of `mutation_burst`, default 10), and authentication failures per peer IP
(`auth_failures_per_minute`, default 10; once used up, the peer's requests get `429` without being
authenticated). Beyond either, `429` with `Retry-After`. A request with no credentials at all (no
`Authorization` header and no session cookie the key decrypts) and a session that only ran past its
idle timeout or `max_age` are `401` but spend no budget, since a signed-out browser sends several;
bad tokens, forged or undecryptable cookies and revoked tokens do. All are counted in
`walle.api.auth.failures{method,reason}`. The limits are per process. The peer is
the TCP peer, so behind a load balancer, ingress or auth proxy every client shares that hop's
authentication-failure budget: one client that keeps failing can make the others get `429`. Requests are
counted in `http.server.request.duration` (by route, method and status) and `429`s in
`walle.api.rate_limited`.

### Browsers, CORS and TLS

A page in the operator's browser can reach a loopback API (a cross-site form, DNS rebinding), so
the API checks before authentication:

- with auth `none`, the `Host` must be `localhost`, `127.0.0.1` or `[::1]` (any port), else `403`;
- in every mode, a `POST` must send `Content-Type: application/json` (`415`), which a plain form
  cannot and which forces a CORS preflight;
- in every mode, a `POST` carrying an `Origin` must come from the request's own origin or an
  allowed CORS origin (`403`). The own-origin check is a literal match: the `Origin` must equal
  `http://` or `https://` followed by the `Host` header. Behind a proxy that rewrites `Host`
  (nginx's `proxy_pass` does by default), a browser's own origin does not match: keep the `Host`
  (`proxy_set_header Host $host`) or list the origin in `api.cors.allowed_origins`.

CORS is off by default. `api.cors.allowed_origins` lists the browser origins
(`scheme://host[:port]`, exactly as a browser sends them) that may call the API, with methods GET
and POST and request headers `authorization` and `content-type`, without credentials (cookies);
`*` is refused.

`api.tls` serves the API over TLS in the process (PEM certificate chain, leaf first, and a PKCS#8,
PKCS#1 or SEC1 key). The files are read once at startup: restart to rotate them. A reverse proxy
that terminates TLS stays the recommended deployment. On stop, the listener waits at most 2 s for
requests in flight, with TLS or without, and live tail streams end with `reason: shutdown`.

### Where the state lives

All in the system DB, created by the forward-only migrations `0010` to `0014` (retention's tables are in `0015`, see [Log retention](#log-retention-and-backlog-limits)):

| Table | Migration | What |
|---|---|---|
| `walle.audit` | `0010_audit` | the audit log |
| `walle.instances` | `0011_instances` | one heartbeat row per process (every 5 s; stale after 30 s, deleted on a clean stop and by any instance after 1 h stale): roles, readiness, config digest, slot statistics, counter totals, observed pauses |
| `walle.parked` (`error_kind`, `error_status`) | `0012_parked_error_kind` | the structured part of a parked change's last error |
| `walle.pipeline_controls` | `0013_pipeline_controls` | requested pauses, with reason and who changed them |
| `walle.sessions` | `0014_sessions` | browser sessions of the web UI (id, payload, expiry); used only with `api.session` |

Each API process answers from the system DB, so every instance serves the same status and
operations. Rates are per second over the last 60 s, from the heartbeats' counter totals (the
counters Prometheus shows). The config is each instance's own: `GET /api/v1/instances` reports
each instance's config digest and whether it matches.

### The OpenAPI document

`openapi.json` is generated from the routes and committed; the test `openapi_json_is_current`
(part of `just ci`) fails when it is out of date. After changing a route, or bumping the crate
version (`info.version` is the `walle-api` crate version, so a version bump changes the
document), run `just openapi` and commit the result. Clients can be generated from the file. No
Swagger UI is bundled.

## Web UI

A single-page app, embedded in the `walle` binary and served by the same listener as the
[management API](#management-api) (default `127.0.0.1:8464`). It shows what the API shows and does
what the API does, with the same roles: the overview of pipelines and sources with their rates,
a pipeline page (status, pause and resume, the dead-letter queue, the live tail), backfills and
schema history. Sources and pipelines are read-only ("managed by YAML"); there is no config
editing and no audit page yet. It adds no state of its own beyond sessions.

![Overview, light](docs/screenshots/overview-light.png)

### Screenshots

| | Light | Dark |
|---|---|---|
| Overview | ![Overview, light](docs/screenshots/overview-light.png) | ![Overview, dark](docs/screenshots/overview-dark.png) |
| Pipeline | ![Pipeline, light](docs/screenshots/pipeline-light.png) | ![Pipeline, dark](docs/screenshots/pipeline-dark.png) |
| Dead-letter queue | ![DLQ, light](docs/screenshots/dlq-light.png) | ![DLQ, dark](docs/screenshots/dlq-dark.png) |
| Backfills | ![Backfills, light](docs/screenshots/backfills-light.png) | ![Backfills, dark](docs/screenshots/backfills-dark.png) |
| Schemas | ![Schemas, light](docs/screenshots/schemas-light.png) | ![Schemas, dark](docs/screenshots/schemas-dark.png) |
| Live tail | ![Tail, light](docs/screenshots/tail-light.png) | ![Tail, dark](docs/screenshots/tail-dark.png) |
| Sign-in | ![Sign-in, light](docs/screenshots/sign-in-light.png) | ![Sign-in, dark](docs/screenshots/sign-in-dark.png) |
| Signed out | ![Signed out, light](docs/screenshots/signed-out-light.png) | ![Signed out, dark](docs/screenshots/signed-out-dark.png) |

On a phone (375 px) the sidebar becomes a top bar with a drawer and tables become stacked cards:

| Overview | Pipeline |
|---|---|
| ![Overview at 375 px](docs/screenshots/overview-mobile-light.png) | ![Pipeline at 375 px](docs/screenshots/pipeline-mobile-light.png) |

### Enabling and modes

The UI is on whenever the API is: `api.ui.enabled` defaults to `true`. With `enabled: false`, or in
a binary built without the UI (below), every path outside `/api/v1` and `/auth` answers a plain
`404`. How a user signs in depends on `api.auth.methods`:

| Method | What the UI does |
|---|---|
| `none` | No sign-in. The user is shown as "local access (no auth)": an admin with `data:read`. The loopback `Host` guard still applies. |
| `tokens` | "Sign in with a token" (below), when `api.ui.token_sign_in` is on (default) and `api.session` exists. Without `api.session` the sign-in page says so and walle warns at start. |
| `proxy` | The proxy authenticates every request, static files included; the UI just calls `/api/v1/me`. `api.ui.proxy_logout_url` (for example an oauth2-proxy `/oauth2/sign_out`) becomes the sign-out link. |
| `oidc` | "Single sign-on" against the identity provider, see [OIDC sign-in](#oidc-sign-in). |

Methods combine (`[oidc, tokens]` shows both on the sign-in page). What a user can do is the
[role](#roles-and-dataread) its groups or token grant: buttons the user cannot use are shown
disabled with a tooltip naming the role, navigation the user cannot use is hidden, and the live
tail is never opened without `data:read`. The UI reads the required role of every operation from
`openapi.json`, so it follows the server's own table.

**Token sign-in.** `POST /auth/token {"token": "walle.<id>.<secret>"}` verifies the token like a
bearer token and starts a server-side session; the token itself is never stored in the browser.
Every request re-checks that the token id is still configured with the same hash, so removing or
rotating the token ends its sessions at once. Sign-ins and sign-outs are audited like mutations,
and failures count against the per-peer authentication-failure limit.

**Served at the root only.** The UI must live at the root of a host (`https://walle.example/`),
not under a sub-path. Assets under `/assets/` are content-hashed and cached for a year
(`immutable`); everything else, `index.html` included, is `no-cache` with an `ETag`, and a `.br`
copy is served when the browser accepts Brotli. A deep link such as `/pipelines/orders` returns
`index.html` for a browser (`Accept: text/html`); a missing `/assets/x.js` is a real `404`, never
HTML. The UI needs no authentication to be fetched (it holds no data); the data comes from the
API.

**Content Security Policy.** Every UI response carries:

```
Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:;
  font-src 'self'; connect-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'self';
  frame-ancestors 'none'
```

(one line), plus `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`,
`Cross-Origin-Opener-Policy: same-origin` and a `Permissions-Policy` that denies camera,
microphone and geolocation. There are no inline scripts or `<style>` elements and no request to
another origin, so a reverse proxy must not add one of its own CSPs that conflicts. Every
end-to-end test fails on a `securitypolicyviolation` event.

### Sessions, cookies and CSRF

Sessions exist only when the config has `api.session`; they are required by the `oidc` method and
by the UI's token sign-in. They live in the system DB (`walle.sessions`, migration `0014`) and every
API instance deletes expired rows every 10 minutes.

```yaml
api:
  session:
    key: "${WALLE_API_SESSION_KEY}"   # at least 64 bytes, base64; `walle session-key` prints one
    idle_timeout: 1h                  # default 1h; must be above zero and not exceed max_age
    max_age: 12h                      # default 12h
    cookie_secure: null               # default: automatic (below)
```

- **The session key.** Make one with `walle session-key` (it prints the bare key, base64 of 64
  random bytes, on stdout and a hint on stderr) and give it to walle through the environment:
  `export WALLE_API_SESSION_KEY=$(walle session-key)` with `key: "${WALLE_API_SESSION_KEY}"`. Prefer that to a literal key in the file: when a key is
  written literally, walle turns off the YAML error snippets, so that no config error can quote it.
  The key encrypts the session cookie and the sign-in flow cookie and is never logged or returned.
  **Every instance behind one URL needs the same key** (a session made by one instance is read by
  the others through the shared system DB), and **changing the key signs everyone out**. There is
  no key ring.
- **Lifetimes.** A session ends after `idle_timeout` (1 h) without a request, and `max_age` (12 h)
  after sign-in however active the user is. There are no refresh tokens: when a session ends the
  user signs in again (one click while the identity provider's own session lasts). The role and
  permissions are recomputed from the groups on every request with the current config, so a config
  change applies at once and a role is never frozen at sign-in. Each sign-in makes a new session
  id, so a session cannot be fixed.
- **Cookies.** The session cookie is `HttpOnly`, `SameSite=Strict`, `Path=/`, with no `Domain`,
  and its value is encrypted. Its name is `__Host-walle_session` when `Secure`, and
  `walle_session` when not (the `__Host-` prefix requires `Secure`). `Secure` is automatic:
  - with OIDC on, it is on unless `redirect_url` is plain `http://` on a loopback host;
  - without OIDC, it is on when `api.tls` is set or the listener is not a loopback address, and
    off for plain HTTP on loopback.

  `api.session.cookie_secure: true` or `false` overrides the rule. **The trap:** plain HTTP on a
  non-loopback address gets a `Secure` cookie that the browser then refuses to keep, so sign-in
  appears to do nothing. That setup only works behind a proxy that terminates TLS (the browser
  talks HTTPS to the proxy, so the cookie is stored); `cookie_secure: false` is for demos such as
  the compose files and nothing else. At start walle logs the cookie's name and `Secure`, and warns
  when the automatic rule gives `Secure` on a plain-HTTP, non-loopback listener, or when
  `cookie_secure: false` is set on a non-loopback listener. An OIDC `redirect_url` that is plain
  `http://` on a non-loopback host (`allow_http: true`) is refused unless `cookie_secure: false`
  is set. When a token sign-in succeeds but the browser drops the cookie, the sign-in page says
  so.
- **CSRF.** Three layers: `SameSite=Strict`, the [browser checks](#browsers-cors-and-tls) (JSON
  content type and own `Origin` on every unsafe method), and a per-session token. `GET
  /api/v1/me` returns `session.csrf_token`, which the UI sends as `x-walle-csrf` on every unsafe
  request; a request authenticated by a session cookie without it, or with another value, gets
  `403`. `POST /auth/logout` needs it too. Bearer tokens and proxy headers are unaffected. The
  header's value is never logged.
- **Behind a proxy**, keep the browser's `Host` (the own-origin check is a literal match, see
  [Browsers, CORS and TLS](#browsers-cors-and-tls)), terminate TLS there, and forward `/`,
  `/api/` and `/auth/` to walle.

### Building and running without the UI

The `ui` cargo feature of `walle` is on by default and embeds `ui/dist`.

- `cargo build` works without bun: when `ui/dist` does not exist, a placeholder page ("this walle
  was built without the web UI; run `just ui`") is embedded and cargo prints a warning. So
  `just ci` never needs bun.
- `just ui` builds the real `ui/dist` with bun. In a debug build the files are read from disk at
  run time, so rebuilding `dist` is enough to see a change without recompiling walle.
- `WALLE_UI_REQUIRE_DIST=1` makes the build fail instead of embedding the placeholder. The
  Dockerfile and the release builds set it, so a release cannot ship the placeholder.
- `cargo build -p walle --no-default-features --features kafka` leaves out all UI code: the
  binary then answers every path outside `/api/v1` and `/auth` with a plain `404`.
- The image builds the UI in its own stage with bun (Wolfi's `bun` package, pinned to the exact
  revision, the same version as `ui/package.json`'s `packageManager`), embeds only the
  `dist` files, and contains no bun. It ships the UI's third-party licenses at
  `/usr/share/doc/walle/THIRD-PARTY-LICENSES-UI.txt`.

All UI tooling is bun, never Node, npm, npx or pnpm: `just ui`, `just ui-check` (generated client
in sync with `openapi.json`, Biome lint with the Ultracite preset, `tsc`, Vitest, build, bundle
budget, license gate), `just ui-dev` (Vite on 5173, proxying `/api` and `/auth` to a walle on
`127.0.0.1:8464`) and `just ui-e2e` (Playwright and axe against a real walle, Postgres 17 and Dex;
needs Docker). Budgets: initial JavaScript at most 180 KB gzip, CSS at most 25 KB gzip, `dist` at
most 1.5 MB raw; bundled licenses limited to MIT, ISC, Apache-2.0, BSD-2/3-Clause, 0BSD, OFL-1.1
and Unlicense. Details: `ui/README.md`.

## OIDC sign-in

walle can sign users in through an OpenID Connect provider (authorization code with PKCE `S256`,
plus `state` and `nonce`) and give them a [session](#sessions-cookies-and-csrf). It is for the web
UI; scripts keep using [tokens](#authentication). Needs `api.session`, and `oidc` in
`api.auth.methods`.

```yaml
api:
  listen: "0.0.0.0:8464"
  auth:
    methods: [oidc, tokens]
    group_roles: { walle-admins: admin, walle-operators: operator, walle-viewers: viewer }
    group_permissions: { walle-data: ["data:read"] }
    oidc:
      issuer: https://idp.example/realms/walle        # exactly as the provider's discovery says
      client_id: walle
      client_secret: "${WALLE_OIDC_CLIENT_SECRET}"    # omit for a public client
      redirect_url: https://walle.example/auth/callback   # register this at the provider
      scopes: [groups]                  # on top of openid profile email
      groups_claim: groups
      username_claim: email
      post_logout_redirect_url: https://walle.example/signed-out
  session:
    key: "${WALLE_API_SESSION_KEY}"
```

| Key | Default | |
|---|---|---|
| `issuer` | required | `https`, or `http` on loopback or with `allow_http`. **Compared byte for byte** with the discovery document's `issuer` and the ID token's `iss`: write it exactly as the provider publishes it, a trailing `/` included (Auth0 publishes one, Keycloak and Dex do not). A mismatch fails discovery. |
| `client_id` | required | |
| `client_secret` | none | Makes walle a confidential client (`client_secret_basic`); normally `${WALLE_OIDC_CLIENT_SECRET}`. Without it walle is a public client (PKCE only). Never logged or returned. |
| `redirect_url` | required | The callback as registered at the provider. The path must be exactly `/auth/callback`. |
| `scopes` | `[]` | Sent on top of `openid profile email`, which are always requested. |
| `groups_claim` | `groups` | The claim with the user's groups: an array of strings or one string. |
| `username_claim` | `email` | Shown in the UI and used as the audit actor; falls back to `preferred_username`, then `sub`. The audit parameters always carry `iss` and `sub`. |
| `userinfo` | `false` | Also read the userinfo endpoint. It is read anyway when the ID token lacks the groups claim; userinfo wins where both have a claim. |
| `id_token_algs` | `[RS256, ES256]` | Accepted signature algorithms (public-key only; `HS*` and `none` are refused). |
| `post_logout_redirect_url` | `<redirect_url origin>/signed-out` | Where the provider sends the browser after logout. |
| `refresh_interval` | `1h` | How often discovery and the signing keys are re-read; at least 1 minute. |
| `allow_http` | `false` | Accept a plain `http://` issuer on a host that is not loopback. Demos only. |
| `display_name` | `Single sign-on` | The sign-in button's text. |

**Roles.** Groups map to a role through the same `api.auth.group_roles` and `group_permissions` as
the `proxy` method (the highest role wins; permissions are the union). **A user whose groups map
to no role is refused**: no session is created, the attempt is audited `denied`, and the UI says
"Your account has no role in this walle". (The `proxy` method keeps its behavior, authenticated and
then `403` everywhere, because walle cannot refuse a proxy's login.)

**What walle checks in the ID token:** signature, `iss`, `aud`, `azp` (when present it must be the
client id), `exp` and `nonce`, with 60 s of clock skew. Plain `http://` issuers are refused unless
loopback or `allow_http`.

**The flow.** `GET /auth/login` redirects to the provider and sets a short-lived flow cookie
(`__Host-walle_oidc` or `walle_oidc`, `SameSite=Lax`, 10 minutes, encrypted with the session key)
that carries the state, nonce, PKCE verifier and the page to return to; a `Strict` session cookie
would not survive the redirect back from the provider. The callback validates everything, writes
the sign-in audit row, creates the session and answers `200` with a tiny page whose meta refresh
goes to the page the user wanted. (A `302` would lose the `Strict` cookie once.) Only a local path
is kept as the return target; `//host`, `/\host` and absolute URLs become `/`. The whole callback,
every call to the provider included, has a **20 s deadline**; a slow provider ends as an audited
refusal. Callbacks with a missing or invalid flow cookie or a wrong `state` are logged, counted
(`walle.api.auth.failures{method="oidc"}`) and limited per peer, not audited. Since the browser
navigates to `/auth/login` and `/auth/callback`, every refusal there is a small page that returns
to the sign-in page with a message (`/sign-in?error=sign_in_failed`, `no_role` or
`idp_unavailable`), keeping the status code; never a raw JSON error.

**Logout.** `POST /auth/logout` (session and `x-walle-csrf`) deletes the session and clears the
cookie, audits `sign_out`, and answers `{ "redirect": url }`. When the provider advertises an
`end_session_endpoint` (Keycloak always, Dex with sessions enabled), the URL is its RP-initiated
logout: `id_token_hint`, `client_id` and `post_logout_redirect_uri`
(`post_logout_redirect_url`). **The provider must have that URL registered**: in Dex it is
`postLogoutRedirectURIs` on the client, and without it Dex answers `400 Unregistered
post_logout_redirect_uri` at logout; Keycloak calls it "Valid post logout redirect URIs". Without
an end-session endpoint, and for token sessions, the redirect is `/signed-out`.

**Discovery, key rotation and outages.** Discovery runs in the background at startup and never
blocks it (pipelines do not depend on the provider). Until the first discovery succeeds
`/auth/login` answers `503` with a page back to the sign-in page, which says the identity
provider cannot be reached, and discovery retries with a backoff
from 1 s to 60 s; `/readyz` is not affected. Discovery and the signing keys are re-read every
`refresh_interval`, and a failed refresh keeps the last good copy and logs a warning. When an ID
token is signed with an unknown `kid`, or fails verification against the cached keys, walle
re-fetches the keys once and retries (at most one re-fetch per 60 s however many bad tokens
arrive), so a key rotation at the provider needs no restart. During a provider outage existing
sessions keep working, since they need no provider calls; only new sign-ins fail. Metrics:
`walle.api.oidc.discovery{result}`, `walle.api.oidc.jwks_refresh{reason,result}` and
`walle.api.oidc.sign_ins{result}`.

**Audit.** Every sign-in that reaches the callback with a valid flow is audited in `walle.audit`
(`action` `sign_in` or `sign_out`, `actor_kind` `oidc` or `token`, result `ok`, `denied` or
`error`, parameters `{iss, sub, groups, role}`). The `started` row is written before the session
exists; if it cannot be written, sign-in answers `503` (for OIDC, a page back to the sign-in page),
so no sign-in goes unaudited. Mutations
made through a session are audited as usual, with the user as the actor.

#### Try it with Dex (compose)

`deploy/compose/` has an `oidc` profile with [Dex](https://dexidp.io) as a demo provider and a
walle config (`walle.oidc.yaml`, methods `[oidc, tokens]`) wired to it:

```bash
cd deploy/compose
WALLE_CONFIG_FILE=walle.oidc.yaml docker compose --profile oidc up -d --wait
# open http://localhost:8464 and choose "Dex (demo)":
#   alice@example.com / alice-test-password   group walle-operators: operator
#   bob@example.com   / bob-test-password     no group: refused ("no role")
docker compose --profile oidc down -v
```

The issuer is `http://dex.localhost:5556/dex` on purpose: browsers resolve `*.localhost` to
loopback and reach the published port 5556, and compose gives the Dex service the same name as a
network alias, so the browser and the walle container read the same issuer. Everything in it is a
public demo secret (the Dex client secret `WALLE_OIDC_CLIENT_SECRET`, the session key, the user
passwords), `allow_http: true` accepts Dex's plain HTTP, and `cookie_secure: false` is there only
because the demo is plain HTTP on a non-loopback listener. **Never copy those into a real
deployment.** `just compose-smoke --profile oidc` checks that `/auth/login` redirects to Dex.

#### Other providers

- **Keycloak.** Issuer `https://keycloak.example/realms/<realm>` (no trailing slash). Create an
  OpenID Connect client with the standard flow, set the valid redirect URI to
  `https://walle.example/auth/callback` and the valid post-logout redirect URI to
  `https://walle.example/signed-out`. Groups are not in the token by default: add a **Group
  Membership** mapper to the client (token claim name `groups`, **Full group path off** so the
  names match `group_roles`, add to ID token), or put it on a client scope and list that scope in
  `scopes`. Or set `userinfo: true` and add the mapper to userinfo.
- **Microsoft Entra ID.** Issuer `https://login.microsoftonline.com/<tenant-id>/v2.0` (v2.0
  endpoints; an `issuer` ending differently fails the byte-for-byte check). Register a web app
  with the redirect URI `https://walle.example/auth/callback`. Under Token configuration, add a
  **groups** claim (security groups, ID tokens). Entra sends group **object IDs**, so
  `group_roles` keys are the IDs (`"8c1e…": admin`). Past about 200 groups Entra sends a
  "groups overage" link instead of the claim, which walle does not follow: assign the app's roles
  to fewer groups ("groups assigned to the application") to stay under the limit.
- **Others.** Anything that publishes `/.well-known/openid-configuration`, signs ID tokens with
  RS256 or ES256 and returns groups in a claim (or from userinfo) works. For a provider that has
  no groups, only a username, use `proxy` or tokens instead.

## Observability

Telemetry is off unless the config has a `telemetry:` section: no exporter and no
traces (the admin listener below is separate and on by default). It never blocks or fails delivery; exporter errors are logged, never propagated, and an
unreachable collector does not delay startup.

```yaml
telemetry:
  service_name: walle                     # resource attribute; default "walle"
  otlp:                                   # omitted: no OTLP export
    endpoint: http://localhost:4317       # http:// or https://; with protocol http, the collector base URL
    protocol: grpc                        # grpc (default) | http (protobuf)
    export_interval: 10s                  # metrics push period
  traces:
    sample_ratio: 0.0                     # fraction of source batches traced, 0..1; above 0 needs otlp
  prometheus: true                        # serve GET /metrics on the admin listener; default false
  sample_interval: 5s                     # period of the gauge sampler
```

The gauge sampler reads log lag and parked usage every `sample_interval`. Replication slot
statistics are sampled every `sample_interval` (5 s without a `telemetry` section) whenever the
process runs readers, with or without telemetry: they feed the slot gauges and the process's
instance heartbeat. The slot sampler opens its own read-only connection to each source (queries
on `pg_catalog` only; nothing is created in the source) and reconnects on error; a failing sample
is logged at most once a minute per subject and never stops walle.

Every process also keeps a heartbeat row in the system DB's `walle.instances` (every 5 s, deleted
on a clean stop and by any instance once stale for an hour), with its roles, readiness, config
digest, slot statistics, the totals of its own counters and whether its workers observe each
pipeline as paused. The totals come from the same SDK
meter provider the exporters read, which is built even without a `telemetry` section.

### Metrics

Durations are in seconds (`s`), sizes in bytes (`By`). Latency histograms use the boundaries
0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.06, 0.075, 0.09, 0.1,
0.125, 0.15, 0.175, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1, 2.5, 5, 10, 30. These boundaries changed
from earlier releases (they are finer between 5 ms and 300 ms), so bucket series recorded before
the change do not line up with the new ones.
The Prometheus names replace dots with underscores and add `_total` to counters and the unit to
the name (`walle_deliveries_total`, `walle_delivery_latency_seconds_bucket`).

| Metric | Type, unit | Attributes |
|---|---|---|
| `walle.source.changes` | counter | `source` |
| `walle.source.batch.events` | histogram (events per etl batch; boundaries 1, 10, 100, 1k, 10k, 100k) | `source` |
| `walle.source.batch.duration` | histogram, `s` (receipt until the batch is durable in the log: convert, register schemas, emit, including any wait behind earlier in-flight batches) | `source` |
| `walle.source.batch.fill` | histogram, `s` (per destination batch: newest minus oldest `txn.commit_ts`) | `source` |
| `walle.source.receive.latency` | histogram, `s` (source commit time to the reader receiving it) | `source` |
| `walle.source.slot.lag` | gauge, `By` (current WAL position minus the slot's confirmed flush) | `source` |
| `walle.source.slot.lag.time` | gauge, `s` (`pg_stat_replication.flush_lag`) | `source` |
| `walle.source.slot.safe_wal_size` | gauge, `By` | `source` |
| `walle.source.slot.wal_status` | gauge (1 for the slot's current status, 0 for the others) | `source`, `status` (`reserved`, `extended`, `unreserved`, `lost`) |
| `walle.source.restarts` | counter (in-process reader restarts) | `source`, `reason` (`schema_change`) |
| `walle.schema.registrations` | counter (table schema versions registered) | `source`, `table` |
| `walle.backfill.rows` | counter, `{row}` (backfilled rows dispatched after eviction and durable in the log) | `source`, `table` |
| `walle.backfill.chunks` | counter, `{chunk}` (chunk outcomes; `abandoned` chunks are redone with a new snapshot, `failed` covers failed reads, failed emits and failed validation) | `source`, `table`, `outcome` (`emitted`, `abandoned`, `failed`); `reason` (`lingering`, `history_gap`, `schema_mismatch`) on `abandoned` |
| `walle.backfill.evicted` | counter, `{row}` (chunk rows dropped because the stream had a newer change of the key) | `source`, `table` |
| `walle.backfill.chunk.duration` | histogram, `s` (time per chunk phase: `select` the chunk query, `wait` the wait for the stream to pass the chunk's snapshot, `emit` the log append) | `source`, `phase` (`select`, `wait`, `emit`) |
| `walle.backfill.active` | gauge, `{backfill}` (backfills running in this reader) | `source` |
| `walle.backfill.estimated_rows` | gauge, `{row}` (`pg_class.reltuples` of the table when its backfill started; absent before the table's first analyze) | `source`, `table` |
| `walle.log.append.duration` | histogram, `s` | `outcome` (`ok`, `error`) |
| `walle.log.append.phase.duration` | histogram, `s` (time inside one Postgres log append; `acquire` is the pool wait, `fence` the epoch statement including any lock wait, `head` the head lock and dedupe read, `encode` replay filtering and payload encoding, `write` the head update, batch insert and positions upsert, `commit` the commit including the WAL flush; the wakeup NOTIFY is sent after the commit by a separate connection and is not part of the append) | `phase` (`acquire`, `fence`, `head`, `encode`, `write`, `commit`) |
| `walle.log.visible.latency` | histogram, `s` (from an append returning `Ok` to the first `read` in this process that returns its last offset; recorded only when the reader and worker share a process. Appends wake same-process workers directly at commit, just before they return, so a read that wins that race is recorded at the next read past it instead, which overstates that sample) | none |
| `walle.log.append.changes` | counter | none |
| `walle.log.commit.duration` | histogram, `s` | `outcome` (`ok`, `error`) |
| `walle.log.lag` | gauge (changes: log end minus committed offset; a group that never committed lags by the whole partition) | `group` (the pipeline id), `partition` |
| `walle.log.size` | gauge, `By` (payload bytes retained) | `partition` |
| `walle.log.entries` | gauge, `{entry}` (entries retained: head minus log start) | `partition` |
| `walle.log.age` | gauge, `s` (age of the oldest retained batch, by the system DB's clock; 0 when empty) | `partition` |
| `walle.backlog.changes` | gauge, `{change}` (log entries from the pipeline's `max(committed, floor)` to the end, every source's, summed over partitions) | `pipeline` |
| `walle.backlog.bytes` | gauge, `By` (payload bytes of those whole batches) | `pipeline` |
| `walle.backlog.age` | gauge, `s` (age of the oldest batch of the backlog; 0 when empty) | `pipeline` |
| `walle.backlog.blocked` | gauge (1 while the pipeline is over a `discard: block` limit and every reader waits, else 0) | `pipeline` |
| `walle.log.trimmed.entries` | counter, `{entry}` (entries retention deleted) | none |
| `walle.log.trimmed.bytes` | counter, `By` (payload bytes retention deleted) | none |
| `walle.log.trim.duration` | histogram, `s` (one trim of one partition) | none |
| `walle.log.vacuum.duration` | histogram, `s` (one `VACUUM` of `walle.log_batches`) | none |
| `walle.log.floor.raised` | counter, `{entry}` (entries a `discard: old` floor raise gave up) | `pipeline`, `reason` (`max_bytes`, `max_messages`, `max_age`) |
| `walle.log.orphans` | gauge, `{group}` (consumer groups in no running instance's config) | none |
| `walle.log.orphans.forgotten` | counter, `{group}` (orphaned groups forgotten after `log.orphan_grace`) | none |
| `walle.log.discarded` | counter, `{entry}` (entries a worker skipped to its `discard: old` floor) | `pipeline`, `reason` (`max_bytes`, `max_messages`, `max_age`) |
| `walle.worker.read.latency` | histogram, `s` (source commit time to read from the log) | `pipeline` |
| `walle.worker.phase.duration` | histogram, `s` (time per worker tick phase; `wait` is the idle `wait_for`; while a worker knows its partition has nothing parked it skips the `due` and `blocked_keys` probes and records no `retry` or `blocked` sample for that tick; `retry` then covers the once-per-second `any_parked` check and the due query) | `pipeline`, `phase` (`expire`, `retry`, `read`, `blocked`, `transform`, `resolve`, `deliver`, `park`, `commit`, `wait`) |
| `walle.delivery.latency` | histogram, `s` (source commit time to sink acknowledgement) | `pipeline`, `sink` |
| `walle.delivery.duration` | histogram, `s` (one sink call) | `pipeline`, `sink` |
| `walle.deliveries` | counter (changes) | `pipeline`, `sink`, `outcome` (`ok`, `retryable`, `fatal`) |
| `walle.transactions` | counter (`exactly_once` sink transactions; `path` `log` is a batch from the log, `retry` a redelivery of parked changes) | `pipeline`, `sink`, `path` (`log`, `retry`), `outcome` (`committed`, `retry`, `rejected`, `fenced`, `unknown`) |
| `walle.retries` | counter (retry-path attempts) | `pipeline`, `outcome` |
| `walle.parked` | counter (changes parked) | `pipeline`, `status` (`retrying`, `dead`) |
| `walle.parked.messages` | gauge | `pipeline`, `status` |
| `walle.parked.bytes` | gauge, `By` | `pipeline`, `status` |
| `walle.tombstones` | counter | `pipeline`, `reason` (`discarded_old`, `expired`, `at_most_once_failed`, `transform_failed`, `transform_skipped`) |
| `walle.filtered` | counter (changes the pipeline's `tables`, `ops` or `filter` kept from the sink, on the log path and on retry; they are not parked or tombstoned) | `pipeline`, `reason` (`table`, `op`, `filter`) |
| `walle.transform.errors` | counter (changes whose filter, route or column rule failed; handled per `on_transform_error`) | `pipeline`, `stage` (`filter`, `route`, `columns`), `action` (`dead`, `skip`) |
| `walle.nats.duplicates` | counter (publish acks the server flagged as duplicates of a message inside the stream's `duplicate_window`; the change is delivered, not stored twice) | `stream` |
| `walle.nats.connection.events` | counter (NATS client connection events) | `event` (`connected`, `disconnected`, `server_error`, `slow_consumer`, `lame_duck`, `client_error`) |
| `walle.discard.block.stalls` | counter (stall episodes of a discard-blocked partition) | `pipeline` |
| `walle.partitions.stalled` | up-down counter (partitions currently stalled) | `pipeline` |

Notes:

- `walle.deliveries{outcome="retryable"}` counts every change the sink failed, including later
  changes of the same key that the worker refused to send after the first one failed.
  `walle.retries` counts retry-path attempts instead, so the two differ.
- The latency metrics (`walle.source.receive.latency`, `walle.worker.read.latency`,
  `walle.delivery.latency`) measure from the source's commit timestamp, so clock skew between the
  source database and the walle host shifts them (a skewed clock can even push them below zero,
  which is recorded as 0).
- `walle.source.slot.lag.time` needs a role that can read the walsender's row in
  `pg_stat_replication` (the replication role itself or `pg_read_all_stats`); without it, or
  while the reader is not connected, the metric is not updated. The other slot gauges and
  `walle.log.lag` are likewise not updated on a tick where the slot, the row or the query is
  missing; exporters keep reporting the last recorded value (cumulative export), so a stale
  value can outlive the condition.
- `partition` appears only on `walle.log.lag` and the `walle.log.size`, `walle.log.entries` and
  `walle.log.age` gauges, and `table` only on `walle.schema.registrations`.
- Every process with the `reader` or `worker` role runs a log janitor, and every janitor reports
  the same `walle.log.size`, `walle.log.entries`, `walle.log.age`, `walle.backlog.*` and
  `walle.log.orphans` gauges, read from the system DB: aggregate them across instances with
  `max`, never `sum`. The trim, vacuum, floor and forget counters count what each instance did,
  so those are summed.

### Traces

With `traces.sample_ratio` above 0 (and `otlp` set), that fraction of source batches is traced.
A sampled batch is the root span `walle.source.batch` (`source`, `events`), with `log.append`
(`partition`, `changes`) as a child. Each change of the batch carries the batch's W3C
`traceparent` through the log, and the worker continues it: one sink call is a `walle.deliver`
span (`pipeline`, `changes`) whose parent is the first traced change of the call and which links
the other traces it carries. The webhook sink forwards the `traceparent` header to the receiver;
the Kafka sink sets it as a record header. Unsampled batches cost one check each.

### Admin listener and Prometheus

walle serves an internal admin listener on `admin.listen` (default `0.0.0.0:9464`, on unless
`admin.enabled: false`). Only the long-running process binds it; operator commands never do. Two
walle processes on one host need distinct ports. Keep the admin port internal: it is not
authenticated. The authenticated listener is the [management API](#management-api).

```yaml
admin:
  enabled: true                 # default
  listen: 0.0.0.0:9464          # default
telemetry:
  prometheus: true              # adds GET /metrics; needs admin.enabled
```

| Route | Answer |
| --- | --- |
| `GET /livez` | `200` with `ok` while the process runs |
| `GET /readyz` | `200` when every reader and worker is ready, `503` before that and once shutdown begins; the JSON body lists the components |
| `GET /metrics` | Prometheus text (format 0.0.4); `404` unless `telemetry.prometheus: true` |

`/readyz` is also `503` while the process is starting, before every reader and worker has
registered (`"starting": true`). A reader is ready while its replication slot exists with a
consistent point and is streaming; a worker once every partition's committed offset is readable.

```json
{"ready":false,"starting":false,"shutting_down":false,"components":[{"name":"reader:main","ready":true},{"name":"worker:orders","ready":false}]}
```

```yaml
# prometheus.yml
scrape_configs:
  - job_name: walle
    static_configs:
      - targets: ["walle-host:9464"]
```

Example queries:

```promql
sum by (pipeline) (rate(walle_deliveries_total{outcome="ok"}[1m]))
histogram_quantile(0.99, sum by (le, pipeline) (rate(walle_delivery_latency_seconds_bucket[5m])))
max by (source) (walle_source_slot_lag_bytes)
sum by (pipeline) (walle_log_lag)
```

## Tuning

These knobs trade latency against load. All are optional; a config without them uses the
defaults, which are the best values measured with `walle-bench` (16 partitions, 50k changes/s in
1000-row transactions, 8 writers; see `HANDOFF.md`, Bench v2). Measured on a laptop with Postgres in
Docker: absolute numbers will differ on your hardware, so treat the effects as directions and try
your own load with `walle-bench`.

- `sources[].batch_max_fill` (default `50ms`, range `1ms` to `10s`): the longest a partially filled
  etl batch waits for more changes before it is appended to the log. At low load it is added to
  every change's latency; at high load batches fill first and it does not matter. Measured: 10,
  20 and 50 ms gave the same throughput; 10 and 20 ms had a lower p50 (43-54 vs 62 ms) but not a lower
  p99 beyond the run-to-run spread, and 50 ms had the lowest median p99. At 5 ms the reader could
  not keep up with 50k changes/s in an early measurement (before the pipelined emit; not re-run since).
- `sources[].max_in_flight_batches` (default `1`, range `1` to `16`): how many batches the reader
  may have appending to the log at once. The reader dispatches a batch's append and goes on reading
  while it runs; appends to one partition still run one at a time, in order. The slot only advances
  past a batch once it and every earlier batch are durable, so at most this many batches are read
  but not yet acknowledged. After a failed append, no append that has not started yet runs
  (appends already running on other partitions may still commit, so each partition holds a prefix
  of the batches in dispatch order); the reader waits for those in flight and replays from its
  last acknowledged position. `1` makes each batch durable before the next one is dispatched.
  Measured: 1 and 2 were within each other's spread, 4 was worse in the tail. 1 (the default)
  favours tail latency under steady load; for bursty or unpaced input 4 drained faster in one
  measurement (~93k vs ~63k rows/s into the log) at the cost of tail latency on paced load. Values
  above 1 also delay acknowledgements (see Known limitations).
- `system_db_pool.reader` and `system_db_pool.worker` (1 to 1024; defaults `log.partitions + 4`
  and `log.partitions + 8`): connections per walle process to the system DB. Readers use theirs
  for appends and schema registration; workers use theirs for reads, commits, parking, schema
  lookups and the gauge sampler. Pools connect lazily, so a process running one role opens no
  connections for the other. Too small a pool serialises appends or worker ticks; every walle
  process counts against the system DB's `max_connections`. A process also opens connections
  outside these two pools: a `LISTEN` connection and a notifier connection per log (the notifier
  connects even in a worker-only process), plus a transient migration connection at startup and,
  in a process without the API, one heartbeat connection (the API's pool serves it otherwise). A
  process running workers also holds a `LISTEN walle_control` connection and one more for reading
  the pipeline controls. A process running the API adds its own pool, `system_db_pool.api`
  (1 to 1024; default `log.partitions + 4`), and its own log's `LISTEN` and notifier connections
  (plus one more transient migration connection at startup). Add about 5 per process, and the API
  pool plus 2 where the API runs, when sizing `max_connections`. Measured at 16 partitions: in one window 10 and 10
  was slower than 20 and 24 (median p99 241 vs 139 ms), while an earlier measurement (Bench v2) found the pool sizes indistinguishable; 32 and 40 was not faster.

`walle-bench` takes `--fill-ms`, `--in-flight`, `--reader-pool` and `--worker-pool` to try values.

## Known limitations (spike)

- **`discard: block` stops every source.** Partitions are shared, so a pipeline over a `block` limit
  holds every reader and backfill, not only its own source's, and their WAL is retained on each
  source until it is fixed. Per-source log namespaces would let it stop one source; that is a
  log-layout change that is not built (see HANDOFF).
- **A backlog counts every source's entries**, and a discard counts them before the pipeline's
  filters, so a limit and a `skipped` range overstate what the pipeline would have delivered.
- **Retention waits for the slowest group.** `keep` trims only the leading run of batches older
  than it, so one young batch early in a partition holds back the older ones behind it. A paused
  pipeline, and an orphan until `log.orphan_grace` passes, hold retention; an orphan never blocks,
  so under `block` the log grows past the limits until it is forgotten.
- **`walle.log_discards` is never pruned.** Under sustained `discard: old` it grows by about one
  row per partition per janitor tick (the `floor_raised` ranges) plus the workers' `skipped`
  rows, and a pipeline's `discarded` total in the status is summed from its `skipped` rows on
  every read.
- **Retention costs WAL**: about 15 to 19 % more than the appends alone on the system DB in a
  measurement. It matters most when the system DB shares a cluster with a source.
- **The 2 % telemetry gate and the retention benchmark are inconclusive** on a loaded host (HANDOFF
  has the numbers); a quiet machine or CI runner is needed to settle them.
- **Exported traces are not masked.** Every log line walle writes is masked (an interpolated
  `${NAME}` value, or a literal `api.session.key`, shows as its reference), but spans leave over
  OTLP without passing through that writer. The span fields walle sets (`pipeline`, `changes`,
  `source`, `events`, `partition`, and the API's `http.*`, `url.path` without its query,
  `request_id`) hold no error text. A `tracing` event logged inside a span, though, is exported
  as a span event with its fields, and walle's own crates log sink and source errors that way
  (`error = %e` inside `walle.deliver`, `walle.source.batch`, `http.request`). Those texts can
  quote an interpolated value that the log line would have masked. Send traces only to a
  collector you trust with that, or keep `telemetry.traces.sample_ratio` at 0.
- **Run walle under a restart policy** (systemd, Kubernetes, ...). A fatal sink error no longer
  stops the process: the change is parked as dead (see `on_failure`). walle still exits non-zero
  on log or fencing errors rather than limping on, and etl's retry budget for a failing table
  does not reset within a process.
- **DDL on a published table.** At every start the reader decodes each table with the union of
  its current columns and every schema version that changes still unacknowledged on the slot
  were written with, so changes from before a `DROP COLUMN` or `RENAME COLUMN` keep their old
  columns. When the slot has nothing pending (its `confirmed_flush_lsn` has reached the current
  WAL position) the union is the current columns alone. "Pending" counts any WAL after the
  slot's confirmed position, including the DDL's own, so DDL run while walle is stopped always
  leaves something pending.
  - Adding or renaming a column while walle runs restarts the reader inside the process (a few
    seconds of added latency); a second such restart within 60 s exits walle instead, for its
    restart policy. Nothing is lost when one DDL statement separates the pending changes from the
    current catalog; several can stop the reader (next item).
  - **Several DDL statements on one table inside one unacknowledged window can stop the reader
    permanently.** The union knows only the column sets the reader has decoded (registered) and
    the current catalog. When pending changes carry a column name in neither, the reader stops
    with an error naming the unknown columns. Examples: a column added, written to and dropped
    again before the reader decodes those writes; a rename chain `a` → `b` → `c` with writes in
    between; the swap `ADD a_new; RENAME a TO a_old; RENAME a_new TO a; DROP a_old`. Neither a
    restart nor `walle schemas forget` helps. The only remedy is to drop the replication slot
    named in the error and start over, which loses the changes still in the slot. To avoid it,
    run multi-statement DDL with walle caught up and writes to the table stopped, or let the
    reader catch up between statements. (A schema change and its revert, A → B → A, is handled:
    the registry records the latest sighting of each column set.)
  - After a column's type changes, its values decode as `text` (pre-change and new ones alike)
    for as long as a schema version with the old type can still replay at a reader start; the
    first start after that uses the new type again. Changing a type while walle runs does not
    restart the reader: values decode with the type seeded at its start until the next start.
  - A type change and its revert (e.g. `int4` → `int8` → `int4`) while older changes are still
    pending can crash-loop the reader: the version seen while the column was `int8` is
    registered as `text` by the fallback, which records no type, so the reader seeds the column
    as `int4` again and pending values written as `int8` that overflow `int4` fail to decode at
    every start. The remedy is again to drop the slot and start over.
  - A column dropped and re-added under the same name is refused at a reader start while
    anything is pending: the reader stops with an error naming the table and column. Make such
    DDL with the procedure under [Forgetting a table's schema
    history](#forgetting-a-tables-schema-history). Done while walle runs (also a rename swap
    inside one transaction) it is **not detected**: etl matches columns by name, so values decode
    in the column order seeded at the reader's start, possibly into the wrong columns, until the
    next start. etl logs the WARN "relation message does not match the stored table schema" when
    that happens; watch for it.
- **Backfills** (see [Backfills](#backfills)):
  - *Primary key required.* A table without one cannot be backfilled; its backfill fails.
  - *`read` is a state, not an event.* A backfilled row has `op: read` and `origin.kind:
    backfill`: the row as the chunk's snapshot saw it, with no `before` and no `txn`. It may
    repeat a state the stream already delivered, so a sink should upsert it rather than treat
    it as an insert.
  - *Duplicates after a redo.* Delivery is at-least-once: when a chunk is redone (the reader
    restarted, the chunk was abandoned or its append failed) its rows are sent again from the
    last durable cursor, carrying the same state or a newer one.
  - *Unchanged TOAST values.* As for streaming, an update that leaves a TOASTed column unchanged
    carries NULL for it (and leaves it out of `changed`). A sink that replaces whole rows
    overwrites the value a backfill copied; merge by `changed` instead.
  - *An evicted key gets only what the stream carries.* A row whose key changed in the stream
    while its chunk waited is dropped from the chunk (`evicted`); the backfill does not read it
    again. Under the default replica identity, an update that leaves a TOASTed column unchanged
    carries NULL for it, so if such an update evicted the key, the sink never receives that
    column's value from the backfill (only from a later update that changes it). Use `REPLICA
    IDENTITY FULL` on such tables, or start another backfill of the affected keys.
  - *Idle sources.* A chunk waits until the stream has passed its snapshot; on a source without
    traffic only a keepalive moves that, which comes after some WAL activity (walle's own log
    writes count when the system DB shares the cluster: about 0.2 s per chunk in the tests). On
    a cluster with no WAL at all, a chunk waits for the next write or keepalive.
  - *Long-running transactions stall backfills.* A transaction that was already running when
    the reader's backfills became active makes every chunk whose snapshot it is still in abandon
    itself (`walle.backfill.chunks{outcome="abandoned",reason="history_gap"}`) and retry, with a
    backoff doubling to 30 s, until it ends. Transaction ids are cluster-wide, so this includes
    transactions in other databases of the source's cluster (and walle's own, normally short,
    when the system DB shares it). The same holds for prepared (two-phase) transactions and for
    sessions left idle in a transaction that holds an xid, anywhere in the cluster: until they are
    committed, rolled back or ended, chunks keep abandoning. Watch
    `walle.backfill.chunks{outcome="abandoned",reason="history_gap"}` growing while
    `walle.backfill.rows` stands still, and look for them in `pg_prepared_xacts` and in
    `pg_stat_activity` (`state = 'idle in transaction'`, `backend_xid` set).
  - *Only the source's reader copies.* Backfills run in the process that has the `reader` role
    for their source; `walle backfill start` only records the request. Without a running reader
    a backfill stays pending.
  - *Upgrade workers first.* Workers older than backfills cannot decode the `op: read` rows a
    backfill writes into the log. When readers and workers run as separate processes, upgrade
    every worker before any reader, or at least before starting a backfill or enabling
    `initial_snapshot`.
  - *Tables without a primary key are skipped by the initial snapshot.* They cannot be backfilled
    (see above), so `initial_snapshot: true` creates no backfill for them and the reader logs a
    warning naming them.
  - *Initial snapshot twice.* `initial_snapshot: true` on a source and on one of its pipelines
    copies every table twice to that pipeline (two backfills).
  - *The initial snapshot is taken once, even if empty.* Starting with the flag while the
    publication holds no table records the flag as done: tables published later are not copied.
    Use `walle backfill start` for them.
- **Adding a table to the publication needs a restart.** Changes to a table added while walle runs
  are lost until walle restarts; restart walle before writing to the new table.
- **TRUNCATE is not ordered with row changes on other partitions.** Order holds per primary key;
  a TRUNCATE has no key, lands in one partition for its table, and may arrive before or after
  earlier row changes of that table that live in other partitions.
- **A primary-key-changing UPDATE loses the old key.** The change carries the new key only (the old
  row is in `before` only under `REPLICA IDENTITY FULL`) and is ordered with the new key's changes,
  so a receiver keyed on the primary key does not see the old key go away.
- **Filtering and routing.** See "Filtering and routing" above.
  - Table names containing a `.` cannot be matched by `tables` globs (the `.` separates schema
    and table).
  - Expressions are not type-checked at startup (a wrong result type or a missing column is found
    when a change reaches it, and goes through `on_transform_error`).
  - A misspelled name in a column rule's `exclude` delivers the column it was meant to hide.
  - A route that depends on row values can send one key's changes to different targets, and their
    order across targets is not kept.
  - A webhook batch that routes to several paths is posted as several requests; if one fails, the
    batch is retried and the requests before it can be delivered again.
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
- **Upgrading across the log's fencing change needs every walle process that writes to the
  system DB stopped first.** Older binaries fence appends with a row lock that newer ones no
  longer take, so a failover between an old and a new binary could let a stale append commit
  after the new epoch was recorded. Stop all of them, then start the new version.
- **Wakeups across processes are best effort.** An append's wakeup `NOTIFY` is sent after its
  commit, by a separate connection, and coalesces several partitions into one payload
  (`"3,7,12"`). The batch is already durable at that point, but a `NOTIFY` can be lost: if walle
  crashes between the commit and the `NOTIFY`, if the append is cancelled after its commit, on a
  clean shutdown with notifications still queued, or if that connection fails. Workers in other
  processes then see the batch at their next fallback poll, up to 1 s later. Workers of older
  binaries understand only single-partition payloads and fall back to that poll for lists, so
  mixed versions work but wake more slowly.
- **`max_in_flight_batches` above 1 delays acknowledgements.** The slot advances only past a
  batch once it and every earlier batch are durable, so with N in flight up to N batches are
  read but not yet acknowledged, and the slot's confirmed position (and `walle.source.slot.lag`)
  trails further behind the stream. After a crash or a failed append those batches are re-read
  from the slot and replayed (the log drops the ones it already holds). The default `1` has no
  such staleness.
- **Kafka sink.** See "Kafka sink" below.
  - `exactly_once` is Kafka only, and sink outages block a partition instead of being parked per
    key (see "Exactly once" below).
  - A later change of a key whose earlier change failed can reach Kafka twice (record-level
    errors, or a fatal idempotent-producer state): once before and once after the earlier one's
    redelivery. Consumers drop duplicates by `walle-idempotency-key`.
  - No AWS MSK IAM and no GSSAPI (Kerberos) authentication.
  - A change whose rendered topic name breaks Kafka's rule goes to the dead-letter queue.
  - Values are JSON only (no Avro, Protobuf or schema registry), and keys are walle's opaque
    binary encoding.
- **NATS sink.** See [NATS sink](#nats-sink).
  - *walle never creates a stream.* Create it first (compose does, with the `nats` CLI). Until a
    stream binds the subject, publishes fail as retryable and are parked.
  - *Under `exactly_once`, losing the marker to stream retention* (`max_age`, `max_msgs`,
    `max_bytes` with `discard: old`, or a purge) makes the next open report no commit, and the
    changes of at most one batch can be stored twice.
  - *A publish permission violation is retryable*, not fatal: the server's reply cannot be tied to
    one change, so walle retries the batch and logs the server's error.
  - *A hot key costs round trips:* one key's changes in a batch are published one at a time.
  - *`at_most_once` can still reorder.* A publish whose ack timed out may be sent by the client
    after a reconnect and land behind a later change of its key.
  - *No core-NATS fire-and-forget mode*, no `ws://` or `wss://` servers, and no escaping of
    illegal names in subjects (a CEL `route.subject` can encode them).
- **Management API.** See [Management API](#management-api).
  - *The config is per instance.* Each process serves the API from its own YAML: tokens, roles
    and limits can differ between instances, and nothing reconciles them. `GET /api/v1/instances`
    shows each instance's config digest and whether it matches, so drift is visible, not
    prevented. Config changes need a restart (no config CRUD yet).
  - *Rate limits and tail limits are per process*, so N instances allow N times the rate and N
    times `max_streams`.
  - *No tail resume.* A live tail starts at the log's end and ignores `Last-Event-ID`; a client that
    reconnects misses what was written meanwhile, and `dropped` in `event: lagged` is an upper
    bound, not an exact count.
  - *Pause needs every worker upgraded.* Workers older than the API ignore pauses and keep
    delivering; upgrade all of them before relying on pause.
  - *A long pause grows the system DB without a bound*; nothing limits the log (see [What a long
    pause costs](#pausing-a-pipeline)).
- **Web UI and OIDC sign-in.** See [Web UI](#web-ui) and [OIDC sign-in](#oidc-sign-in).
  - *No back-channel logout.* Signing out at the identity provider does not end walle's session;
    it ends at the idle timeout (1 h), the maximum age (12 h) or on sign-out in walle.
  - *No refresh tokens.* A session is never extended past `api.session.max_age`, and walle does
    not ask the provider again whether the user is still allowed: a group change at the provider
    applies at the next sign-in.
  - *Root only.* The UI must be served at the root of a host, not under a sub-path.
  - *One session key, no key ring.* Changing `api.session.key` signs everyone out, and every
    instance behind one URL must share the key.
  - *A replayed sign-in flow cookie is stopped only by the provider's single-use authorization
    code.* walle keeps no memory of used flows.
  - *The ID token sits in the session row* (`walle.sessions`, for the logout hint) *and in the
    provider's logout URL* as `id_token_hint`, which can reach the provider's access logs. Treat
    the system DB and those logs as holding session-grade secrets.
  - *`playwright install chromium` under bun is unverified in CI.* It failed on the development
    machine (bun 1.3.10); the `ui-e2e` job runs bun 1.4.5 and had not run on a runner when this was
    written. The fallback is a Chromium from the runner's package manager, named by
    `WALLE_E2E_CHROMIUM`.

## Filtering and routing

Per pipeline, optional fields below `sink` choose which changes of the source reach the sink, what
they look like and where they go. With none set, the pipeline passes every change as is, at no
added cost. The worker applies them after reading the log, so the log and the source are
untouched and a changed config applies to the same history (see "Config changes").

```yaml
pipelines:
  - id: orders-to-kafka
    source: main
    tables:
      include: [public.orders, "sales.*"]     # schema-qualified globs; omitted: every table
      exclude: ["public.*_audit"]             # exclude wins over include
    ops: [insert, update, delete, read]       # omitted: all six
    filter: "op == 'delete' || after.status != 'draft'"
    columns:                                  # the first rule whose tables match a change applies
      - tables: [public.orders]
        exclude: [internal_note]              # or include: [...], not both
        rename: { customer_email: email }
    route:                                    # fields are what the sink declares
      topic: "'cdc.' + schema + '.' + table"
      headers: "{'tenant': string(after.tenant_id)}"
    on_transform_error: dead                  # dead (default) | skip
    sink: { kind: kafka, config: { brokers: "localhost:9092", topic: "cdc.{table}" } }
```

Order of evaluation per change: `tables`, `ops`, `filter`, `route`, `columns`. `filter` and
`route` see the change as read from the source (every column, source names); `columns` shapes only
what the sink receives. Filtering decisions are made per change, so an expression runs once for
every change that reaches it.

### Tables and ops

- `tables.include` / `tables.exclude`: globs of the form `schema.table`. `*` matches any run of
  characters except `.`, `?` one character except `.`; a pattern needs exactly one `.` (`users`
  or `a.b.c` is a startup error). Matching is case-sensitive on the stored names (unquoted
  Postgres names are lowercase). `exclude` wins. Omitted `include` means every table.
- `ops`: any of `insert`, `update`, `delete`, `truncate`, `message`, `read` (`read` is a
  backfill's row). Omitted means all.
- An empty `ops: []`, `tables.include: []`, a column rule with `tables: []` or `include: []` is a
  startup error (it would match nothing; omit the field instead). To pause a pipeline, use
  `filter: "false"`.

### `filter` and `route` (CEL)

Expressions are [CEL](https://cel.dev). `filter` must return `true` for the change to pass. Standard
functions plus the strings, math, lists, sets, encoders and bindings extensions are available.
Variables:

| name | type | value |
|---|---|---|
| `op` | string | `insert`, `update`, `delete`, `truncate`, `message`, `read` |
| `source`, `schema`, `table` | string | `schema` is the namespace (CEL reserves the word `namespace`) |
| `key` | map | primary-key column name to value |
| `before`, `after` | map or null | column name to value; `null` when the change carries no such row (`before` needs `REPLICA IDENTITY FULL`) |
| `changed` | list of string or null | names of the columns an update changed |
| `schema_version` | int | |
| `txn` | map or null | `id` int, `commit_time` timestamp, `seq` int, `last` bool |
| `origin` | map | `kind` (`stream` or `backfill`) and, for backfills, `backfill_id` |

A change whose schema is unknown (`schema_version` 0) has positional column names `"1"`, `"2"`, ...
as in the webhook payload.

Value mapping from Postgres types: null to null, bool to bool, integers to int, floats to double,
`numeric` to string (use `double(after.price)`), text and `uuid` (hyphenated lowercase) to string,
`bytea` to bytes, `json`/`jsonb` to the matching CEL map, list, int, double, string, bool or null,
`timestamp`/`timestamptz` to timestamp (UTC), `date` to timestamp at 00:00 UTC, `time` to duration
since midnight, `timetz` to string `HH:MM:SS.ffffff+hh:mm`, arrays to lists. `infinity` and
`-infinity`, and dates or timestamps outside the range walle can represent, read as the strings
`"infinity"` and `"-infinity"`, so a timestamp comparison on them fails (see "Errors") instead of
quietly passing.

**Checking.** At startup walle checks that an expression parses, that every variable it reads is
one of the names above (or bound by a macro) and that every function exists. It does not
type-check: a `filter` that returns something other than a bool, a route field of the wrong type,
or `after.missing_column` on a row without it is found only when it runs, on a change, and goes
through `on_transform_error`. Try an expression on real data before relying on it.

Null rows are the usual trap. `after.x` fails on a null row: deletes and truncates have no
`after`, and `before` is null unless the table has `REPLICA IDENTITY FULL`. With the defaults
(`on_transform_error: dead`, `exhausted: block`) a filter such as `after.status == 'active'` parks
every delete dead and blocks its key. Guard it: `op == 'delete' || after.status == 'active'`, or
`after != null && after.status == 'active'`. Likewise `changed` is null for most Postgres changes
(it is set only when an update has unchanged TOAST columns), so write
`changed != null && 'x' in changed`; an unchanged TOAST column reads as null in `after`.

`before`, `after` and `changed` are converted only when an expression reads them.

### `columns`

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

### `route`

`route` maps field names to CEL expressions that run per change; the fields are what the sink
declares, and an undeclared field is a startup error that lists the declared ones. An expression
that returns `null` leaves its field unset (the sink's default applies).

| sink | field | type | effect |
|---|---|---|---|
| `kafka` | `topic` | string | replaces the `topic` template for this record; an illegal name is a fatal delivery error |
| `kafka` | `headers` | map of string to string | added to the record; a name starting with `walle-` or equal to `traceparent` is rejected |
| `webhook` | `path` | string starting with `/` | appended to the configured URL's path; must not contain `?`, `#`, `\`, or `.`/`..` segments (also percent-encoded) and must stay under the base path, else a fatal delivery error |
| `webhook` | `headers` | map of string to string | merged over the configured headers (a route header replaces a configured one of the same name); `idempotency-key`, `traceparent` and `content-type` are rejected |
| `stdout` | none | | |

The Kafka record key stays walle's group key, and the webhook always POSTs; neither can be routed.
A webhook batch whose changes route differently is split into consecutive runs of equal route,
posted in order. A failed run fails the whole batch (the sink takes a batch all or nothing), so
earlier runs of that batch may be delivered again on retry.

**Ordering.** walle hands one key's changes to the sink in log order. If a route depends on row
values, one key's changes can go to different topics or paths (an update that moves a row from
status `a` to status `b`), and no consumer can see an order across them. walle logs a WARN at
startup for each pipeline whose route reads any variable other than `source`, `schema`, `table`
and `key` (so `op`, `origin`, `txn`, `schema_version`, `before`, `after` and `changed` all count:
an insert and a delete of one key can route differently). Only a route built from `source`,
`schema`, `table` and `key` keeps one key on one target.

### Errors

A filter or route expression that errors, a non-bool filter result, a bad route value, or a
column rule that cannot be applied is a transform error for that change. It is counted in
`walle.transform.errors`, logged as a WARN (at most one per minute per partition, with the number
suppressed) and handled by `on_transform_error`:

- `dead` (default): the change is parked dead with `last_error` `<stage>: <message>`, so
  `walle dlq list` shows it and later changes of its key follow `on_failure.exhausted`. Under
  `at_most_once`, which does not park, it leaves a `transform_failed` tombstone instead.
- `skip`: the change is committed past, with a `transform_skipped` tombstone.

An expression's error names its kind and the types involved, never a value, key or the
expression (`route: topic: cel: unsupported operator add (string, int)`).

Under `at_most_once`, the tombstones of transform errors are written before the batch commits, so
a crash re-writes one rather than losing it.

### Config changes

Parked changes keep the change as read. When a parked change is retried, the current transform runs
again: one the new config filters out is removed from the parked store (counted in `walle.filtered`),
one that now fails is handled by `on_transform_error`. Changes already delivered are not revisited.
Changes of the same pipeline already in the log are filtered by the new config from the next read.

### Cost

Measured with `crates/transform/examples/bench.rs`, release build, Apple M2 Pro, 10-column insert,
each figure includes about 0.5 µs of the benchmark's own clone of the change:

| configuration | per change |
|---|---|
| none (identity) | 0.50 µs |
| `tables` / `ops` only | 0.55 µs |
| `columns` exclude and rename | 0.76 µs |
| `route.topic` | 1.1 µs |
| `filter` on `op` and `after.status` | 1.7 µs |
| `filter` with `endsWith` and an age check | 2.2 µs |
| all of them | 3.4 µs |

## Webhook sink

Each delivered batch is one `POST` with a JSON body (payload v1):

```json
{"version": 1,
 "changes": [{"idempotency_key": "3be738d67db0037a66d822c3ef322f4e", "source_id": "main",
              "namespace": "public", "table": "users", "op": "update", "schema_version": 2,
              "key": {"id": {"t": "int", "v": 1}}, "before": null,
              "after": {"id": {"t": "int", "v": 1}, "name": {"t": "text", "v": "new"}},
              "changed": ["name"], "position": "...", "txn": {"...": "..."},
              "origin": {"kind": "stream"}, "message": null}]}
```

Each element is one change. `idempotency_key` is 32 lowercase hex characters that are identical on
every redelivery of that change, so receivers can drop duplicates (delivery is at-least-once). The
`idempotency-key` header identifies the whole batch the same way.

`op` is one of `insert`, `update`, `delete`, `truncate`, `message` or `read`. `read` is a row's
current state read by a backfill, not a change made at that moment (`origin.kind` is `backfill`,
with the `backfill_id` and, when the backfill is limited to some pipelines, `pipelines`).

Rows (`key`, `before`, `after`) are objects keyed by column name, in column order, whose values
are tagged `{"t", "v"}` values. `key` holds the primary-key columns in key order. `changed` lists
the names of the columns an update changed, or is `null` when the source does not know. Names come
from the table's schema at `schema_version`, as recorded by the reader (see `walle schemas`). A
change written before schemas were recorded (`schema_version` 0) is still delivered, with
positional names `"1"`, `"2"`, ... and a warning logged once per table.

The stdout sink prints one such change object per line (without the `version`/`changes` wrapper).

## Kafka sink

`kind: kafka` produces one Kafka record per change, through librdkafka (the binary's default
`kafka` feature):

```yaml
pipelines:
  - id: users-to-kafka
    source: main
    sink:
      kind: kafka
      config:
        brokers: "kafka-1:9092,kafka-2:9092"
        topic: "cdc.{source}.{namespace}.{table}"
        security:
          sasl: { mechanism: scram_sha_512, username: walle, password: "${KAFKA_PASSWORD}" }
```

`delivery` is `at_least_once` (default), `at_most_once` or `exactly_once` (transactional produce;
consumers must read with `isolation.level=read_committed`, see [Exactly once](#exactly-once)).
Under the first two, outcomes are per change: one failed record does not fail the rest of the
batch.

### Records

- **Value**: the change object (JSON), the same object the stdout sink prints and the webhook
  sink sends as an element of `changes` (see "Webhook sink" below). A delete is an ordinary record
  with `op: delete`, not a null-value tombstone.
- **Key**: the change's walle group key: source, namespace, table and primary key in walle's
  canonical, versioned binary encoding. Treat it as opaque bytes. Equal walle keys give equal
  Kafka keys, so every change of a row lands in one Kafka partition. The default partitioner
  `murmur2_random` is the Java client's, so other producers keyed by the same bytes pick the same
  partition.
- **Headers** on every record:

| header | value |
|---|---|
| `walle-idempotency-key` | 32 lowercase hex characters, the change's `idempotency_key`; identical on every redelivery |
| `walle-schema-version` | the change's `schema_version`, in decimal |
| `walle-op` | the change's `op` (`insert`, `update`, `delete`, `truncate`, `message`, `read`) |
| `walle-origin` | `stream` or `backfill` |
| `walle-backfill-id` | the backfill's id; only on backfill rows |
| `walle-source` | the source id |
| `walle-payload-version` | `1`; the version of the value's shape |
| `traceparent` | W3C trace context; only when the delivery is traced (see "Traces") |

### Topics

`topic` is a template. `{source}`, `{namespace}` and `{table}` are replaced by the change's
source id, schema and table; `{{` and `}}` are literal braces. A template without placeholders is
one static topic. An unknown placeholder or an unbalanced brace stops walle at startup.

A topic name must be 1 to 249 characters from `[A-Za-z0-9._-]`, and not `.` or `..` (Kafka's
rule). A static topic that breaks the rule stops walle at startup. A change whose rendered
topic breaks it (say, a table name with a space) fails as fatal: it goes to the dead-letter queue
with an error naming the topic, and other changes keep flowing. walle does not create topics: the
cluster's `auto.create.topics.enable` or the operator does. Until a topic exists, its changes fail
as retryable and are parked.

### Config

| field | values | default | librdkafka property |
|---|---|---|---|
| `brokers` | `"h1:9092,h2:9092"` or a list of strings; not empty | required | `bootstrap.servers` |
| `topic` | template (see above) | required | |
| `client_id` | string | `walle` | `client.id` |
| `acks` | `all` or `leader` | `all` | `acks` (`all` / `1`), `enable.idempotence` |
| `compression` | `none`, `gzip`, `snappy`, `lz4`, `zstd` | `lz4` | `compression.codec` |
| `compression_level` | gzip 0-9, lz4 0-12, zstd 1-22; not allowed with `none` or `snappy` | the codec's default | `compression.level` |
| `linger_ms` | 0-900000 | `5` | `linger.ms` |
| `batch_size` | bytes, 1-2147483647 | `1000000` | `batch.size` |
| `batch_num_messages` | 1-1000000 | `10000` | `batch.num.messages` |
| `message_timeout_ms` | 1-2147483647; greater than `linger_ms` | `30000` | `message.timeout.ms` |
| `request_timeout_ms` | 1-900000 | `30000` | `request.timeout.ms` |
| `message_max_bytes` | 1000-1000000000; keep it at or below the topic's `max.message.bytes` (see [Ordering and failures](#ordering-and-failures)) | `1000000` | `message.max.bytes` |
| `max_in_flight` | 1-5 with `acks: all`; always 1 with `leader` | `5` | `max.in.flight.requests.per.connection` |
| `queue_max_messages` | 1-2147483647 | `100000` | `queue.buffering.max.messages` |
| `queue_max_kbytes` | 1-2147483647; must hold one `message_max_bytes` record | `1048576` | `queue.buffering.max.kbytes` |
| `partitioner` | `murmur2_random`, `murmur2`, `consistent_random`, `consistent`, `fnv1a_random`, `fnv1a` | `murmur2_random` | `partitioner` |
| `security.protocol` | `plaintext`, `ssl`, `sasl_plaintext`, `sasl_ssl` | `plaintext`; without an explicit `protocol`, `sasl_ssl` whenever `sasl` is set (with or without `tls`), `ssl` when only `tls` is set | `security.protocol` |
| `security.sasl` | `{ mechanism: plain \| scram_sha_256 \| scram_sha_512, username, password }` | none | `sasl.mechanism`, `sasl.username`, `sasl.password` |
| `security.tls` | `{ ca_file, cert_file, key_file, key_password, verify_hostname }`, all optional; `verify_hostname` defaults to `true` | none | `ssl.ca.location` (`probe`, the system's CA store, without `ca_file`), `ssl.certificate.location`, `ssl.key.location`, `ssl.key.password`, `ssl.endpoint.identification.algorithm` (`https` / `none`) |
| `transactions` | only with `delivery: exactly_once`; see [Exactly once](#exactly-once) | defaults below | `transactional.id`, `transaction.timeout.ms` |
| `properties` | map of librdkafka property to string, applied last | `{}` | as given |

- `acks: all` turns on the idempotent producer: retries inside librdkafka neither duplicate nor
  reorder records of a partition. `acks: leader` turns it off and sends one request at a time per
  connection, so retries cannot reorder a partition either; a leader failover can lose
  acknowledged records. There is no `acks: none`: use `delivery: at_most_once` for that trade.
- `message_timeout_ms` is how long a record may wait for the cluster before it fails (retryable):
  then walle parks it and retries it under `on_failure`. librdkafka's own default of 5 minutes
  would hold a partition that long in an outage.
- `properties` cannot set what walle owns: a key that a typed field sets (listed above, plus the
  aliases `metadata.broker.list`, `queue.buffering.max.ms`, `delivery.timeout.ms`,
  `max.in.flight`, `compression.type`, `request.required.acks`), `transactional.id`,
  `transaction.timeout.ms`, `isolation.level`, `queuing.strategy` (`lifo` would reorder a key's records), any `sasl.*` key, any `ssl.*` key
  when `security.tls` is set, and any other key walle sets for this config (such as
  `ssl.ca.location` and `ssl.endpoint.identification.algorithm` with protocol `ssl` and no `tls`
  block). Each of these is also owned in its `topic.` form (`topic.partitioner`, `topic.acks`),
  which librdkafka applies to the topic config as the bare key. Such a key is rejected with
  `property "<key>" is set by walle; use the typed field <field>`; for a key no typed field sets
  (`transactional.id`, `isolation.level`, `queuing.strategy`) the message ends `; it cannot be overridden` instead.
- `security.sasl` with protocol `plaintext` or `ssl`, `security.tls` with `plaintext` or
  `sasl_plaintext`, and a `sasl_*` protocol without `security.sasl` are rejected. `cert_file` and
  `key_file` go together.
- Put secrets in the environment: `password: "${KAFKA_PASSWORD}"`. `password` and `key_password`
  never appear in logs or errors.
- Config errors name the field and stop walle at startup, before it connects to anything.
- librdkafka's logs go to walle's log under the target `walle_sink_kafka::librdkafka`.

### Ordering and failures

This section describes `at_least_once` and `at_most_once`; for `exactly_once` see
[Exactly once](#exactly-once).

Within one sink call, walle hands every change to the producer in log order and then waits for
all of their delivery reports. Records of one key share a partition, and the idempotent producer
keeps a partition's order. After the first failed change of a key, every later change of that key
in the call is reported failed (retryable) too, even if Kafka took it. So a key's changes are
parked and redelivered in order, starting from the first failed one.

- Errors that cannot succeed on retry are fatal and go straight to the dead-letter queue: record
  too large (`message_max_bytes`), invalid topic, topic or cluster authorization failed, policy
  violation and other invalid-record errors. Everything else (timeouts, brokers down, unknown
  topic or partition, not enough replicas, a full local queue) is retryable.
- Keep `message_max_bytes` at or below the topic's (or broker's) `max.message.bytes`. Otherwise
  the broker rejects a whole produce batch as too large, librdkafka fails every record in it, and
  the other changes in that batch, of other keys too, are dead-parked with it. They can be
  redriven with `walle dlq retry`. A record over `message_max_bytes` is rejected by the client
  alone and never takes other changes with it.
- If the producer reaches a fatal state, walle reports that call's changes retryable and builds a
  new producer before the next call.
- **Duplicates.** Delivery is at-least-once: a record whose acknowledgement was lost is sent again,
  and consumers should drop duplicates by `walle-idempotency-key`. Rarely, a later change of a key
  is already in Kafka when an earlier one failed: with record-level errors, or when the
  idempotent producer fails fatally. The consumer then sees that later record twice, once before
  and once after the earlier one's redelivery. The last record of each key is still the source's
  current state.
- To avoid duplicates altogether use `delivery: exactly_once`.

Not supported yet: AWS MSK IAM authentication, null-value tombstones for log compaction
(`op: delete` records carry the key and the old row instead), other key formats (such as hex),
and Kafka client statistics as metrics (walle's delivery metrics cover the sink's latency and
outcomes).

### Exactly once

With `delivery: exactly_once` every change reaches Kafka in a transaction, and the pipeline's
progress is committed in the same transaction.

**Consumers must read with `isolation.level=read_committed`.** Kafka's default,
`read_uncommitted`, also shows the records of aborted transactions, which look like duplicates.
A `read_committed` consumer sees each change at most once, in log order per key.

**What it guarantees.** Per walle partition (a partition of walle's internal log), walle keeps
the sink's offset *K* (the next log offset the sink has committed), a transaction sequence *S*,
and its own committed offset *W*, with `W <= K`:

1. walle opens a transactional producer for the partition. Its `transactional.id` fences any
   older producer of the same partition, and the transactions it left open are aborted.
2. It asks the sink for *K* and *S*, read from the `walle-offsets` topic (the consumer group
   `{group_prefix}{pipeline}-{partition}`, metadata `walle:2:<seq>:<epoch>`, where *epoch*
   identifies the walle worker that wrote it), and reconciles with *W*. It then commits *W*
   (even when unchanged), which fences any older walle worker of the pipeline in walle's own log.
3. It begins a transaction, produces the batch, and sends *K* := the batch's end and *S* + 1 to
   the offsets topic as the transaction's consumer offsets.
4. It commits the transaction. Records and offsets become visible together, or not at all.
5. Only then does walle commit *W* := *K* in its own log. A crash between 4 and 5 is repaired at
   the next start by `W := K`.

Records are the same as under `at_least_once` (see "Records"), with the same
`walle-idempotency-key` header.

**The `transactions` block** (inside `sink.config`; allowed only with `delivery: exactly_once`):

| field | values | default | meaning |
|---|---|---|---|
| `transactional_id_prefix` | string; not empty | `walle-` | `transactional.id` is `{transactional_id_prefix}{pipeline}-{partition}` |
| `group_prefix` | string; not empty | `walle-` | the offsets' consumer group is `{group_prefix}{pipeline}-{partition}` |
| `offsets_topic` | a valid topic name | `walle-offsets` | where the committed offsets live |
| `create_offsets_topic` | `true` or `false` | `true` | create the offsets topic at start if it is missing (one partition, the broker's default replication); `false` stops walle at start when it is missing |
| `timeout_ms` | 1000-900000 | `60000` | `transaction.timeout.ms`: how long the broker keeps a transaction open |

Rules, all checked at startup: `acks: leader` is rejected (transactions need `acks: all`);
`message_timeout_ms` must not exceed `transactions.timeout_ms`; a `transactions` block with
`at_least_once` or `at_most_once` is rejected; `transaction.timeout.ms`, `isolation.level` and
`transactional.id` cannot be set in `properties`.

`transactional_id_prefix` and `group_prefix` must be unique per deployment among deployments that
share a Kafka cluster. Two walle deployments with the same prefixes and a pipeline of the same id
would fence each other's producers and share offsets.

**Cost.** One transactional producer, with its own connections to the brokers, per walle
partition per `exactly_once` pipeline. Each transaction carries one batch, so throughput depends
on batch size more than at_least_once does.

**Sink outages block the partition.** Under `exactly_once` a failed transaction is never parked
per key: the partition stops and retries until the sink answers, so changes behind it wait.
`on_failure.retry.max_attempts` does not apply. Only rejected changes (too large, invalid topic,
authorization) go to the dead-letter queue (see "Operating the dead-letter queue"); `exhausted`
decides what a rejected change means for its key, as under `at_least_once`. Changes parked for
those reasons are redelivered in exactly-once transactions too.

**Metrics.** `walle.transactions` counts transactions (see "Metrics").

**Sink and walle disagree (`SinkDiverged`).** walle stops the worker with a non-zero exit and
`partition N: sink and walle disagree: ...` when the sink's state and walle's cannot both be
right. It never resolves this silently. Stop every walle instance of the pipeline before
changing anything below. walle's own state lives in its system DB (schema `walle`): its committed
offset *W* per partition in `walle.consumer_offsets` (`grp` is the pipeline id), the pending
parked-change redelivery per partition, if any, in `walle.parked_redelivery`.

```sql
-- W of each partition of pipeline p1
SELECT partition, next_offset FROM walle.consumer_offsets WHERE grp = 'p1' ORDER BY partition;
-- the pending redelivery of each partition: the sink transaction seq that carries the
-- walle.parked ids, and the worker epoch that wrote it
SELECT partition, seq, epoch, ids FROM walle.parked_redelivery WHERE pipeline = 'p1';
```

The sink's state is the group `{group_prefix}{pipeline}-{partition}` on the offsets topic: its
offset is *K*, and its commit metadata `walle:2:<seq>:<epoch>` (or `walle:1:<seq>`, from before
epochs were recorded) holds *S*.

*`the sink has offset {K}, walle has committed {W}: walle is ahead of the sink (a reset consumer
group, another cluster, or deleted offsets); resolve it before restarting`.* At start *K* is below
*W*: the changes between them were acknowledged to the source but may not be in the sink. Decide
which side is right:

- *walle is wrong* (it was reset or restored from an old backup): set walle's committed offset
  for that partition back to *K*. The pipeline then continues from the sink's offset, with no
  duplicates. walle refuses to move its offset back itself (`walle dlq` handles parked changes,
  not offsets), so do it in the system DB:

  ```sql
  UPDATE walle.consumer_offsets SET next_offset = 1042   -- K, from the sink's group
   WHERE grp = 'p1' AND partition = 3;
  ```

- *the sink is wrong* (the offsets topic or its group was deleted, or points at another
  cluster): delete the group. With no offsets, walle starts at *W* with *S* = 0. Two risks:
  any change between the real sink position and *W* that is not in the topic is not sent again
  (a loss), and because *S* restarts at 0, a parked-change redelivery that had already committed
  in Kafka but whose pending record walle still holds is judged not committed and sent again (a
  duplicate). Alternatively, commit the group's offset to *W* yourself, with the commit
  metadata set to exactly `walle:1:<seq>`: walle accepts only its own metadata, so tools that
  write empty metadata (such as `kafka-consumer-groups --reset-offsets`) are rejected with an
  error naming the group ("offsets walle did not write"), and then deleting the group is the only
  way. Pick *seq* against the partition's pending redelivery record, if it has one (record seq
  *r*): `seq = r` treats that redelivery as committed (it is not sent again; a loss if it did not
  commit); any other `seq` treats it as not committed (it is sent again; a duplicate if it did
  commit). With no pending record any `seq` works; the next transaction uses `seq + 1`.

Check the topic first (read it with `read_committed` and compare) before picking.

*`a parked redelivery with seq {r} is pending but the sink is at seq {S}`.* The partition's
pending redelivery record was written by the same worker as the sink's last commit,
yet the sink is past it. walle's own transactions never do that (it settles the record before
any further transaction), so one side was changed by hand or restored. Look for the record's
changes in the topic (`walle dlq list --pipeline p1 --partition N --json` shows them, by the ids
of the record), then settle the record yourself:

```sql
-- not delivered: drop the record only; its changes stay parked and are sent again
DELETE FROM walle.parked_redelivery WHERE pipeline = 'p1' AND partition = 3;
-- delivered: also delete its changes (no tombstone, as walle does when the redelivery commits)
DELETE FROM walle.parked
 WHERE pipeline = 'p1' AND partition = 3 AND id = ANY ('{17,18}');   -- the record's ids
```

*`after an unknown commit outcome the sink reports {...}; expected offset {K} seq {S} or offset
{K'} seq {S + 1}`.* A transaction's outcome was unknown (a timeout, a lost connection), and the
sink reopened with neither the state before the transaction nor the state after it: something
else committed to the partition's group meanwhile, typically another walle deployment with the
same `group_prefix` and pipeline id, or a tool. Nothing was re-sent or assumed. Find and stop the
other writer (give each deployment its own prefixes), then restart: walle reconciles with what
the sink then reports as at any start, and stops with the first message above if the sink is
now behind walle.

**Offsets retention fallback.** When the sink has no offsets for a partition, walle starts at *W*
and logs a warning. That happens when the group has been idle longer than the broker's
`offsets.retention.minutes` (7 days by default), or when the offsets topic is new or on another
cluster. Changes in the one window between a Kafka commit and walle's commit (the crash case in
step 5, when the offsets are also gone) can then be sent again, and so can a parked-change
redelivery that committed just before (the sequence restarts at 0): this fallback and the
deleted-group case above are the cases where a `read_committed` consumer can see a duplicate
(besides overlapping instances, see "Known limitation" below). Raise the broker's
`offsets.retention.minutes`, or keep pipelines from sitting idle that long.

**Switching an existing pipeline to `exactly_once`.** The sink has no offsets, so it takes the
fallback above: it starts at walle's committed offset *W*. There are no duplicates, because *W*
is exact when nothing was in flight.

**After an outage.** walle's transactional producers set `metadata.recovery.strategy=none`
(overriding any value in `properties`): librdkafka 2.16's default, `rebootstrap`, can make
`send_offsets_to_transaction` block past its timeout after every broker was down. walle also
watches each transactional call and, if one blocks past its timeout, reports the transaction's
outcome as unknown. The worker then reopens the session with a fresh producer (which
re-bootstraps), asks the sink what committed, and carries on.

A newer producer with the same `transactional.id` fences the older one: the older worker stops
with `partition N: fenced by a newer sink session`. If the sink session cannot be opened with a
fatal error, the worker stops with `partition N: opening the sink failed`; that includes a
principal not authorized to use the `transactional.id` (the message names it and the ACL to
grant: WRITE and DESCRIBE on that transactional id). An authorization failure in the middle of a
transaction reports the transaction's outcome unknown; the reopen then fails the same way.

**Known limitation: overlapping instances of one pipeline.** Run at most one walle instance per
pipeline at a time: deploy with stop-before-start (on Kubernetes, a Deployment with
`strategy: Recreate` or `maxSurge: 0`, or a StatefulSet). Overlap is safe for the log path: the
newer instance fences the older one at the sink, and its start fences it in walle's log. A
parked-change redelivery record the fenced instance leaves behind is told apart by the
instance's epoch and abandoned (its changes stay parked and are delivered once). An instance
whose transaction outcome is unknown, and whose reopen finds a commit written by another
instance, stops with `partition N: fenced by a newer sink session: after an unknown commit
outcome ... another worker owns the partition` and drops its own redelivery record; its changes
stay parked. Its reopen may in turn fence the newer instance, which then stops too: restart one
instance. One narrow window remains: an older instance that passes its lease check (a no-op
commit in walle's log, made right before every park and before every redelivery) and then
stalls before its parking-store write, while the newer instance works on the same key, can park
a change the newer instance has already delivered, or have its redelivery record abandoned by
it; that change is then delivered again. That is at most a duplicate of the changes of one
batch per stall, never a loss.

## NATS sink

`kind: nats` publishes one JetStream message per change (the binary's default `nats` feature, built
on `async-nats`):

```yaml
pipelines:
  - id: orders-to-nats
    source: main
    sink:
      kind: nats
      delivery: at_least_once
      config:
        servers: "nats://nats-1:4222,nats://nats-2:4222"
        subject: "cdc.{source}.{schema}.{table}"
        stream: CDC
        auth: { token: "${NATS_TOKEN}" }
```

walle never creates, alters or purges a stream: create one that binds the subjects first (see
[Streams](#streams)). `delivery` is `at_least_once` (default), `at_most_once` or `exactly_once`.

### Config

| field | values | default | notes |
|---|---|---|---|
| `servers` | `"nats://h1:4222,nats://h2:4222"` or a list; not empty | required | `nats://`, `tls://` or bare `host:port`; no `ws://` or `wss://` |
| `subject` | template (see [Subjects](#subjects-and-keys)) | required | |
| `stream` | string | none | the expected stream: sent as `Nats-Expected-Stream` on every non-atomic publish. Under `exactly_once`, the stream that binds the marker subject must be this one |
| `name` | string | `walle` | connection name, shown by `nats server report connections` |
| `ack_timeout_ms` | 1-600000 | `10000` | the longest a publish ack is awaited; then the change is retryable |
| `connect_timeout_ms` | 1-600000 | `5000` | |
| `max_in_flight` | 1-65536 | `1024` | outstanding acks within one delivery |
| `auth` | exactly one of `{ user, password }`, `{ token }`, `{ nkey_seed }`, `{ credentials_file }` | none | `password`, `token` and `nkey_seed` never appear in logs, errors or `Debug`; use `${ENV}` |
| `tls` | `{ ca_file, cert_file, key_file, handshake_first }`, all optional; `handshake_first` defaults to `false` | none | the block's presence requires TLS; `cert_file` and `key_file` go together (mutual TLS) |
| `transactions` | `{ offsets_prefix, timeout_ms }`; only with `delivery: exactly_once` | `walle.offsets`, `5000` | `timeout_ms` is 1-9000 and bounds one whole atomic batch (it stays under the server's 10 s abandon timer) |

- Every block rejects unknown fields. Config errors name the field and stop walle at startup,
  before it connects.
- Credentials inside a server URL work (`nats://user:pass@host`) and are masked in logs and
  errors, but prefer `auth`.
- The connection is made at the first delivery, not at startup: an unreachable server is a
  retryable failure, parked and retried under `on_failure`, not a startup error.

### Subjects and keys

`subject` is a template with the placeholders `{source}`, `{namespace}`, `{schema}` (an alias of
`{namespace}`), `{table}` and `{key}`; `{{` and `}}` are literal braces. A placeholder must fill a
whole dot-separated token (`cdc.{table}` is valid, `cdc.t_{table}` is not). An unknown
placeholder, an unbalanced brace or a static subject that breaks NATS's rules stops walle at
startup.

- `{key}` is 26 lowercase base32 characters (RFC 4648 alphabet, no padding): the first 16 bytes
  of `blake3` of the change's group key. It is fixed-length and subject-safe, and equal walle keys
  give equal tokens, so a stream can spread a template over partitions and keep per-key order. A
  stream-side subject transform does it. For `cdc.{source}.{schema}.{table}.{key}`, the key is the
  fourth wildcard token, so the stream config
  `"subject_transform": { "src": "cdc.*.*.*.*", "dest": "cdc.{{wildcard(1)}}.{{wildcard(2)}}.{{wildcard(3)}}.{{partition(16,4)}}" }`
  stores each key under one of 16 subjects (`{{partition(16, 4)}}` is the partition of the fourth
  wildcard). The stream applies it, not walle; walle only chooses the template.
- A rendered `{source}`, `{namespace}` or `{table}` value that is empty, or contains `.`, `*`,
  `>`, whitespace or a control character, fails that change as fatal (it goes to the dead-letter
  queue with the subject and value named). There is no escaping; a CEL `route.subject` can encode
  such names on purpose.
- A rendered subject, and a `route.subject`, must have non-empty tokens, no whitespace, control
  characters, `*` or `>`, not start with `$`, be at most 1024 bytes, and under `exactly_once` not
  lie under the offsets prefix. A failure is fatal for that change only.
- A change keeps its place among the changes of its subject as long as all of a key's changes go to
  one subject. That always holds for the template; a CEL route that reads row values can split a
  key across subjects (walle warns at startup).

### Message

The payload is the change as payload v1 JSON, byte-identical to the Kafka value. The headers are
the Kafka sink's, with the same names and values: `walle-idempotency-key`, `walle-schema-version`,
`walle-op`, `walle-origin` (plus `walle-backfill-id` for backfill rows), `walle-source`,
`walle-payload-version: 1`, and `traceparent` inside a sampled trace. Outside atomic batches the
sink adds `Nats-Msg-Id` (the same 32 hex characters as `walle-idempotency-key`) and, when `stream`
is set, `Nats-Expected-Stream`. There is no `content-type` header.

`route.headers` names must be visible ASCII without `:`, and must not start with `walle-` or
`nats-` (any case) nor be `traceparent`: `Nats-*` headers change JetStream semantics. A value must
not contain CR or LF. A violation is fatal for that change.

Before publishing, the sink checks payload plus headers against the server's `max_payload`; a
larger change is fatal. Under `exactly_once` it also checks the stream's `max_msg_size`, headers
over 64 KiB, and reserves 98 bytes per message for the batch headers the sink adds, so a change
that fits the limit only without them is rejected alone instead of failing its batch.

### Delivery modes

- **`at_least_once`.** Every change is a JetStream publish with `Nats-Msg-Id`; at most
  `max_in_flight` acks are outstanding, and every ack is awaited, so each change has its own
  outcome (a failed one is parked per key, as with every sink). A change acked `Ok` is in the
  stream, in per-key order within its subject. It is stored twice only when it is published again
  after `duplicate_window` has passed since the first copy was stored. It is published again when
  an ack is lost and the change is retried from parking, when the worker restarts between the ack
  and walle's commit, or when a later change of a failed key, which NATS did store, is redelivered
  behind its key's head. So no duplicate is stored while redelivery happens inside the window.
  Set the stream's `duplicate_window` to at least 10 minutes (it costs one entry per message in
  the window); it must exceed the restart time plus the longest retry backoff
  (`on_failure.retry.max`, plus the ack timeout). Past the window a change is delivered again,
  as with Kafka `at_least_once`. A `duplicate: true` ack counts as delivered and is counted in
  `walle.nats.duplicates`.
  - **One key's changes are sent one at a time.** A key's next change of a batch is published only
    after the previous one was acked; different keys are pipelined. The reason: after a reconnect
    the client resends publishes that were queued while the lost write buffer is gone, and with
    `Nats-Msg-Id` dedup that would leave a key's stored final state stale. The cost: a key with
    *k* changes in one batch takes *k* round trips (500 changes of one key took 160-400 ms against
    a local server). A failed or timed-out change stops its key; the key's later changes in the
    batch are reported retryable and not sent.
- **`at_most_once`.** The same publish path: acks are awaited, so a failed change is tombstoned
  `at_most_once_failed` instead of lost silently. There is no retry and no parking. The residual:
  a publish whose ack timed out may still be sent by the client after a reconnect and then land
  behind a later change of its key. A fire-and-forget core-NATS publish is not offered.
- **`exactly_once`.** Each change of the log is stored exactly once, independent of
  `duplicate_window`. See [Exactly once on NATS](#exactly-once-on-nats).

### Exactly once on NATS

Each `write` is one JetStream atomic batch: the data messages in log order, then an offset marker
last, committed together (all stored, or none). The marker is the partition's position; the worker
reads it back at open, and resolves an unknown outcome by reopening and comparing it.

Requirements. walle refuses to start the pipeline when any of them fails, and
`walle check --connect` reports the same:
- server 2.12.1 or newer (a pre-release of 2.12.1 counts as older);
- a stream with `allow_atomic` and without `persist_mode: async`;
- one stream that binds both the template's subject pattern and `walle.offsets.<pipeline>.*` (the
  `offsets_prefix` can change the first part; the pipeline id must be a single subject token), and
  is `stream` when that is set.

```bash
nats stream add CDC --defaults --subjects 'cdc.>' --subjects 'walle.offsets.>' --allow-batch --dupe-window 10m
```

`--allow-batch` is the CLI flag for the stream setting `allow_atomic`.

The marker subject is `{offsets_prefix}.{pipeline}.{partition}`. Its payload is JSON,
`{"v":1,"kind":"commit","next":K,"seq":S,"epoch":E}`, where `kind` is `commit` (a write) or
`fence` (written at open, copying the last commit; `next`, `seq` and `epoch` are omitted when
there is none). **Consumers must filter out `walle.offsets.>`**, for example with a consumer
`filter_subject` of `cdc.>`. Data messages carry no `Nats-Msg-Id` (a duplicate id would reject the
whole batch); `walle-idempotency-key` is still there for consumers.

A newer session fences an older one: its commit fails with 10071 and nothing of its batch is
stored. Atomic batches are limited to 1000 messages, one of which is the marker; the worker's
batch size stays below that.

Residual: if stream limits (`max_age`, `max_msgs`, `max_bytes` with `discard: old`) or a purge
remove a partition's last marker, the next open reports no commit and the worker starts at its own
committed offset with a warning. The writes between the last NATS commit and walle's commit (at
most one batch) can then be stored twice, the same fallback as Kafka's offsets retention. Every
write refreshes the marker, so only a partition idle for longer than `max_age` is exposed.

### Streams

- Each sink logs one line per subject pattern on first use (the template with each placeholder
  replaced by `*`): INFO when a stream binds it, with its settings, WARN when none does. This never
  stops startup, because a stream may be created later; publishes fail as retryable until one
  exists. A pattern decided only by `route.subject` is not checked.
- Stream limits matter: `discard: new` with a full stream fails changes as retryable (the
  analogue of `discard: block`).

### Errors

| condition | class |
|---|---|
| payload over `max_payload`, stream `max_msg_size` (10054) or header limit (10097) exceeded | fatal |
| invalid subject or header; `route.subject` under the offsets prefix | fatal, that change only |
| `Nats-Expected-Stream` mismatch (10060): another stream binds the subject | fatal |
| no stream binds the subject (503 no responders) | retryable |
| stream full with `discard: new` (10077) | retryable |
| ack timeout, connection lost, JetStream not enabled, storage error, too many batches | retryable |
| connect or auth failure, publish permission violation | retryable (whole batch), logged at `error`; an unreadable credentials file is retried by `at_least_once` and `at_most_once` and stops the worker under `exactly_once` |

A publish permission violation reaches walle only as a server error followed by an ack timeout, so
it cannot be told apart per message; walle retries it instead of dead-parking every change for a
bad password. The `exactly_once` outcomes: a local fatal check rejects the changes concerned and
sends nothing; 10071 is fenced; no reply to the commit is unknown; a server rejection that cannot
be traced to one message rejects the whole batch; anything else is retried.

### `walle check --connect`

Reports per NATS pipeline: `connect` (with the server version), `jetstream`, `stream` (Ok with the
name, `subjects`, `retention`, `discard`, `duplicate_window`, `max_msg_size`, `num_replicas`,
`storage` and `allow_atomic`; Warn when no stream binds a pattern) and `duplicate_window` (Warn
under `at_least_once` when it is shorter than `on_failure.retry.max`). Under `exactly_once` it
fails when no stream binds the markers, `allow_atomic` is off, `persist_mode` is `async`, the
server is older than 2.12.1 or a template pattern is not covered by the markers' stream.

## Development

```bash
just ci   # fmt + clippy + tests
just it   # integration tests (Docker)
just docker          # build the runtime image as walle:dev
just docker-smoke    # image checks: user, size, check, health, tarball on Debian
just docker-scan     # grype: fails on fixable High or Critical findings
just compose-smoke   # brings deploy/compose up, sends a change through, tears it down
just lint-actions    # actionlint on the workflows (Docker)
just licenses        # third-party license page (cargo-about)
just deny            # cargo-deny advisories, licenses and sources
just openapi         # regenerate openapi.json after a route change or a version bump
just ui              # build ui/dist (bun); the walle binary embeds it
just ui-check        # UI: generated client up to date, lint, types, tests, build, budget, licenses
just ui-dev          # Vite dev server on 5173, proxying /api and /auth to walle on 127.0.0.1:8464
just ui-e2e          # Playwright against a real walle, Postgres 17 and Dex (Docker)
```

The UI is built and tested with **bun only** (no Node, npm, npx or pnpm anywhere). bun is a build
and test tool, never in the runtime image, and `just ci` does not need it. See [Web UI](#web-ui)
and `ui/README.md`.

`deny.toml` ignores two advisories, each with its reason: RUSTSEC-2026-0543 (`chrono`) and
RUSTSEC-2026-0542 (`humantime`) are unmaintained notices, not vulnerabilities, pulled in by etl and
cel (humantime is also used directly for config durations); revisit them when those move. It also
allows the git source `supabase/rust-postgres`, which the etl rev pins. Any new advisory fails CI.

The `kafka` cargo feature (on by default) compiles the Kafka sink, which builds librdkafka from
source (its `configure` script and `make`) with vendored OpenSSL, zlib and zstd: it needs a C
compiler, `make` and `perl`, all present on `ubuntu-latest` and on macOS with the Xcode command
line tools. The first build takes a few minutes. Build
without it, and without the `kafka` sink kind, with `cargo build -p walle --no-default-features`.
Only `cargo check` and `cargo build` skip librdkafka that way: `cargo test -p walle
--no-default-features` still builds it, because the e2e dev-dependencies pull in the Kafka sink
crate and the testkit's `kafka` feature unconditionally.

The integration tests run Postgres (`postgres:${WALLE_TEST_PG:-17}`) and Kafka in Docker. Kafka
is `apache/kafka-native:${WALLE_TEST_KAFKA:-4.3.2}`; the SASL tests use the JVM image
`apache/kafka` of the same version, because the native image cannot run a SASL listener.

## Third-party code

`crates/sources/postgres/src/backfill/text_codec.rs` is vendored from
[supabase/etl](https://github.com/supabase/etl) (Apache-2.0), pinned at rev
`bb1eec6342d4a7437c74d5fe26c0f994b7ab6a0d`, files `crates/etl/src/postgres/codec/{text,time,bool,hex}.rs`.
It is etl's Postgres text-format cell parser, so backfilled rows decode exactly like streamed
ones. The file's header names its origin and lists the (small) modifications.

Licensed under Apache-2.0.
