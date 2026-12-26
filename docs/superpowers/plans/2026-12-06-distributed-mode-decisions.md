# Plan 12 decisions: distributed mode (design analysis and recommended answers)

**Revision 2 (owner answers, 2026-12-06).** Approved as recommended: D1 to D14, including the owner items D1, D2, D14, D6 and D13. This file now becomes the execution record.

**Revision 1 (draft for the owner, 2026-12-06; revised after an independent review against the code, see "Review
record").** Nothing here is approved yet. The plan
([2026-12-06-distributed-mode.md](2026-12-06-distributed-mode.md)) follows the recommended answers. Each entry says
what a different answer would change and which tasks it touches. The entries marked **Owner** need a ruling before
execution; the others are calls made under the brief's constraints and can be overridden. When execution starts, this
file becomes the execution record (rulings and deferred minors), as for earlier plans.

The brief asked for brainstorming-level analysis without questions mid-way, so this file is that analysis: the facts the
design rests on, the options for each of the brief's eight questions, the recommendation and why.

## What "scale out" can and cannot mean for walle

- **One source is one walsender.** A replication slot decodes the source's whole WAL serially on the primary, and only one
  connection can stream it (`active_pid`). No amount of walle processes makes one source's ingest faster. Scale-out buys
  (a) delivery throughput past slow sinks, (b) many pipelines per source, (c) many sources spread over several reader
  processes, and (d) availability: a dead process is replaced in seconds instead of when a human or a restart policy acts.
- **Measured ceilings today** (laptop, Docker Desktop, noisy; HANDOFF "Bench v2" and plan 10): paced 50k rows/s into the
  log with receiver p50 62 ms and p99 139 ms in the quietest window (about 335 ms median across windows), burst 64k to
  122k rows/s into the log, retention costing about 7 % of throughput. The worker hop is about 26 ms of the p50; the sink
  call under 1 ms against a local receiver. So against a fast local sink one worker process keeps up with one reader; the
  limit that bites in production is sink latency (a 20 ms webhook at 500 changes per batch and 16 partitions is about
  400k changes/s of headroom, but a 200 ms webhook with per-key stop-and-wait is far less), CPU for CEL and transforms,
  and the number of pipelines and sources one process carries.

## Facts from the code the design rests on

- **Partitions are shared by all sources** and fixed at log creation (`walle.log_meta`, default 16). The partition of a
  change is `partition_for(group_key, partitions)` (blake3). A pipeline's worker reads every partition and commits past
  other sources' changes (`crates/worker/src/lib.rs`).
- **Every fencing primitive a distributed mode needs already exists in the log**:
  - writers: `walle.writer_epochs`, one epoch per writer identity (`reader:<src>`, `backfill:<src>`), checked on every
    append; `Emitter::fence` records a new epoch before a reader's first append (`crates/sources/postgres/src/source.rs`);
  - consumers: `consumer_offsets.epoch` per `(group, partition)`; a commit with a lower epoch is `ConsumerFenced`;
  - replay dedupe per `(writer, partition)` by source position (`walle.writer_positions`), so a new leader that replays
    from the slot's `confirmed_flush_lsn` appends nothing twice.
- **What grants epochs today is the clock.** `run.rs` sets one `epoch = unix_millis()` per process and uses it for every
  writer lease and every consumer lease. The newest process wins; an older one finds itself fenced (`ConsumerFenced`,
  `Fenced`) and exits fatally. That is the whole "one worker per pipeline" rule.
- **Workers already take a static partition list** (`WorkerConfig::partitions`, documented "Static assignment (spike)")
  and run one sequential task per partition. Parked changes, tombstones, discards and exactly-once pending-redelivery
  records are keyed by `(pipeline, partition)`, so moving a partition moves its state with it. **But** the parking store's
  maintenance calls are per pipeline (`purge_oldest`, `expire_dead`, `usage`, `stats`, `crates/core/src/parking.rs`), and
  no parking write is fenced: today "only the owner parks" is an assumption (`partition.rs`), made true by there being one
  owner. Distributed mode must make it true by construction (D14).
- **Exactly-once already survives a change of owner.** A partition's sink session is opened per walle partition
  (Kafka `transactional.id = {prefix}{pipeline}-{partition}`, NATS fence marker per `{pipeline}.{partition}`); opening
  fences the previous session and reconcile compares *K* and *W* at every open. The open's commit of *W* (which records
  the epoch at the log) can fail transiently and settling still runs (`exactly_once.rs`, `eos_start`), and exactly-once
  reads *W* with `committed()`, not `join`, so today nothing fences the log side *before* the sink open. Distributed mode
  adds an explicit claim first (D5). Repeated-kill e2e tests prove the sink side for one process.
- **Readers.** A reader's state is the slot plus etl's state store, both outside the process. Backfills run inside the
  reader process (the `backfiller` role exists in the CLI but starts nothing: `run.rs` only reads `Role::Reader` and
  `Role::Worker`), because the snapshot-based DBLog reconcile compares chunk snapshots with the stream's xids in memory.
- **The janitor needs no leader** (plan 10 D2: advisory try-locks), so N processes can each run one. Orphan detection
  reads pipeline ids from the heartbeats in `walle.instances`, which every process writes every 5 s (stale after 30 s).
- **`LISTEN walle_log`** gives each process sub-millisecond wakeups; a second channel for cluster events costs one
  connection per process.

## D1. Internal log backend: which scale-out comes first (brief question 1) — Owner

Options:

| | (a) Postgres log, scaled out | (b) JetStream `LogStore` | (c) Kafka `LogStore` |
|---|---|---|---|
| New infra | none (the system DB walle already needs) | a NATS cluster, R3 for durability | a Kafka cluster |
| Append latency | system DB commit: p50 17 ms, p99 47 ms per batch on the laptop; a fast dedicated disk is the main lever | R3 publish ack ~1-5 ms in-cluster | 5-20 ms with `acks=all` and a small linger |
| Throughput ceiling | one primary's write capacity: batched appends (one row per 100-1,000 changes) measured 64-122k rows/s on the laptop; a server-class primary is several times that; plus +15-19 % WAL for retention deletes | high (100k+ msg/s per stream, scales by stream count) | highest |
| Fit with walle's log contract | exact: it *is* the contract (gap-free offsets, writer epochs, position dedupe, `join` atomic with the log start, floors, `Truncated`) | partial: gap-free offsets need one stream per partition or subject sequences; writer fencing has to be built from `Nats-Expected-Last-Subject-Sequence` (single writer per subject, but the reader and backfillers share partitions); `Nats-Msg-Id` dedupe is a time window, not position-based; offsets and floors move to KV with CAS | partial: idempotent producer dedupes per producer session only; writer fencing maps well onto `transactional.id`; offsets need our own store (we assign partitions ourselves) |
| What still needs the system DB | — | parking, controls, audit, schemas, backfills, sessions, leases | same |
| Failure modes | system DB down = everything stops (as today); connections grow with processes | quorum loss stops appends; two systems to keep healthy | broker or controller issues; librdkafka quirks (plan 5b T7-a) |
| Engineering | coordination only (leases, assignment, reader HA); every guarantee keeps its existing proof | a new backend plus re-proving every guarantee against new primitives; the retention janitor rewritten for stream limits | same as (b), heavier client |

**Recommendation: (a) first.** Reliability and consistency come first, and (a) is the only option where every delivery
guarantee keeps the proof it already has (conformance suites, chaos tests, plan 5b and 10 reviews). It adds no
infrastructure, so minimal-infra users get scale-out too. It also delivers what users actually lack: today nothing scales
but the API, and a dead process is not replaced by a standby. The ceiling of (a) is the system DB's write rate, which is
far above what one source's walsender produces; it bites with many busy sources on one walle, which per-source log
namespaces (12c) and then a second backend (12d) address. **(b) next, as 12d**, behind the existing `LogStore` trait and
its conformance suite, when someone needs more than one Postgres can carry; it keeps HANDOFF's open question 1 default
(JetStream as the distributed backend, Kafka an adapter). **(c) only on demand**: Kafka offers nothing (b) does not, and
its client is the heaviest dependency walle has.

A different answer: choosing (b) first replaces 12a's Tasks 1-8 with a backend plan (the coordination layer is still
needed for reader HA and partition assignment, so roughly half of 12a survives either way).

## D2. Single-container mode keeps today's code path; distributed is opt-in — Owner

`cluster.mode: single | distributed`, default `single`.

- `single` is byte-for-byte today's behaviour: one process, the clock epoch, every partition statically assigned,
  newest-wins fencing, immediate restarts, no lease rows written.
- `distributed` turns on leases and membership for the roles the process runs.

What still touches the single path, each kept as small as possible (flagged for the owner):
- the mode guard reads `walle.instances` once at start, and refuses only while a `distributed` instance is live;
- the single-mode epoch becomes `max(local unix millis, highest recorded epoch + 1)` read once at start, so switching back
  from distributed on a host whose clock is behind the DB clock is not fenced in a crash loop (D3);
- parking writes are owner-fenced in both modes (D14); in single mode this only changes what happens when two processes
  overlap, which today can duplicate one change (plan 5b known limitation);
- the `cluster` block is omitted from `walle describe` and the config digest when absent, `service.instance.id` and the
  `/readyz` `role_state` field are emitted in distributed mode only, so single users see no new series or fields.
Why not one mechanism with "steal on start" for single mode: it would unify the code, but put new code under every
single-container user for no gain, and lease expiry would add up to a TTL to every crash restart unless stealing is
special-cased anyway. The cost of two paths is contained: the static path is the existing code, and the worker change is
an enum (static list or leased assignment) at one seam.

**Guard against mixing modes.** A `distributed` process refuses to start (exit 1, clear message) while a non-stale
`single` instance with the reader or worker role is listed in `walle.instances`, and the reverse. Heartbeats gain the
mode. Two `single` processes keep today's newest-wins behaviour (documented: do not overlap them).

## D3. Coordination substrate: lease rows in the system DB — call

Options: Postgres advisory locks; lease rows with TTL and epochs in the system DB; Kubernetes `Lease` objects (kube-rs);
etcd or Consul; an embedded Raft (openraft).

**Lease rows.** Advisory locks fail open in the dangerous direction: a holder whose connection is cut keeps working until
it notices, has no deadline it can check, cannot hand out an epoch, and breaks under transaction-mode poolers. Kubernetes
leases would make compose and bare-metal distributed deployments impossible. etcd, Consul and Raft add infrastructure or
a large subsystem. Lease rows give a server-side expiry on one clock (the system DB's `clock_timestamp()`), an epoch
issued in the same statement, a holder-side deadline, visibility in SQL, the API and the UI, and they live where the
fencing state already is. No maintained crate implements epoch-fenced leases on Postgres, so this is about 300 lines of
SQL on `sqlx` (the "prefer maintained libraries" rule is met by having looked: none fits).

Schema (migration `0016_cluster.sql`): `walle.leases (name text PK, holder uuid NULL, epoch bigint, expires_at
timestamptz, acquired_at timestamptz)`, `walle.members (scope text, member uuid, expires_at timestamptz, joined_at
timestamptz, items text[], PK (scope, member))`, `NOTIFY walle_cluster` on release and on membership change.

**Epochs.** A grant's epoch is `greatest(stored + 1, unix_millis(db clock), floor + 1)` where `floor` is the highest
epoch already recorded in the fencing table the lease protects (`writer_epochs` for `reader:<src>` and
`backfill:<src>`; `consumer_offsets.epoch` for a partition). So epochs stay strictly increasing across grants, across a
switch from `single` (clock epochs) to `distributed`, and across lease-table loss. For the switch back, the single-mode
epoch is `max(local unix millis, max recorded epoch + 1)` (D2); without that, a host clock behind the DB clock would give
a lower epoch than the last distributed grant and the single process would be fenced in a loop.

## D4. Lease timings and the self-fence — call

Defaults: `cluster.lease_ttl: 10s`, `cluster.renew_interval: 2s` (validated: `renew_interval * 3 <= lease_ttl`),
`cluster.safety_margin: 2s`.

- The holder renews all its leases and memberships in one round trip per interval.
- **Self-fence.** The holder's deadline is `t_send + lease_ttl - safety_margin`, where `t_send` is its monotonic clock
  just before it sent the renewal that succeeded. The server sets `expires_at = clock_timestamp() + ttl`, which is later
  than `t_send`, so the holder always stops first (assuming clock *rate* drift under 20 % over 10 s; skew does not
  matter because each side uses one clock).
- Before every sink call (including exactly-once `open`, reopen and `resolve_unknown`), commit, park, tombstone,
  redelivery record and append, the partition or reader checks its guard. A sink call is raced against `guard.lost()`
  (not a timeout fixed at the call's start, which would fail every call longer than `lease_ttl - safety_margin` even
  while renewals succeed). Losing the race under `at_least_once` is a retryable failure of the batch (nothing committed);
  under `exactly_once` the partition stops at once as lost and never reopens or resolves: the new owner's open reconciles
  *K* and *W*. The guard check is a fast path; the DB-side fences (D5 claim, D14) are what make it safe.
- An acquirer takes only a lease whose `expires_at` has passed on the DB clock, or one released (`holder IS NULL`).
- **Failover time.** Crash: up to `lease_ttl + renew_interval` (12 s) plus start-up (worker: `join` and, under
  exactly-once, the sink open; reader: see D6). Graceful stop or rebalance: the old holder finishes its tick, releases,
  `NOTIFY` wakes the new holder: well under a second plus start-up.
- **Residual (documented, same class as Kafka consumer groups).** Under `at_least_once`, a holder that stalls or is cut off
  *with a sink request already sent* whose effect lands at the sink after the new owner delivered newer changes of the
  same key can reorder that key. Racing the call against the guard bounds the client side; the sink side cannot be bounded
  by walle. Everything else a stale holder could write is fenced in the system DB (D5, D14), and exactly-once is fenced
  at the sink, so neither depends on clocks.

## D5. Partition assignment (brief question 3) — call

- **Membership.** A worker process registers in scope `workers:<pipeline>` for each pipeline it runs; its member id is
  its instance id (the same uuid as `walle.instances`, so the UI joins them).
- **Target.** Each member computes the same balanced, sticky target from (live members, partitions, current holders):
  quotas `floor(P/M)` or `ceil(P/M)` (the `P mod M` extra slots go to members by rendezvous order), then each partition
  stays with its current holder if that holder is live and under quota, otherwise goes to the highest-scoring member
  (rendezvous hashing with blake3, already a dependency) with room. **Amended in R12:** an item still unplaced (its
  eligible members are all full, possible only under partial eligibility) goes to its highest-scoring eligible member
  regardless of quota. Pure function, property-tested (balanced, deterministic,
  minimal movement on join and leave).
- **Convergence.** A member acquires free or expired partitions targeted to it, and releases partitions it holds that are
  targeted elsewhere, at the partition's next tick boundary (nothing open). It never takes an unexpired lease. Views that
  differ during churn only delay convergence; the lease guarantees one holder.
- **Per-partition epochs.** The partition lease's epoch *is* the `ConsumerLease` epoch of that partition. `WorkerConfig`
  goes from one lease for all partitions to a lease per partition.
- **A new holder claims before it acts.** Today `join` on a group that has committed records nothing, and exactly-once
  does not call it at all, so a stale holder's commits succeed until the new holder's first commit. A new
  `LogStore::claim(group, lease, partition)` (join plus: record `lease.epoch` when not lower than the stored one, else
  `ConsumerFenced`) is the first thing a leased partition does, before any sink open. `join` is unchanged, so the single
  path is untouched. `claim`'s lock order against trims is re-derived in the `postgres.rs` module docs (it locks the
  `consumer_offsets` row while holding `log_starts` shared; trims never lock `consumer_offsets`, commits never lock
  `log_starts`, so no cycle).
- **Lost partitions are handed back.** In distributed mode `ConsumerFenced`, an expired guard or a failed renewal stops the
  partition (WARN, counted) and tells the coordinator (`relinquish`): it drops the lease from its renewals, releasing it
  if still valid. `SinkFenced` while the guard is still valid (a sink-side transaction timeout, or a stale holder's
  reopen) reopens after a backoff instead: the stale holder is fenced at its next DB write. In `single` mode all of these
  stay fatal, as today.
- **Fatal partition errors halt the partition, not the process.** `SinkDiverged`, `LogTruncated`, a fatal sink outcome or
  an unreconstructable schema today end the process. In distributed mode that would cascade: the next member takes the
  partition, hits the same error and exits, dropping everything else it held. Instead the member keeps the lease, halts
  that partition, reports it (`walle.cluster.partition.halted`, API, UI, WARN once a minute) and retries with backoff up
  to 5 minutes. A crash of that member moves the halted partition, which halts again elsewhere: no cascade.
- **Pipeline-wide parking maintenance runs on one member.** `purge_oldest` and `expire_dead` run only on the holder of the
  pipeline's partition 0 (guard-checked; in single mode that is the one process). `usage` and `stats` are reads.
  **Superseded during execution (Task 6 review): maintenance runs on every held partition, guard-checked before each call.
  See "Execution record", ruling R4.**
- **Max parallelism per pipeline is `log.partitions`.** Members beyond it stand by with no partitions (ready, and listed).
  Changing the partition count is still impossible (it reshuffles keys); the docs say to pick it with headroom (16 is the
  default; 64 is fine for large clusters).

**Retention and backlog limits under many workers.** No change of mechanism: every process with the reader or worker
role runs a janitor; trims and floor raises already take advisory try-locks; orphans are judged from heartbeats that
list each process's pipelines, and a pipeline counts as present when any non-stale instance lists it. The block state
(`discard: block`) is computed by every janitor and published to that process's readers, so reader-only processes block
correctly. The cost grows linearly: N janitors each read usage once a second (documented in Tuning; a per-process
`log.retention.janitor: off` switch is deferred until measured as needed).

## D6. Reader high availability (brief question 2) — call, with one Owner item

- One lease `reader:<source>` per source; reader processes register in scope `readers` with the sources they have
  configured. Unheld sources are spread with the same assignment, but **readers are sticky**: a live leader keeps its
  sources whatever the quotas, because moving a live source costs a replication restart (a rolling update would
  otherwise bounce each source twice). A reader with nothing to lead is a standby for every source it lists.
- **Taking over:** acquire the lease → `Emitter::fence` of `reader:<src>` and `backfill:<src>` with the lease epoch (any
  in-flight append of the old leader either committed before this or is now `Fenced`, and its LSN was never confirmed) →
  start the source (etl resumes from the slot's `confirmed_flush_lsn`; replay dedupe drops what the old leader appended
  but did not confirm) → backfills resume from their stored state, as after a restart today.
- **In-flight appends of the old leader**: committed ones are in the log and are deduplicated when replayed; fenced ones
  were never acknowledged to the slot, so they are replayed and appended once. No loss, no duplicates in the log, order
  per key kept (one writer identity per source, positions non-decreasing).
- **The slot is a second mutex.** If the old leader is cut off rather than dead, its walsender can hold the slot until
  `wal_sender_timeout` (60 s default) expires. **Owner:** the new leader, after holding the lease for `lease_ttl` with the
  slot still active under another pid, runs `pg_terminate_backend(active_pid)` on the source (allowed for the same role;
  creates nothing; the old leader is already fenced at the log). Recommended on by default
  (`sources[].takeover_terminate: true`) because otherwise a network partition costs up to 70 s of replication. Off means
  waiting for `wal_sender_timeout`. This is the only new action walle takes on a source.
- **A stale leader is stopped by its guard, and a busy slot is retried.** etl reconnects its apply worker in-process, so a
  stale leader resumed after `pg_terminate_backend` could grab the slot again before its guard's `lost()` cancels the
  source. The new leader's start then finds the slot busy: that is retried (wait, terminate again), never fatal. A stale
  leader's appends are fenced at the log; its other system-DB writes (etl state store, backfill progress, schema
  registry) are audited in Task 7 and conditioned on the writer epoch where a stale write could regress state.
- **Fatal reader errors** halt the source on its leader with backoff (as D5 for partitions), so one bad source cannot
  crash every reader in turn.
- **Standbys are ready.** `/readyz` is 200 for a standby (the body says `standby`), so rolling updates proceed and
  probes do not restart healthy standbys. Leadership shows in the readiness report, heartbeats, API and UI.
- **Failover time:** crash: 12 s (D4) + slot release (immediate on a dead process's closed socket) + etl start
  (about 1-2 s). Network partition: about `lease_ttl * 2` with `takeover_terminate`, `wal_sender_timeout` without.
  Graceful: release on SIGTERM after etl stops, so about 1-2 s.
- **PG17 failover slots** (source primary failover) stay out of scope (v1.0 roadmap).

## D14. Owner-fenced parking writes — Owner (touches the single path)

The review found that a stale owner which passed its guard check and then stalled can land a `park` after the new owner
delivered past that offset; the new owner's retry path then redelivers it (a duplicate under exactly-once, a replay of an
old version after newer ones under at-least-once). A local check cannot close this; the write itself must be fenced.
Every partition-scoped mutating parking call (`park`, status and attempt updates, removals, tombstones,
`begin_redelivery`, `finish`/`abandon`, `record_skip`) takes an `OwnerFence { group, partition, epoch }` and checks
`consumer_offsets.epoch <= epoch` (row read `FOR SHARE`) in the same transaction, failing with `ParkError::Fenced`. One
indexed row lock per write, and parks are rare. Applied in both modes: in single mode it only matters when two processes
overlap, where it closes plan 5b's "overlapping instances" duplicate. The alternative (fence in distributed mode only)
keeps the single path byte-identical and leaves that known limitation.

## D7. Backfills stay in the reader leader; `backfiller` is not a separate deployment yet — call

The snapshot-based DBLog reconcile needs the stream's xids in the same process. Moving it out would mean shipping
watermarks through the log, a redesign. So in phase 1 backfills follow the source's reader lease, and `--roles=backfiller`
stays a no-op name (the CLI reference says so). A separate backfiller Deployment is listed as deferred.

## D8. Role split and configuration distribution (brief question 4) — call

- Deployments per role: `reader` (2 replicas: one leader per source, standbys), `worker` (N), `api` (N, may also carry
  `ui`). `all` stays the single-container default.
- **Configuration: the same YAML everywhere**, mounted from one ConfigMap. A shared config store and config CRUD stay out
  of scope (not needed: leases and membership carry everything that must be shared at run time).
- **Drift.** Heartbeats already carry `config_digest`; members additionally publish a per-pipeline digest in their
  membership row. Members of one pipeline with different digests are reported (WARN once a minute, metric
  `walle.cluster.config_drift`, API and UI) but not blocked, so a rolling config change works like a rolling deploy:
  each partition is owned by one process at a time, whichever version it runs. `log.partitions` cannot drift (it is in
  `walle.log_meta`; a mismatch already refuses to start).

## D9. Helm chart (brief question 5) — call, sub-plan 12b

Outlined in the plan as 12b, after 12a, because a multi-replica chart is only useful once replicas are safe. Choices:
chart in `deploy/helm/walle`, `apiVersion: v2`, works with Helm 3.8+ and 4.x; one Deployment per role
(`roles.reader`, `roles.worker`, `roles.api`, or `mode: single` for one `--roles=all` Deployment with `replicas: 1`,
`Recreate` and `auto` migrations); a `pre-install,pre-upgrade` hook Job running `walle migrate` with pods on
`WALLE_SYSTEM_DB_MIGRATIONS=verify` (owner decision; `migrations.strategy: hook | initContainer | auto`); probes on the
admin port; optional `ServiceMonitor`; secrets by reference (`existingSecret`, never values in the chart); a PDB per
role (`maxUnavailable: 1`); HPA template off by default for workers (CPU; scaling past `log.partitions` does nothing and
each scale event moves partitions) and on-able for the API; `RollingUpdate` for every distributed role (leases make
overlap safe), `Recreate` for single mode. CI: `helm lint`, `helm-unittest`, `kubeconform -strict` on rendered output,
`ct install` on kind (`helm/kind-action`, `helm/chart-testing-action`, both maintained) with a Postgres in the cluster.
Publishing: `helm package` and `helm push oci://ghcr.io/walle-io/charts` in the release workflow, on release tags only
(no tag until the owner says).

## D10. Testing (brief question 6) — call

- Pure: assignment property tests; lease timing and guard unit tests on a fake clock.
- Conformance: a `lease_conformance` suite in the testkit, run for `MemoryLeases` and `PgLeases` (Docker).
- Worker: leased supervision against `MemoryLog` and `MemoryLeases`: revoke at a tick boundary, a lost guard stops before
  the next sink call, `ConsumerFenced` stops one partition only, exactly-once handover reuses the reopen path.
- Multi-process (real `walle` processes from `CARGO_BIN_EXE_walle`, `#[ignore]`, Docker): reader failover (kill -9 the
  leader; standby leads within the bound; log has every row once in order), worker handover (scale 1→3→1), and one chaos
  test: 2 readers + 3 workers, an `at_least_once` webhook pipeline and an `exactly_once` Kafka pipeline, 8 writers, a kill
  every 5-10 s, a `SIGSTOP` longer than `lease_ttl` then `SIGCONT` (a stalled or partitioned member), joins and leaves.
  Checks: no loss; exactly-once delivers each change once; per-key order (exactly-once: the exact sequence; at-least-once:
  a key's deliveries are runs of consecutive versions, each run starting at or below the highest version seen so far (a
  replay from the committed offset) and continuing contiguously; a jump ahead or a non-contiguous step inside a run
  fails, and the last delivery is the key's last version).
- Network partitions: `SIGSTOP` models the dangerous case (a member that is alive but cannot act). A proxy-based partition
  (toxiproxy) between a member and the system DB is deferred unless it comes cheap in Task 12.
- Benchmarks: none on CI runners. Task 13 measures scale-out locally against a receiver with added latency, or records
  it as deferred if the host is not quiet.

## D11. Observability (brief question 7) — call

- Metrics: `walle.cluster.members{scope}`, `walle.cluster.leases.held{scope}`, `walle.cluster.lease.events{scope,event}`
  (`acquired`, `released`, `lost`, `expired_taken`), `walle.cluster.rebalance.duration{pipeline}`,
  `walle.cluster.renew.duration`, `walle.reader.leader{source}` (1 on the leader), `walle.cluster.config_drift{pipeline}`,
  `walle.cluster.partition.halted{pipeline}`.
- In distributed mode every process sets the OpenTelemetry resource attribute `service.instance.id` to its instance id
  (not in single mode, where a new id per restart would only churn series), so traces and metrics
  from different roles are told apart and joined with `walle.instances`.
- API: `GET /api/v1/cluster` (mode, members per scope with hostname and roles, every lease with holder, epoch, acquired
  and expiry), `SourceStatus.leader` (instance, since, standbys), `PipelineStatus.assignment` (partition → instance,
  epoch). UI: a cluster card on the overview, the leader on each source, an assignment table on the pipeline page.
- CLI: `walle cluster status [--json]`; `walle check --connect` reports the mode, members, and any partition or source
  with no holder for longer than `lease_ttl * 2`.

## D12. Migration path (brief question 8) — call

- Single-container users change nothing: `mode` defaults to `single`; the new tables are created by the normal migration
  and stay empty.
- Going distributed: upgrade as usual (migrations), stop the single process, start the role Deployments with
  `cluster.mode: distributed` (the guard refuses overlap). No data moves: the log, offsets, parking and backfills are the
  same tables. Going back is the reverse. Both procedures go in Operations → Upgrades and Deployment → Kubernetes.
- Epoch continuity is covered by D3's floor rule.

## D13. Sub-plan split — call

- **12a (this plan, fully planned): coordination.** Leases and membership, `cluster.mode`, worker partition assignment,
  reader HA, observability, API and UI, multi-process tests, docs and the migration guide.
- **12b (outlined): Helm chart and the role-split topology** (D9), plus Kubernetes docs.
- **12c (outlined): per-source log namespaces** (plan 10 D7 follow-up): a source's own partition range, so a pipeline
  reads only its source's entries (no read amplification across sources) and `discard: block` stops only one source.
- **12d (outlined): JetStream `LogStore`** (D1 (b)), behind the conformance suite.

## Review record (revision 1)

A reviewer read revision 0 against the code. Findings and where they are resolved: unfenced parking writes (D14);
exactly-once sink calls outside the guard and commit timeouts treated as retryable (D4); lost partitions never handed back
(D5 `relinquish`); a fixed sink timeout livelocking slow sinks (D4, race against `lost()`); fatal errors cascading across
members (D5, D6 halt); stale reader leaders re-grabbing the slot and unfenced reader-side state writes (D6); the epoch on
switching back to single (D2, D3); per-pipeline parking maintenance (D5); exactly-once not calling `join` (D5 `claim`);
`join`'s lock-order argument (D5); the mode guard's start-up race and crash-loop (plan Task 3); in-process hooks unusable
from child processes (plan Task 7); paused-clock stall tests (plan Tasks 5, 6); the at-least-once order check being too
weak (D10, plan Task 12); single-path changes from digest, telemetry and `/readyz` (D2); live sources moving on reader
joins (D6); connection count (+3, plan Task 14).

Owner items, most important first: **D1** (Postgres first, JetStream later, Kafka on demand), **D2** (opt-in mode, single
path unchanged), **D14** (owner-fenced parking writes in both modes), **D6** (`takeover_terminate` on by default: walle's first
action on a source beyond reading), and the split itself (**D13**). Everything else is a call under the brief's constraints.

## Execution record (plan 12a, 2026-12-06)

Executed as Tasks 1 to 14 on branch `claude/plan-12-distributed-95417a`, task by task with a review after each. The
coordinator's ledger and every task report are in `.superpowers/sdd/2026-12-06-distributed-mode/`. Nothing was pushed,
tagged or released.

### Rulings

- **R1 (Task 3): the single-mode epoch floor** is read through a free function in `walle-log-sql`
  (`max_recorded_epoch(&PgPool)` over `writer_epochs` and `consumer_offsets`), not through `LeaseStore`, because single
  mode constructs no lease store. A lease epoch fences only once it is recorded in `writer_epochs` or
  `consumer_offsets` (by `claim` or a fence), which is what the floor reads; so the floor excluding lease epochs is
  correct.
- **R2 (Task 7): the multi-instance reader tests** (`reader_failover.rs`) were written and run in Task 8, after the
  distributed wiring in `run.rs` they need. Task 7 built the supervisor, the takeover policy, the audit and the unit
  tests.
- **R3 (Task 13): `--workers n` in the bench** runs n in-process worker instances with distinct instance ids; spawning
  binaries is not required. The measurement therefore includes one process's scheduler.
- **R4 (Task 6, amends D5): maintenance runs on every held partition.** D5 had `purge_oldest` and `expire_dead` run on the
  holder of partition 0. The review found that this lets the parked store grow without a bound, and pauses expiry, while
  partition 0 is halted or unheld. Every held partition runs maintenance as in single mode, with a guard check before
  each purge or expire call. `purge_oldest` is concurrency-safe and the guard bounds a stale member's calls; the cost is N
  members each running a cheap `expire_dead`, and concurrent purges can over-purge slightly (as in single mode).
- **R5 (Task 11 fix): the adoption CAS.** The review confirmed that a lease granted in the coordinator's last tick as the
  stop fired was never handed back (the consumer had exited before adopting it), so the drain renewed it for up to 20 s.
  `LeaseGuard` gained a three-state adoption flag (fresh, adopted, abandoned): a consumer calls `adopt()` before it starts
  an item; the coordinator `abandon()`s every fresh guard at shutdown and releases the lease at once, and sends no
  acquire after the stop. Exactly one of the two wins. Code that consumes guards must call `adopt()` first.
- **R6 (Task 7): the busy-slot rules.** Terminate fires only when the same pid has held the slot for `terminate_after`
  of time spent holding the lease, and the takeover state is kept across runs so a `lease_ttl` of 60 s or more still
  fires; a start is "busy" only if the source never streamed (a fatal error after streaming is not a busy slot);
  persistent busy escalates to a halt (60 s + 2 `lease_ttl`, 180 s without takeover) as a backstop.
- **R7 (Task 7): the backfill `fail` fence.** `BackfillStore::fail` takes an optional writer lease and is fenced in SQL
  (D14 precedent), so a stale leader's late `fail` cannot end the new leader's backfill; single mode passes none and is
  unchanged. `chunk_done` keeps a guard check whose residual is re-copied rows only. (Superseded on 2026-12-23: every
  write of the backfill manager is fenced; see plan 17's decisions, "Execution record".)
- **R8 (Task 4): the fence on `record_skip`** stays, as the brief and D14 list it. A missing `consumer_offsets` row is an
  accepted, unfenced write (a stale owner always has a row). The fenced statements rely on the system DB's default
  READ COMMITTED isolation; under REPEATABLE READ or SERIALIZABLE a race surfaces as a serialization error (still safe).
- **R9 (Task 5): coordinator tests live in the testkit** (core cannot depend on it); `spawn` returns a `Result`
  (`DuplicateScope`); the core records no telemetry (status and an observer trait instead, Task 9). An item whose local
  task is still stopping is not acquired again until the task acknowledges, or for `lease_ttl` at most; relinquishing a
  lost epoch applies a backoff (5 s doubling to 60 s).
- **R10 (Task 12): the mutant check.** The brief's mutant (drop the pre-deliver `check_guard`) survives the chaos test
  because the check overlaps two other defences, the loop-top `is_valid` check and the race against `guard.lost()`. With
  all three removed the test fails (24 D10 violations, all from the stalled worker). Ruled satisfied: the test catches
  stale delivery by a resumed holder, and the pre-deliver check alone is covered by the worker's leased-supervision unit
  tests.
- **R11 (Task 11 fix): the flaky e2e** `distributed_all_roles_single_process_delivers` inserted after `wait_ready` and
  `wait_held` but before the slot existed: a standby is ready by D6, and the reader lease is taken before etl creates the
  slot. The product is right; the tests now wait for `role_state: leader`. The docs say `/readyz` does not imply
  leadership.
- **R12 (final review fix wave): eight fixes in one wave**, each with a test that failed first.
  1. `assign` stranded an item under partial eligibility (quotas ignored eligibility, so the only eligible member could
     fill its quota first; readers being sticky, the source stayed unread). It now balances every item any member lists
     and gives an item still unplaced after the quota passes to its highest-scoring eligible member regardless of quota.
     Members listing different items agree on the target (same members and holders in, same answer); the coordinator
     passes the holders of every listed item. Readers stay sticky (D6). With full eligibility nothing changes.
  2. A stopping member kept its memberships while it drained, so released items idled until the drain ended. The stop
     now calls `LeaseStore::withdraw` (delete the memberships and notify, keep the leases) and the drain renews leases
     only.
  3. `ReadyFlag` keeps the role and the readiness in one atomic, so a report never pairs the leader role with a
     standby's readiness.
  4. Docs: only readers report `role_state`; readers are sticky (sources divide only at first acquisition); the
     `walle check --connect` wording.
  5. `cluster` validation requires `safety_margin >= lease_ttl / 10` and `lease_ttl - safety_margin >= 2 *
     renew_interval` (it applies whenever a `cluster` block is present, like the existing checks).
  6. A task acknowledging an epoch dropped as lost also releases that row (a no-op if someone took it), so the item does
     not wait for the row's expiry.
  7. A panic in a leased partition's run or a supervised source's run halts it (reported, lease kept, halt backoff)
     instead of ending the process; single mode still fails on a panic.
  8. The sink-call races poll `guard.lost()` first, so a holder stalled past its deadline after its guard check never
     sends the request.
  Parked: lease acquisitions within a tick stay sequential (a Tuning note says very large deployments with a remote
  system DB may need a longer `lease_ttl`).
- **Single-path additions beyond D2's list:** none. Single mode writes no lease or member rows (asserted by
  `single_mode_writes_no_cluster_rows`), adds no telemetry attributes and no `/readyz` fields.

### Deviations from the plan

- `ClusterSource` (a narrow read-only trait with a blanket impl for `LeaseStore`) instead of a `LeaseStore` reader in the
  API, because the API needs no listener (Task 10).
- `Telemetry::start_instance(config, Option<Uuid>)` next to the unchanged `start` (there is no `init`) (Task 9).
- The coordinator shares the process's `stop` token and drains for 4/5 of `shutdown_timeout`; the janitor's own token is
  cancelled after it (Task 8).
- `LeaseHandback` (release and relinquish) instead of a release closure for the worker (Task 6).

### Parked minors

From the ledger; none changes a guarantee.
- Task 1: a dead listener mid-wait returns false and errors on the next call; `ChangeToken` has no store identity.
- Task 3: an early guard row is not removed on a failure before the heartbeat spawn (up to a 30 s delay); the upsert uses
  `now()` rather than `clock_timestamp()`; two 35 s refused-start e2e tests; no same-mode stale-row unit test.
- Task 4: race tests cover `park` only (the DELETE and UPDATE forms share the CTE).
- Task 5: too-late grants have no backoff.
- Task 6: concurrent purges can over-purge slightly.
- Task 7: the streamed flag tracks the slot, not our pid (a benign halt); the non-atomic `Fenced` diagnosis is cosmetic.
- Task 8: aborting at the process deadline skips `leave` (rows expire by TTL); the 8 s dropped-run takeover bound may be
  tight on a slow host; relinquish log lines coalesce; the readers' config digest is coarse (the source descriptions).
- Task 9: `Released` is emitted when `store.release` errors; `expired_taken` is classified from a snapshot; the
  `walle.partition` span lives for the whole hold (documented).
- Task 10: the cluster card lists only existing lease rows (the assignment table covers every partition).
- Task 11: a FRESH guard lost while running waits `lease_ttl` in the pending gate before it is re-acquired; `adopt()` is
  not enforced at compile time (an `AdoptedGuard` type would). (`ReadyFlag`'s role and readiness ordering was fixed in
  R12.)
- Task 12: a duplicated D10 diagnostic, a slow exactly-once duplicate failure message, no settle before the hooks
  snapshot, a header-induced drift warning comment.
- Final: the scale-out measurement (Task 13) and the verification matrix are recorded in HANDOFF.md.


### Follow-up: delivery fencing (plan 12a-F, 2026-12-07)

The residual in D4 (a stalled holder's already-sent sink request reordering one key after a takeover) was observed on CI
(run 46774154053, `integration (15)`). Plan 12a-F (`docs/superpowers/plans/2026-12-07-delivery-fencing.md`) narrowed it as far
as walle can, without closing it: a fenced webhook body that is aborted mid-request when the lease is lost (a request whose
chunks were all approved before the freeze, e.g. any body of at most 64 KiB, can still complete late), a fence check before
each Kafka and NATS produce, and `walle-pipeline`, `walle-partition`, `walle-epoch` and a per-change `offset` for receivers
that need exact order (epochs scoped by pipeline and partition). The chaos test
now has a fencing receiver and classifies out-of-run deliveries. The experimental label was removed after the chaos test passed
on PG 15 (six runs), 17 and 19. See HANDOFF.md, "Delivery fencing (plan 12a-F)".
