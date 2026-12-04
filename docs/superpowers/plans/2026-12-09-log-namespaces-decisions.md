# Plan 12c (per-source log namespaces): decisions

Companion to `2026-12-09-log-namespaces.md`. Each entry has the question, the choice the plan makes and why. Entries
marked **owner** need the owner's answer before Phase 2; the rest are calls within the brief and the standing decisions
(reliability and consistency first, per-key order and the delivery guarantees hold, single-container mode keeps working,
safe upgrades with no data loss, minimal infrastructure, nothing added to the source DB, maintained libraries, no
benchmarks on GitHub runners, no release until the owner says).

Status: **Revision 1 (owner approval, 2026-12-09): every recommendation approved as written**, the owner items N1, N3,
N4, N5, N7, N8, N9 and N15 included. N15: the snapshot fixture runs in CI; the binary upgrade e2e is local-only (no CI
job); the Helm upgrade-across-0017 test is deferred until a published release exists (recorded in HANDOFF). This file
becomes the execution record (rulings, deferred minors) during Phase 2.

Owner items, most important first: **N1** (layout), **N4** (migration: freeze the shared range), **N5** (upgrade and
downgrade rules), **N7** (`block` per source, legacy backlog never blocks), **N8** (a namespace no pipeline reads),
**N9** (a pipeline whose source changed), **N3** (no per-source partition counts), **N15** (how the upgrade is tested).

## Facts the answers rest on

- **Partitions are ints, and the three physical log tables are keyed by them**: `log_heads (partition)`,
  `log_starts (partition)`, `log_batches (partition, start_offset)`. Every other partition-keyed table is keyed by
  something that already names one pipeline or one writer: `consumer_offsets (grp, partition)`,
  `log_floors (grp, partition)`, `writer_positions (writer, partition)`, `parked`/`discarded (pipeline, partition, ...)`,
  `log_discards (pipeline, partition, ...)`, lease names `partition:<pipeline>:<n>`, the sinks' exactly-once state
  (Kafka `transactional.id`, NATS marker) per (pipeline, partition).
- **A pipeline has exactly one source** (`pipelines[].source` is required and validated), and every writer name is
  source-specific: `reader:<source>`, `backfill:<id>` (a backfill belongs to one source).
- **Partitioning is `partition_for(group_key, n)`** (blake3, pinned by a golden test). A key's legacy partition is
  `partition_for(key, log.partitions)`.
- **Offsets are what receivers see.** Plan 12a-F made every delivery carry `walle-partition`, `walle-epoch` and a
  per-change `offset`; receivers may reject a lower epoch per (pipeline, partition) and apply by offset per key. An
  offset that went *down* for a key after an upgrade would make such a receiver drop genuine changes.
- **Migrations run with every instance stopped** in the documented procedures: single mode (one process, `Recreate`),
  Helm `hook` with `--require-stopped` and `suspend` (12b H2), and `walle migrate` per `operations/upgrades.md`. The
  downgrade guard refuses to *start* a binary on a schema with unknown migrations, but nothing stops a binary that is
  already running when a migration lands (under `auto` in a hand-made distributed setup, or `walle migrate` run by hand).
- **The worker already filters by source** (`PartitionWorker::wanted`) and commits past foreign entries, so it can read
  a shared range correctly today.
- **Retention's bound is per physical partition**: `min over groups with a row for it of max(committed, floor)`, and a
  partition no group has a row for is never trimmed (`needed.unwrap_or(start)`).
- **Read amplification today** with `S` sources of equal write rates: each pipeline reads `S` entries per useful one, so
  `S - 1` foreign entries per useful one, and the backlog and its bytes count all of them (plan 10 D6, D10).

## N1. Layout — **owner**

**Options.**
1. **Partition ranges in the existing tables.** A source's namespace is a block of physical partition numbers
   `[base, base + n)`; a key goes to `base + partition_for(key, n)`. A new table maps namespaces to ranges.
2. **A `namespace` column on every log table and index**: `log_heads (namespace, partition)`, `log_batches (namespace,
   partition, start_offset)`, and so on.
3. **Separate tables per source** (`walle.log_batches_<source>`, ...).

**Weighed.**
- *Query plans and index sizes.* (1) leaves every statement, primary key and plan exactly as measured in plans 2, 8 and
  10 (an int partition and a bigint offset). (2) adds a text column to the widest index (`log_batches`' primary key),
  to every predicate and join, and to the retention probes that plan 10 bounded carefully; the plans stay index scans
  but every index entry grows. (3) gives small indexes but needs dynamic SQL in every statement.
- *Janitor and `VACUUM`.* (1) and (2): one `log_batches` table, the plan 10 vacuum loop unchanged. (3): one vacuum per
  table, a list to keep in step with the config, and per-table autovacuum settings.
- *Offsets and epochs.* Unchanged under (1) and (2): offsets per physical partition, epochs per writer and per (group,
  partition). (3) the same.
- *Replay dedupe.* Keyed by `(writer, partition)`, and writers are per source, so no namespace is needed in the key
  under any option (N2 keys it by the logical index).
- *LISTEN/NOTIFY.* (1): the payload stays a list of partition numbers, now physical; one channel; old payloads parse.
  (2) needs a new payload format. (3) per table or a new format.
- *Adding a source* (1): one row and `n` head/start rows, no DDL. (2): the same rows. (3): DDL (create tables and
  indexes) at runtime, the cost plan 10 rejected for `DROP` partitions (`ACCESS EXCLUSIVE`, DDL on the hot path).
- *Removing a source* (1) and (2): its rows are trimmed when its groups are forgotten (N8); the range is never reused.
  (3): a `DROP TABLE` (cheap but DDL, and a decision about when it is safe).

**Recommendation: (1), partition ranges**, with `walle.log_namespaces (namespace text PK, slot int UNIQUE, base int,
partitions int, created_at)`. `base = slot * log.partitions`; slot 0 is the shared (legacy) range, so today's
partitions `0..N` keep their numbers. Slots are allocated monotonically and never reused, so a physical partition
always means the same namespace. Only the three physical tables use physical numbers; everything else keeps a
**logical** partition index `0..N` (N2), which is why leases, parking, exactly-once state, `log_floors`,
`writer_positions`, `log_discards` and the delivery headers need no change. The namespace id is the source id (already
validated: 1 to 28 lowercase letters, digits or underscores); the shared range's id is the empty string, shown as
`shared`.

## N2. A namespace partition continues its legacy partition's stream — call

Logical partition `i` of source `S` is one stream: the shared partition `i` up to its frozen end `E_i` (N4), then the
physical partition `base_S + i` from `E_i` on. The namespace partition is created with `next_offset = E_i` and
`next_byte = legacy next_byte(i)`, and `log_starts = E_i`.

Consequences, all deliberate:
- **One committed offset per (group, logical partition).** `consumer_offsets (grp, i)` covers both segments; epoch
  fencing, `claim`, owner-fenced parking (D14) and `log_floors` stay on that one row.
- **Offsets never go down for a key** across the upgrade, so 12a-F's `offset` stays monotone per key and an
  apply-by-offset receiver keeps working; `walle-partition` stays the logical index, so epoch scoping per (pipeline,
  partition) is unchanged.
- **Exactly-once needs no change.** *K* and *W* are stream offsets; the sink's per-partition state keeps meaning the
  same thing.
- **Backlog arithmetic needs no change.** Entries `= head(base+i) - max(committed, floor)` and bytes `= next_byte -
  start_byte(first batch)` hold whether the first batch is in the shared segment or the namespace.
- **Replay dedupe continues.** `writer_positions (writer, i)` keeps the logical index; a reader replaying after the
  upgrade dedupes against what it appended to the shared range before it.
- **Parked runs keep their key.** A key maps to the same logical partition before and after, so parked and dead
  changes in `walle.parked (pipeline, partition, ...)` keep blocking the right key. (`log_offset` stays unique per
  (pipeline, partition), since a pipeline has one source.)

The cost: below `E_i` a namespace's stream still holds every source's entries (the shared segment), which the worker
filters as it does today. That read amplification is paid once, while draining.

## N3. Per-source partition counts and repartitioning — **owner**

**Recommendation: out of scope.** Every namespace has `log.partitions` partitions, the count the log was created with
(today's rule: a different count fails at start). N2 depends on it: a key's logical partition must be the same in the
shared range and in its namespace. `log_namespaces.partitions` stores the count per namespace, so a later plan can let a
*new* source with no entries in the shared range choose its own (`sources[].log.partitions`) without a schema change.
Repartitioning an existing namespace stays unsupported (it would reshuffle keys and break per-key order across the
change); the docs say so.

## N4. Migration from the shared log: freeze it — **owner**

**Recommendation.** Migration `0017_log_namespaces` freezes the shared range instead of recording a boundary per
pipeline:
- It records each shared partition's head in `walle.log_legacy (partition PK, end_offset, end_byte)` (`E_i` and the
  byte count). A fresh install records zeros (written by `init_meta` with the head rows).
- It installs `log_heads_frozen`, a `BEFORE UPDATE` row trigger on `walle.log_heads` with a constant
  `WHEN (OLD.partition < N)` clause, which raises for any change of a shared partition's head. The `WHEN` clause is
  evaluated without calling PL/pgSQL, so appends to namespace partitions pay one comparison. Any binary that is still
  running the shared-log code gets an error on its next append; its source position is not acknowledged, so nothing is
  lost (it replays into the namespace once it runs the new code).
- New appends go only to namespaces, created on first use (N13 `open`).
- Workers drain per logical partition, not per pipeline: a read below `E_i` comes from the shared partition, a read at
  or above it from the namespace. A key's shared entries all precede its namespace entries in its one stream (nothing
  is appended to the shared range after the freeze), so per-key order holds without any barrier between partitions.

**How each piece of state survives** (tests in Tasks 3, 5, 12):
- *Per-key order:* one stream per (key, logical partition), above.
- *Exactly-once (Kafka, NATS):* *K*/*W* are stream offsets (N2); the first namespace transaction carries
  `SinkCommit { next }` above `E_i` like any other.
- *Delivery-fencing offsets:* monotone per key (N2); epochs come from the unchanged lease names.
- *Parked and DLQ entries:* rows keyed by (pipeline, logical partition, offset) are untouched; their redelivery is not
  read from the log (parked rows are copies).
- *Backfills in flight:* a backfill resumes after the restart with the same writer `backfill:<id>`; its dedupe row
  `(writer, i)` continues; its remaining chunks go to the namespace (N11).
- *Orphan groups:* rows in `consumer_offsets` with a NULL namespace (N6) hold back every partition until adopted or
  forgotten; `log_orphans` is unchanged.
- *Discard records:* `log_discards` keeps the logical partition and stream offsets; existing rows stay valid. A new
  nullable `namespace` column is filled for new rows.
- *Floors:* stream offsets on the same (grp, i) row, still valid.

**Alternatives.** (a) Keep appending to the shared range until each pipeline drains and switch per pipeline at a
recorded boundary: it needs a switch protocol between readers and workers across processes and a window where a source
writes to both, and gains nothing, since the freeze happens while everything is stopped. (b) Copy the shared range
into namespaces in the migration: a rewrite of every retained batch (decode, split by source, re-encode) inside a
migration, with offsets renumbered, which breaks N2's monotone offsets.

## N5. Upgrade, rolling upgrade, downgrade — **owner**

- **Single mode:** `auto` migrates at start; the old process is already gone. No action needed.
- **Helm (12b):** a pending migration makes the hook's `walle migrate --require-stopped` refuse while old pods run, so
  the documented `suspend` procedure applies, as for every migration. No chart change.
- **`auto` with other instances alive** (a hand-made distributed setup): **recommended: refuse to apply 0017** when any
  instance heartbeat is younger than 30 s (the `--require-stopped` check, applied automatically to this migration
  only), with an error naming the stop procedure. Even without it, the trigger (N4) fences old readers; but an old
  worker holding a partition would sit at `E_i` waiting on a range that never grows, delaying that partition until it
  is replaced, so a refusal is the clearer behaviour.
- **Downgrade: refused.** An older binary does not start (the downgrade guard sees 0017 as unknown). If one is already
  running, the trigger stops its appends, and its commits on a partition whose stream is past `E_i` fail with
  `OffsetOutOfRange`/`CommitRegression` (it reads only the shared range). The way back is restoring the backup taken in
  the upgrade procedure; namespace entries written since are lost with it (and replayed from the sources' slots where
  they still hold the WAL). The docs say this plainly.

## N6. Retention per namespace — call

- **Trim bound of a namespace partition `base_S + i`:** `min over groups whose namespace is S of max(committed, floor)`
  on `(grp, i)`; a group still below `E_i` holds the namespace at its start (nothing to trim).
- **Trim bound of a shared partition `i`:** `min over every group with a row (grp, i) of least(max(committed, floor),
  E_i)`. Once every group is past `E_i` the shared partition is trimmed to empty and costs nothing more.
- **Groups with no namespace yet** (rows written before 0017 whose pipeline has not run since): they hold back every
  partition with their logical index, shared and namespace, until their first `join`/`claim` adopts their pipeline's
  source, or `orphan_grace` forgets them. Without this, a pipeline whose worker starts later than its source's reader
  could have namespace entries trimmed before it reads them.
- **`keep`, `batch`, `interval`, `vacuum_every`** are unchanged and global; the trim loop iterates physical partitions
  from `log_namespaces`.
- **`walle.log_starts`** gains the namespace partitions' rows (created with the namespace); **`walle.log_discards`**
  gains a nullable `namespace` column; **orphans** are unchanged (per group).

## N7. Limits and `block` per source — **owner**

- **Limits stay per pipeline** (plan 10 D6), measured on the whole stream backlog (shared remainder plus namespace),
  because that is what the pipeline still has to read and what the system DB holds for it.
- **`block` holds only the pipeline's own source.** The `AppendGate` carries a map `source -> Blocked`; a reader's and
  its backfills' emitters wait only on their source's entry. This bounds the log now: a namespace is filled only by its
  own source. Closes plan 10 D7's follow-up.
- **The shared remainder never triggers `block`.** `block` is judged on the namespace part of the backlog
  (`head - max(committed, floor, E_i)`): stopping a source cannot shrink the frozen range, and a pipeline with a large
  backlog at upgrade time would otherwise stop its source while it drains. It still counts for `discard: old` (floors
  may cut the shared remainder, recorded as today) and in every report.
- **Alternative:** judge `block` on the whole backlog (simpler, one number) and accept that a large pre-upgrade
  backlog can hold a source until drained.

## N8. A namespace no pipeline reads — **owner**

A source with no pipeline (allowed by the config), or whose pipelines were all removed and forgotten, has a namespace
with no group. Plan 10's rule (no group, nothing trimmed) would let it grow without bound; today the shared partitions
hid this because other pipelines' commits trimmed past its entries.

**Recommendation:** treat it as an *unconsumed namespace* under the default `log.backlog`, measured from its log start:
under `block` its reader waits at the limit (10 GiB by default) and the status pages name it; under `discard: old` the
janitor trims it from the front to the limit and records a discard with an empty pipeline and its namespace. A new
pipeline then starts at the log start as plan 10 D5 says. `walle check` warns about a source with no pipeline.
**Alternatives:** refuse a source with no pipeline at config load (a breaking change), or trim it to the head every tick
(a pipeline added minutes later would miss everything the reader appended meanwhile, including on a fresh install where
the reader process starts before the workers).

## N9. A pipeline whose source changed — **owner**

Today, re-pointing a pipeline at another source keeps its offsets and simply filters differently. With namespaces its
committed offset belongs to the old source's stream. **Recommendation:** `join` and `claim` record the namespace on
`consumer_offsets` (NULL rows adopt it), and refuse a group whose stored namespace differs with a new
`LogError::NamespaceMismatch { group, stored, requested }`; the worker reports it as fatal for the partition and
`walle check --connect` flags it before start. The fix is `walle log forget-group <id>` (the pipeline restarts at its new
source's log start) or a new pipeline id. **Alternative:** silently reset the group to the new source's log start (data
the old offset meant is not lost, but the move is invisible).

## N10. Distributed mode — call

- **Scopes and lease names stay per pipeline:** `workers:<pipeline>` with items `0..N`, leases `partition:<pipeline>:<i>`,
  `reader:<source>`. A pipeline reads one namespace and its logical partitions are the same `0..N`, so nothing in the
  coordinator, `assign`, guards or the scope list changes, and epochs continue across the upgrade.
- **`claim`** fences the same `(grp, i)` row; it additionally adopts or checks the namespace (N9).
- **Tests:** the existing handover and chaos suites run unchanged (they prove the stream view is transparent); the chaos
  test gains a second source and an isolation check (Task 12).

## N11. Backfills — call

The backfill emitter opens its source's namespace like the reader's. Writer `backfill:<id>` keeps its dedupe rows keyed
by logical partition, so a backfill in flight at the upgrade resumes without duplicates; the reconciler and backfill
positions (`walle.backfills`) do not involve the log layout. A backfill of source `S` waits on `S`'s gate only.

## N12. Visibility — call

- **Metrics:** `walle.log.size`, `walle.log.entries`, `walle.log.age` gain a `namespace` attribute (the source id,
  `shared` for the legacy range); a new `walle.log.blocked{source}` gauge (1 while that source's appends are held).
  `walle.backlog.*` stay per pipeline and gain `walle.backlog.shared.changes` (the shared remainder).
- **API:** `GET /api/v1/log` returns `namespaces: [{ id, partitions, size, entries, oldest, blocked }]` plus the
  existing totals; `SourceStatus.blocked` is now only that source's block; `PipelineStatus.backlog` gains
  `shared_changes`. `openapi.json` regenerated.
- **UI:** the overview log card lists namespaces; the source card shows its own block; the pipeline backlog panel
  shows the shared remainder while it drains.
- **CLI:** `walle log status` groups partitions by namespace and shows each group's namespace; `walle check --connect`
  reports a NamespaceMismatch, an unconsumed namespace and a source with no pipeline; `walle describe` prints the
  namespace of each source.

## N13. Trait shape — call

`LogStore` keeps its per-partition methods, with logical partitions. A new core trait opens views:

```rust
#[async_trait]
pub trait LogNamespaces: Send + Sync {
    /// The view of `namespace`'s streams (creating the namespace on first use); `partitions()` is the per-namespace count.
    async fn open(&self, namespace: &SourceId) -> Result<Arc<dyn LogStore>, LogError>;
    /// Every namespace, the shared range included.
    async fn namespaces(&self) -> Result<Vec<Namespace>, LogError>;
}
```

`PgLog` and `MemoryLog` implement `LogNamespaces` and no longer implement `LogStore` directly, so every caller has to
pick a namespace (the compiler finds them all). `MeteredLog` and the test `WrapLog` hook wrap views. The existing
`log_conformance` suite runs per view unchanged; a new `namespace_conformance` adds isolation and the shared-segment
rules. This keeps 12d's JetStream backend free to map namespaces to streams or subjects.

## N14. Wakeups — call

Same `walle_log` channel and payload (physical partition numbers, so older payloads still parse); a process's wakeups
become a map from physical partition to `Notify`, created on demand, because namespaces appear at runtime in other
processes. `wait_for` below `E_i` returns at once (the shared segment never grows).

## N15. Testing the upgrade — **owner**

- **Fixture from main (recommended, in CI):** `scripts/shared-log-fixture.sh` builds walle at the current `main` commit
  (`22a8d1d` at planning time) in a temporary worktree, runs it against throwaway Postgres containers with two sources
  and webhook pipelines (one with a dead-parked key, one paused), a backfill stopped mid-way, a `discard: old` pipeline with a discard record, and an orphan group, then `pg_dump`s schema
  `walle` (and the etl schema) to `crates/log-sql/tests/fixtures/shared-log-0016.sql.gz`. Tests restore it, migrate and
  check every table and invariant (Task 3). The script is run once in Phase 2; the fixture is committed (expected well
  under 1 MB compressed).
- **Binary upgrade e2e (recommended local-only, `#[ignore]` and skipped without `WALLE_OLD_BIN`):** the old binary
  (built by `just old-bin <rev>`) runs with live writes on two sources, is stopped mid-stream, the new binary migrates
  and continues; the test checks per-key order, no loss, exactly-once and monotone offsets across the switch. **Owner:**
  also a CI job (`upgrade-e2e` in `docker.yml`, building the old binary with a cache keyed by its commit, `main` and
  weekly only)? It costs a second release build (several minutes cold).
- **helm-e2e:** unchanged. An upgrade-across-0017 variant needs the previous image, which CI does not publish;
  recommended deferred until images are published on tags.

## N16. Read amplification measurement — call

Measured in Phase 2 with `walle-bench --sources <k>` (rows read by workers against rows delivered, and delivered
rows/s, shared layout vs namespaces) only if the 1-minute load is under 6; at planning time it was 12 to 33, so the
plan expects to record it as deferred with the analytic figure (`S - 1` foreign entries per useful one today, 0 after
the drain).

## N17. Docs — call

`concepts/internal-log.md` (namespaces, logical partitions, the shared range), `concepts/retention.md` (per namespace;
unconsumed namespaces; `block` per source), `concepts/scaling.md` (pipelines read one namespace), `operations/upgrades.md`
(0017: stop everything, no downgrade, the drain), `limitations.md` (remove "block stops every source"; add "partition
count fixed per log"), `operations/monitoring.md` (the `namespace` attribute), `reference/configuration` and `cli`;
HANDOFF gets a plan 12c section.

## Execution record (plan 12c, 2026-12-09)

Executed as Tasks 1 to 11 on branch `claude/plan-12c-namespaces-84b2a5` (commits `d309924` to the Task 11 docs commit),
task by task with a review after each. The ledger (`progress.md`), every task brief and report are in
`.superpowers/sdd/2026-12-09-log-namespaces/`. Nothing was pushed, tagged or released. HANDOFF.md, "Log namespaces (plan
12c)", has the design summary, suites, measurements and verification.

### Rulings

- **R1 (Task 1): `PgLog` kept `impl LogStore` during Task 1**, PG test callers passing the root as their own view; Task 2
  removed it and moved callers to `open`. Kept Task 1 compiling. Cost if wrong: none, Task 2 did the move anyway.
- **R2 (Task 1): `MemoryLog` implements `LogNamespaces` and `LogRetention` and keeps `impl LogStore`** as the view of a
  default namespace `MemoryLog::DEFAULT_NAMESPACE = "test"` (a test-only convenience; N13's "the compiler finds every
  caller" concerns the production `PgLog`). Avoided rewriting 33 test files. Cost if wrong: a test could mix the default
  namespace and opened views; the conformance tests use `open` explicitly.
- **R3 (Task 1): the janitor published a `BlockMap` mapping every configured source to the same `Blocked`** (plan 10 D7's
  behaviour, unchanged) until Task 5 made it per source; readiness reports the map. Cost if wrong: none.
- **R4 (Task 2): `seed_shared_range` lives in `walle_log_sql::testing`**, behind a new cargo feature `testing` (off by
  default), enabled by the dev-dependencies that need it. Cost if wrong: a feature name change.
- **R5 (Task 4): the janitor passed `None` for `unconsumed_to`** until Task 5 filled it. Cost if wrong: none.
- **R6 (Task 2): Task 2's interim gaps were accepted** (`discard: old` raising no floors for namespace data until Task 4;
  API lag and tail on the first source's view until Task 7; usage and `log status` listing physical partitions until
  Tasks 4 and 7), since the branch is squash-merged and each gap had an owning task. Cost if wrong: an intermediate
  commit fails one ignored e2e.
- **R7 (Task 6): `RunHooks::append_gate` stays `Option<AppendGate>`** (Task 5's shape) instead of the plan's
  `(Sender, AppendGate)` tuple: `run` never uses a test's sender. Cost if wrong: a mechanical signature change.
- **R8 (Task 11): Task 11 runs only the fast checks** (`just ci`, `cargo deny`, MSRV check, `ui-check`, `docs-check`,
  `helm-check`); the PG 15/17/19 ignored suites, the upgrade e2e and helm-e2e run once, after the final whole-branch
  review's fix wave, on the final code. Avoids running about an hour of suites twice. Cost if wrong: none (they still run
  before handing back).
- **R9: the sdd folder is kept** after finishing (the skill says delete it), because HANDOFF cites each plan's sdd folder
  as its execution record. Cost if wrong: a git-ignored folder lingers.
- **R10: stop before merging** (owner); the finishing skill's merge options are not taken, the coordinator squash-merges.

### Deviations from the plan

- Task 6: `RequiresStopped` carries `hostnames` besides `version`; `WrapLog`/`LogLayer` take the source id
  (`Fn(&SourceId, Arc<dyn LogStore>)`) to wrap each view knowingly.
- Task 7: split into six commits by layer (one planned); `BlockedView.sources` added so an unconsumed namespace's block
  (no pipeline) still names its source; the flat `LogStatus.partitions` kept beside `namespaces[].partitions`.
- Task 9: the e2e pauses both pipelines before the stop, so the new binary provably drains a shared backlog.
- Task 10: measured, not deferred (every run started with the 1-minute load under 6).
- Task 11: N5's "namespace entries written since are lost ... and replayed from the sources' slots" is not written in
  the docs: a logical slot does not move back, so a restore after the new version ran loses what it read since. The
  docs say to decide before the start, or roll forward.

### Parked minors

From the ledger; none changes a guarantee.
- Task 1: `debug_assert` on non-empty sources in the janitor (Task 5 rewrote it); `Blocked::merge` re-sorts reasons
  (cosmetic); a vestigial `MemoryLog::check`.
- Task 2: no PG test of the cross-namespace trim bound (Task 4 owned it); `trim`/`oldest_batches` on an unknown physical
  partition give vague errors; `group_usage!` skew below `E_i` (Task 4 owned it); the ~90-line `NoSources` dummy (Task 7
  removed it); the shared-open conformance check asserts only `is_err`; doc lines over the wrap width in `postgres.rs`.
- Task 3: the fixture script writes the dump in place (non-atomic); `restore_gzip` joins the writer before the status
  check and the `sh` pipe lacks `pipefail`; `expected.json` is reference-only (the README should say so); an lsn wrap
  nit, an unneeded `NEXT_DB`, a stale `$SRC`; mostly row-count checks.
- Task 4: an unknown namespace in `oldest_batches` failed the whole discard pass (Task 5 made it skip and warn per
  group); an extra round trip for `base` in `oldest_batches`; no test of a NULL row below `E_0` holding the shared range;
  `MemoryLog::default_physical` not `doc(hidden)`.
- Task 5: an unconsumed-namespace discard is recorded after its trim, so a crash between them loses the record, and `?`
  on `record_skip` ends the tick (proper fix: record in the trim's transaction; for the final review to triage);
  `discard_warned` is never pruned; the "stays bounded" check is eventual, not continuous.
- Task 6: the foreign-entry test is fresh-install only (the seeded test covers the shared range through deliveries).
  Carried to Task 7 and fixed there: the guard's 30 s wait after an ungraceful stop, the guard race between processes
  starting together, the `shared_end` default hiding non-delegating wrappers.
- Task 7: the UI's merged block banner can misattribute when several sources are blocked; the API opens (creates) every
  source's namespace at start, so `describe --connect`'s "not created yet" is rarely seen; no test of the
  `namespace_findings` Fail for an unconsumed namespace or `UnconsumedView.state = blocking`, and a fixture holds an idle
  namespace under `discard: old` (an impossible state); the duplicate check warns for a source with no pipeline and
  names a removed source "source X"; the UI's unconsumed limit text uses only `max_bytes`.
- Task 8: the `exactly_once` group is not proven to move mid-drain in `handover_across_the_shared_end` (only the kill is
  guarded against a finished drain); a possible rare flake in `retention_chaos`'s window check (a janitor restart
  flicker against `a_appended <= 80`); the `pg_stat_activity` probe counts every backend; `read_changes` duplicated.
- Task 9: the `pb` count is not re-read after the pause; `pa_new_shared > 0` is a weak floor; SIGTERM with paused
  pipelines exercises no in-flight replay across the switch; a stale `target/old-bin` directory breaks the next run.
  Pre-existing: `cargo clippy -p walle --tests --no-default-features` flags an unused import in `tests/e2e.rs` (CI does
  not run that combination).
- Task 10: a NaN `log_secs` makes `rate()` print a huge rows/s instead of NaN; a long unwrapped line in `write_rows`.
- Task 11: `pipeline-blocked-light.png` still shows the pre-12c "every source" wording (`just screenshots`).
