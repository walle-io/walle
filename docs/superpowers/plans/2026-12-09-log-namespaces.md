# walle Per-Source Log Namespaces (plan 12c) Implementation Plan

> **Revision 1 (owner approval, 2026-12-09):** every recommended answer approved as written (N1 to N17), including the
> owner items N1, N3, N4, N5, N7, N8, N9 and N15 (N15: the snapshot fixture runs in CI, the binary upgrade e2e stays
> local-only, the Helm upgrade-across-0017 test is deferred until a published release exists; recorded in HANDOFF).
> Task 10's measurement runs only on a quiet host, otherwise it is recorded as deferred. Phase 2 executes with
> subagent-driven development and stops before merging.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A source's changes go to its own log namespace: a pipeline reads only its source's entries, retention and
backlog limits apply per namespace, and `discard: block` stops only the source whose pipelines are over their limit
(plan 10 D7's follow-up).

**Architecture:** A namespace is a block of physical partition numbers `[slot * N, slot * N + N)` in the existing
`log_heads`/`log_starts`/`log_batches` tables (N1), recorded in `walle.log_namespaces`; slot 0 is today's shared range.
Migration 0017 freezes the shared range at its heads `E_i` (N4) and a trigger refuses any later append to it. Logical
partition `i` of source `S` is one stream: the shared partition `i` below `E_i`, then physical partition `base_S + i`,
created at `E_i` with the shared partition's byte count (N2), so offsets, bytes, epochs, consumer offsets, floors, dedupe
rows, parked rows, lease names and exactly-once state keep their meaning and only the three physical tables learn about
namespaces. A new core trait `LogNamespaces::open(source)` returns a `LogStore` view with logical partitions (N13);
readers, backfills, workers, the sampler and the API tail use views. The janitor trims per physical partition with
per-namespace bounds (N6) and publishes the block state per source (N7).

**Tech Stack:** the existing workspace (Rust 1.100, MSRV 1.95, edition 2024, sqlx 0.8 on Postgres 15–19, tokio,
OpenTelemetry, axum + utoipa, React 19 UI, Starlight docs). **No new crates.**

**Spec:** the plan 12c brief from the coordinating session, the decisions file, and:
- `docs/superpowers/plans/2026-12-06-distributed-mode.md` ("12c (outline)"), `2026-12-04-log-retention-decisions.md`
  (D5, D6, D7, D9, D10, D4's execution ruling).
- `HANDOFF.md`: "Internal log: `LogStore` trait", "Log retention (plan 10)", "Distributed mode (plan 12a)", "Delivery
  fencing (plan 12a-F)", "Helm chart (plan 12b)".
- Code: `crates/core/src/{log,emit,retention,health,partition}.rs`, `crates/log-sql/src/{postgres,retention,parking}.rs`,
  `crates/log-sql/migrations/{0001,0002,0015}*.sql`, `crates/testkit/src/{memory_log,log_conformance,retention_conformance}.rs`,
  `crates/worker/src/{lib,partition}.rs`, `crates/worker/src/partition/exactly_once.rs`,
  `crates/bin/walle/src/{run,janitor,migrate,log_cmd,check,describe,sampler,reader_ha,backfill}.rs`,
  `crates/telemetry/src/{metered_log,instruments}.rs`, `crates/api/src/{status,tail,dto}.rs`, `ui/src/pages/{overview,pipeline}`.

## Global Constraints

- Rust 1.100 toolchain, MSRV 1.95, edition 2024, `unsafe_code` forbidden. `just ci` (fmt, clippy `-D warnings`, tests)
  stays green after every task.
- Docker tests are `#[ignore]` and use `WALLE_TEST_PG`. CI runs Postgres 15–19.
- **Nothing is added to a source database.**
- **Single mode keeps working** with no new configuration: a config that worked before 0017 works after it, and
  `cluster.mode: single` has no new process, task or connection beyond the namespace rows.
- **Per-key order and the three delivery guarantees hold across the upgrade and after it.** Offsets seen by sinks and
  receivers never go down for a key (N2).
- **No data loss on upgrade.** Every entry retained in the shared range at the upgrade is delivered to every pipeline
  whose source wrote it, exactly as before (filters aside).
- Migrations are forward-only, numbered `0017_log_namespaces.sql`. The downgrade guard, `walle migrate`,
  `--require-stopped` and the Helm hook keep working. A binary that predates 0017 never appends after it (N4 trigger).
- `log.partitions` stays global and fixed at log creation (N3). `discard` stays `block | old`.
- Every new state lives in schema `walle` of the system DB.
- Prefer maintained crates. No new dependency without a decision entry.
- No benchmarks on GitHub runners; no release tag or version bump.
- Commits use the repo's configured noreply email and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  Never reference other organizations or unrelated projects.
- Docs go to the site (`site/src/content/docs/`); the README stays short.

## Review Focus

1. **A pipeline whose worker starts after its source's reader, right after the upgrade.** Its `consumer_offsets` rows
   still have a NULL namespace; the janitor must not trim the namespace partitions under it. Test:
   `unadopted_group_holds_every_namespace` (Task 4).
2. **A key whose last shared entry is parked dead and whose next change lands in the namespace.** The new change must
   park behind the dead one (same logical partition), never overtake it. Test:
   `dead_key_in_shared_range_blocks_its_namespace_changes` (Task 6).
3. **A reader replaying after the upgrade** (slot confirmed position behind what it appended to the shared range). The
   replayed changes must be deduplicated, not appended again to the namespace. Test:
   `replay_after_upgrade_is_deduplicated_across_the_freeze` (Task 2) and the fixture test (Task 3).
4. **An `exactly_once` partition crossing `E_i`.** The transaction that crosses must not deliver a shared entry twice or
   skip the first namespace entry, including when the crossing batch is empty after the source filter. Test:
   `eos_partition_crosses_the_shared_end_exactly_once` (Task 6).
5. **A pre-0017 process still running when 0017 lands.** Its appends must fail, not land in the frozen range. Test:
   `frozen_shared_range_refuses_appends` (Task 2).
6. **A source with no pipeline.** Its namespace must be bounded by the default limits, not grow forever, and must not
   block another source. Test: `unconsumed_namespace_is_bounded` (Task 5).

---

## File Structure

- `crates/core/src/log.rs`: `Namespace`, `LogNamespaces`, `LogError::NamespaceMismatch`, `SHARED_NAMESPACE`.
- `crates/core/src/emit.rs`: `BlockMap`, `AppendGate` per source.
- `crates/core/src/retention.rs`: namespace fields on `PartitionUsage`, `GroupUsage`, `BacklogState`, `Discard`; the
  per-source block evaluation.
- `crates/log-sql/migrations/0017_log_namespaces.sql` (new).
- `crates/log-sql/src/namespace.rs` (new): `PgNamespace`, the `LogStore` view. `crates/log-sql/src/postgres.rs`:
  `LogNamespaces for PgLog`, wakeup map, `init_meta`. `crates/log-sql/src/retention.rs`: per-namespace usage and trims.
- `crates/testkit/src/memory_log.rs` (namespaces), `crates/testkit/src/namespace_conformance.rs` (new),
  `log_conformance.rs`, `retention_conformance.rs` (run per view).
- `crates/log-sql/tests/{namespaces_postgres.rs,shared_log_upgrade.rs}` (new), `tests/fixtures/shared-log-0016.sql.gz`
  (new), `scripts/shared-log-fixture.sh` (new).
- `crates/telemetry/src/metered_log.rs` (wraps views), `instruments.rs` (attributes).
- `crates/worker/src/partition.rs` (`NamespaceMismatch` is fatal for the partition).
- `crates/bin/walle/src/{run,janitor,migrate,sampler,log_cmd,check,describe,backfill,reader_ha}.rs`.
- `crates/api/src/{status,tail,dto}.rs`, `openapi.json`; `ui/src/pages/overview/log-card.tsx`, the source card,
  `ui/src/pages/pipeline/backlog-panel.tsx`.
- `crates/bin/walle/tests/{namespaces.rs,upgrade_e2e.rs}` (new), `distributed_chaos.rs`, `retention_chaos.rs`;
  `justfile` (`old-bin`); `bench/` (`--sources`).
- `site/src/content/docs/{concepts/internal-log.md,concepts/retention.md,concepts/scaling.md,operations/upgrades.md,
  operations/monitoring.md,limitations.md,reference/*}`; `HANDOFF.md`.

---

### Task 1: Core namespace types, the memory log and the conformance suites

**Files:**
- Modify: `crates/core/src/log.rs`, `crates/core/src/emit.rs`, `crates/core/src/health.rs`
- Modify: `crates/testkit/src/memory_log.rs`, `log_conformance.rs`, `lib.rs`
- Create: `crates/testkit/src/namespace_conformance.rs`

**Interfaces:**
- Produces (in `walle_core::log`):
  - `pub const SHARED_NAMESPACE: &str = "";` (displayed as `shared`).
  - `pub struct Namespace { pub id: String, pub base: u32, pub partitions: u32 }` with `fn physical(&self, i: u32) -> u32`.
  - `#[async_trait] pub trait LogNamespaces: Send + Sync { async fn open(&self, namespace: &SourceId) -> Result<Arc<dyn LogStore>, LogError>; async fn namespaces(&self) -> Result<Vec<Namespace>, LogError>; fn partitions(&self) -> u32; }` (`open` creates the namespace on first use and is idempotent; opening `SHARED_NAMESPACE` is an error).
  - `LogError::NamespaceMismatch { group: String, partition: u32, stored: String, requested: String }`.
  - `LogStore` docs: partitions are logical; below `shared_end(i)` a view's stream holds the shared range's entries of every source; offsets start at 0 per logical partition and are contiguous across the shared end. New provided method `async fn shared_end(&self, partition: u32) -> Result<Offset, LogError>` (default `Ok(Offset(0))`).
  - `join` and `claim` record the view's namespace on the group's row when it has none, and fail with `NamespaceMismatch` when it has another.
- Produces (in `walle_core::emit`): `pub type BlockMap = BTreeMap<SourceId, Blocked>;` `AppendGate::channel() -> (watch::Sender<BlockMap>, AppendGate)` (unscoped), `AppendGate::for_source(&self, source: &SourceId) -> AppendGate`; `blocked()` and `wait_open()` look only at the gate's source (an unscoped gate: any entry). `Readiness::watch_blocked` reports the whole map.
- Produces (in `walle_testkit`): `MemoryLog::new(partitions)` implements `LogNamespaces` + `LogRetention` (not `LogStore`); `MemoryLog::with_shared(partitions, entries: Vec<(u32, Change)>) -> MemoryLog` builds a frozen shared range for tests; `namespace_conformance::run_all<L: LogNamespaces>(make: impl AsyncFn(u32) -> L)`; `log_conformance::run_all` takes `make` returning a view (callers pass `|n| async { MemoryLog::new(n).open(&src("a")).await.unwrap() }`).

- [ ] **Step 1: Write the failing tests** in `namespace_conformance.rs`, each generic over `L: LogNamespaces` and run for `MemoryLog` from `crates/testkit/tests/memory_namespaces.rs`:
  - `views_are_isolated`: append to `a` partition 0, `b.read(0, 0, 10)` is empty and `b.end(0) == a_start`; `a.read` returns the entry.
  - `open_is_idempotent_and_listed`: `open(a)` twice returns views on the same stream; `namespaces()` lists `shared`, `a` with distinct bases, `base % partitions == 0`, slots never reused after `open(b)`.
  - `stream_continues_after_the_shared_end`: with `with_shared(2, [(0, change_of("a")), (0, change_of("b"))])`, view `a`: `shared_end(0) == 2`, `read(0, 0, 10)` returns both shared entries (offsets 0, 1, both sources), an append to `a` partition 0 gets offset 2, `end(0) == 3`.
  - `read_never_mixes_segments`: a read from 1 with `max 10` returns only offset 1; the next read from 2 returns the namespace entries.
  - `join_starts_at_the_stream_start`: a new group on `a` joins at the shared start when the shared partition still holds entries, at `E_i` when it was trimmed to empty.
  - `namespace_mismatch_is_refused`: group `g` claims on `a`, then `b.claim(g, ..)` fails with `NamespaceMismatch { stored: "a", requested: "b", .. }` and records nothing.
  - `replay_dedupe_spans_the_shared_end`: writer `reader:a` appended at position P to the shared range (fixture), the view `a` append of positions `<= P` skips them.
- [ ] **Step 2:** `cargo test -p walle-testkit --test memory_namespaces` fails (types missing).
- [ ] **Step 3:** Add the core types and trait; implement them in `MemoryLog` (a `BTreeMap<String, Namespace>`, physical partitions in one map keyed by physical id, consumer rows keyed by `(group, logical)` with `Option<String>` namespace). Change `AppendGate` to the map form; update `health.rs` and its tests.
- [ ] **Step 4:** Make `log_conformance::run_all` and `retention_conformance::run_all` take views (`retention_conformance` takes `make: impl AsyncFn(u32) -> (L, Arc<dyn LogStore>)` where `L: LogRetention` is the root); fix every caller in the workspace mechanically.
- [ ] **Step 5:** Add `AppendGate` tests in `emit.rs`: `gate_for_source_ignores_other_sources` (blocking `b` leaves `a`'s `wait_open` immediate; blocking `a` holds it until removed), `unscoped_gate_reports_any_block`.
- [ ] **Step 6:** `just ci` green.
- [ ] **Step 7: Commit** `feat(core): log namespaces and per-source append gates (plan 12c)`.

### Task 2: Migration 0017 and the Postgres namespace view

**Files:**
- Create: `crates/log-sql/migrations/0017_log_namespaces.sql`, `crates/log-sql/src/namespace.rs`
- Modify: `crates/log-sql/src/postgres.rs`, `crates/log-sql/src/lib.rs`
- Test: `crates/log-sql/tests/namespaces_postgres.rs`, `crates/log-sql/tests/conformance_postgres.rs`, `migrations.rs`

**Interfaces:**
- Consumes: Task 1's `LogNamespaces`, `Namespace`, `NamespaceMismatch`, `shared_end`.
- Produces: `impl LogNamespaces for PgLog`; `pub struct PgNamespace` (`impl LogStore`), created by `open`; `PgLog` no longer implements `LogStore`.
- Produces (test support, `walle_log_sql::testing`, behind the existing test-support feature): `pub async fn seed_shared_range(url: &str, partitions: u32, appends: &[(String /* writer */, u32, Vec<Change>)]) -> Result<(), LogError>`: applies migrations up to 0016 only, writes the appends with the 0016 statements (head, batch, `writer_positions`), and leaves 0017 unapplied, so the caller's next `PgLog::connect` performs the upgrade. Tasks 3, 6 and 8 use it.

Migration 0017 (exact contents decided here):
- `walle.log_namespaces (namespace text PRIMARY KEY, slot int NOT NULL UNIQUE CHECK (slot >= 0), base int NOT NULL, partitions int NOT NULL CHECK (partitions > 0), created_at timestamptz NOT NULL DEFAULT now())`; for an existing log, the row `('', 0, 0, log_meta.partitions)`.
- `walle.log_legacy (partition int PRIMARY KEY, end_offset bigint NOT NULL, end_byte bigint NOT NULL)` filled from `log_heads` for an existing log.
- `ALTER TABLE walle.consumer_offsets ADD COLUMN namespace text;` `ALTER TABLE walle.log_discards ADD COLUMN namespace text;`
- `walle.log_heads_frozen()` (PL/pgSQL, raises `walle: partition % belongs to the frozen shared log range (migration 0017); this binary predates log namespaces` with SQLSTATE `WL001`) and, in a `DO` block that reads `log_meta.partitions`, `CREATE TRIGGER log_heads_frozen BEFORE UPDATE ON walle.log_heads FOR EACH ROW WHEN (OLD.partition < <N>) EXECUTE FUNCTION walle.log_heads_frozen()`. For a fresh database (no `log_meta` row yet) `init_meta` creates the slot 0 row, the `log_legacy` zeros and the trigger with the count it is given, in its existing transaction.

View semantics (`PgNamespace` holds `ns: Namespace`, the root's pools, and `shared: Arc<[ (i64, i64) ]>` loaded at `open`):
- `append(lease, i, batch)`: physical `ns.physical(i)`; dedupe row `writer_positions (writer, i)` (logical); otherwise today's statement sequence and lock order (writer advisory lock shared, head row of the physical partition, dedupe row).
- `read(i, from, max)`: `from < E_i` reads physical `i` (the shared partition), else physical `base + i`; `Truncated`'s `start` is the stream start (shared start while it is below `E_i`, else the namespace start). `end(i)` is the namespace head. `wait_for(i, after, _)` returns at once when `end(i) > after`, as today, and otherwise waits only on the namespace partition's wakeup (the shared segment never grows).
- `commit`, `committed`, `floor`: row `(grp, i)`; `commit` bounds `next` by the namespace head; a stored namespace other than `ns.id` fails with `NamespaceMismatch`.
- `join`/`claim`: lock `log_starts` of shared `i` and of `base + i` `FOR SHARE` (shared first, then namespace: the same order trims use, Task 4); a new group starts at the stream start; `namespace` is set when NULL in the same statement.
- `open`: under the existing `INIT_LOCK_KEY` advisory xact lock, insert the namespace with `slot = max(slot) + 1`, `base = slot * partitions`, and its `log_heads`/`log_starts` rows at `log_legacy`'s `(end_offset, end_byte)` per partition. Idempotent.
- Wakeups: `Mutex<HashMap<u32, Arc<Notify>>>` keyed by physical partition; the listener wakes the named ones.

- [ ] **Step 1: Write the failing tests** in `namespaces_postgres.rs` (all `#[ignore]`): `namespace_conformance::run_all` and `log_conformance::run_all` on `PgLog` views; plus
  - `frozen_shared_range_refuses_appends` (Review Focus 5): `seed_shared_range` with one append, connect (applies 0017); the 0016 head update (`UPDATE walle.log_heads SET next_offset = next_offset + 1 WHERE partition = 0`) fails with SQLSTATE `WL001`; an append through view `a` succeeds.
  - `replay_after_upgrade_is_deduplicated_across_the_freeze` (Review Focus 3): `seed_shared_range` with `reader:a` at positions 1..=5 on partition 0, connect, view `a` appends positions 3..=7: only 6 and 7 are appended, at offsets `E_0` and `E_0 + 1`.
  - `namespace_bytes_continue_from_the_shared_range`: after the migration `log_heads.next_byte` of `base + i` equals `log_legacy.end_byte` of `i`.
  - `concurrent_open_allocates_one_slot`: 8 tasks `open(a)` at once: one row, one set of head rows.
  - `wakeup_reaches_another_process_for_a_new_namespace`: process 2 opens `a` after process 1 created it, waits on partition 0, process 1 appends: `wait_for` returns `true` within 2 s.
- [ ] **Step 2:** `WALLE_TEST_PG=17 cargo test -p walle-log-sql --test namespaces_postgres -- --ignored` fails.
- [ ] **Step 3:** Write the migration and `PgNamespace`; adapt `conformance_postgres.rs`, `retention_postgres.rs`, `parking_postgres.rs` to views; update `migrations.rs` (the expected migration list).
- [ ] **Step 4:** Update the module docs of `postgres.rs` ("Concurrency design": namespaces, physical vs logical partitions, the frozen range, lock order with two `log_starts` rows).
- [ ] **Step 5:** The new suite and `conformance_postgres`, `retention_postgres`, `parking_postgres`, `migrations` pass on PG 15 and 19 (`WALLE_TEST_PG=15`, `=19`); `just ci` green.
- [ ] **Step 6: Commit** `feat(log-sql): per-source namespaces over partition ranges, migration 0017 (plan 12c)`.

### Task 3: Migration from a shared-log snapshot built with main

**Files:**
- Create: `scripts/shared-log-fixture.sh`, `crates/log-sql/tests/fixtures/shared-log-0016.sql.gz`, `crates/log-sql/tests/fixtures/README.md`, `crates/log-sql/tests/shared_log_upgrade.rs`

**Interfaces:**
- Consumes: Task 2's view and migration.

The script (bash, `set -euo pipefail`) takes a revision (default `22a8d1d`), builds `walle` at it in a temporary `git worktree`, starts two Postgres containers (source, system DB) with `docker run`, runs walle with sources `a` and `b`, pipelines `pa_alo` (webhook to a local receiver answering 500 for key 7, so it parks dead), `pb_old` (webhook, `discard: old`, `max_messages: 20`, paused long enough to record a discard), `pa_paused` (paused, so it holds a backlog across the upgrade), an orphan group (a pipeline removed after its first commits), and a backfill started on `b` and killed mid-way; exactly-once is left to Task 9 (its state lives in the sink and in `consumer_offsets`, which this fixture covers); then `pg_dump --schema=walle --schema=etl` gzipped into the fixture, and the receiver's received-key log into `fixtures/shared-log-0016.expected.json`. The README records the revision, the command and what the dump holds.

- [ ] **Step 1: Write the failing tests** (`#[ignore]`, restore the fixture into a fresh container with `psql`):
  - `fixture_migrates_and_keeps_every_table`: row counts of `log_batches`, `consumer_offsets`, `parked`, `log_floors`, `log_discards`, `log_orphans`, `backfills`, `writer_positions`, `writer_epochs`, `leases` equal before and after 0017; `log_legacy.end_offset` equals the pre-migration heads.
  - `every_group_drains_its_source_then_reads_its_namespace`: for each pipeline group with source `s`, reading view `s` from its committed offset to `E_i` returns exactly the pre-migration entries (offsets and payloads equal); appends through view `s` follow at `E_i`; committing `E_i` then `E_i + 1` succeeds and the row's namespace is `s`.
  - `parked_and_floors_keep_their_offsets`: every `parked` row's `(pipeline, partition, log_offset)` is unchanged and below `E_partition`; floors equal.
  - `old_rows_adopt_on_first_claim`: rows have `namespace IS NULL` after the migration; a `claim` through view `a` sets it; a `claim` of the same group through view `b` fails with `NamespaceMismatch`.
- [ ] **Step 2:** Run the script once (`scripts/shared-log-fixture.sh 22a8d1d`), commit the fixture (check its size, expected under 1 MB) and README.
- [ ] **Step 3:** Run the tests on PG 15, 17, 19 (the fixture's dump restores on newer servers; if PG 15 cannot read it, the script dumps with the PG 15 client and the README says so).
- [ ] **Step 4: Commit** `test(log-sql): migrate a shared-log fixture built with main (plan 12c)`.

### Task 4: Retention per namespace

**Files:**
- Modify: `crates/core/src/retention.rs`, `crates/log-sql/src/retention.rs`, `crates/testkit/src/memory_log.rs`, `crates/testkit/src/retention_conformance.rs`

**Interfaces:**
- Consumes: Task 1's types, Task 2's tables.
- Produces:
  - `PartitionUsage { namespace: String, partition: u32 /* logical */, physical: u32, .. }` (existing fields unchanged).
  - `GroupUsage { namespace: Option<String>, shared_entries: u64, .. }` where `entries` is the whole stream backlog and `shared_entries` its part below `E_i`.
  - `LogRetention::trim(&self, physical: u32, keep: Duration, max_batches: u32, unconsumed_to: Option<Offset>) -> Result<Option<Trimmed>, LogError>`: bound as N6; when no group bounds the partition, `unconsumed_to.unwrap_or(start)` (N8). `Trimmed.partition` is physical, plus `namespace: String`.
  - `LogRetention::oldest_batches(&self, namespace: &str, partition: u32, from: Offset, limit: u32)` reads the stream (shared below `E_i`).
  - `Discard { namespace: Option<String>, .. }`.

- [ ] **Step 1: Write the failing tests** in `retention_conformance.rs` (run for memory in `just ci`, for Postgres in `retention_postgres`):
  - `namespace_trim_is_bounded_by_its_own_groups`: group `ga` on `a` committed to 10, group `gb` on `b` at 0: `a`'s physical partition trims to 10, `b`'s keeps everything.
  - `shared_trim_waits_for_every_group`: shared partition 0 with entries of `a` and `b`; `ga` past `E_0`, `gb` at 1: trims only to 1; after `gb` commits `E_0`, trims to empty.
  - `unadopted_group_holds_every_namespace` (Review Focus 1): a row with NULL namespace at offset `E_0` holds `a`'s and `b`'s partition 0 at their starts.
  - `unconsumed_namespace_trims_to_the_given_bound`: no group on `c`: `trim(.., None)` deletes nothing, `trim(.., Some(o))` deletes up to the batch boundary at or below `o`.
  - `usage_splits_the_shared_remainder`: a group at offset 1 with `E_0 = 3` and two namespace entries reports `entries 4`, `shared_entries 2`.
- [ ] **Step 2:** The tests fail; implement in `MemoryLog` and in the Postgres SQL (the `group_usage!` macro joins `log_namespaces` and `log_legacy`; trims read bounds as N6 under the existing `TRIM_LOCK_CLASS` lock keyed by physical partition, and lock `log_starts` shared-then-namespace as `join` does).
- [ ] **Step 3:** `just ci` green; `retention_postgres` passes on PG 17.
- [ ] **Step 4: Commit** `feat(retention): trim and measure per namespace (plan 12c)`.

### Task 5: The janitor and `block` per source

**Files:**
- Modify: `crates/core/src/retention.rs` (`evaluate_backlogs`, `plan_discards`), `crates/bin/walle/src/janitor.rs`, `crates/bin/walle/src/config.rs` (the group → source map the janitor needs)
- Test: `crates/bin/walle/tests/janitor.rs`, unit tests in `retention.rs`

**Interfaces:**
- Consumes: Task 4's usage fields, Task 1's `BlockMap`.
- Produces: `evaluate_backlogs(usage, limits, source_of: &dyn Fn(&str) -> Option<SourceId>) -> Vec<BacklogState>` with `BacklogState { source: Option<SourceId>, block_entries: u64, block_bytes: u64, .. }` (the namespace part, N7); `pub fn block_map(states: &[BacklogState], orphans: &BTreeSet<String>) -> BlockMap`; unconsumed namespaces evaluated as a pseudo-state with `group: ""` and `source: Some(ns)` under `log.backlog`.

- [ ] **Step 1: Write the failing tests:**
  - unit `block_is_judged_on_the_namespace_part`: `shared_entries` over the limit and namespace part under it → no block; namespace part over → block for its source only.
  - unit `block_map_names_each_source_and_skips_orphans`.
  - janitor test `block_stops_only_its_source` (Docker, `#[ignore]`): sources `a` and `b`, pipeline `pa` paused with `max_messages: 100` and `block`, pipeline `pb` live: after 200 changes to each, `a`'s gate is closed and `b` keeps appending and delivering; resuming `pa` reopens `a`.
  - janitor test `unconsumed_namespace_is_bounded` (Review Focus 6): source `c` with no pipeline and `log.backlog.max_messages: 50`, `discard: old`: its namespace stays at or under 50 entries plus one batch and a discard with an empty pipeline and namespace `c` is recorded; with `block` instead, `c`'s gate closes and `a`'s stays open.
- [ ] **Step 2:** Implement: the janitor publishes `BlockMap`; floor raises for groups are unchanged; for an unconsumed namespace under `old` it passes `unconsumed_to` to `trim` and records the discard; WARN messages name the source.
- [ ] **Step 3:** `just ci` green; the janitor tests pass on PG 17.
- [ ] **Step 4: Commit** `feat(janitor): block only the source that is over its limits (plan 12c)`.

### Task 6: Wiring readers, backfills, workers, the sampler and the upgrade guard

**Files:**
- Modify: `crates/bin/walle/src/{run,reader_ha,backfill,sampler,migrate}.rs`, `crates/telemetry/src/metered_log.rs`, `crates/worker/src/partition.rs`, `crates/worker/src/partition/exactly_once.rs`
- Test: `crates/worker/tests/` (memory), `crates/bin/walle/tests/namespaces.rs` (new, Docker), `crates/bin/walle/src/migrate.rs` tests

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: `MeteredLog::new(view: Arc<dyn LogStore>, namespace: &str, metrics)` (namespace attribute); `WrapLog` applies to each view; `RunHooks::append_gate: Option<(watch::Sender<BlockMap>, AppendGate)>`; `migrate::prepare` refuses 0017 under `auto` while another instance's heartbeat is younger than 30 s (`MigrationError::RequiresStopped { version: 17 }`, message naming the stop procedure, N5).

- [ ] **Step 1: Write the failing tests:**
  - worker (memory log, in `just ci`) `dead_key_in_shared_range_blocks_its_namespace_changes` (Review Focus 2): shared entry for key 7 fails fatally (parked dead, `exhausted: block`), the next change of key 7 is appended through view `a`; it is parked behind the dead one, never delivered; other keys flow past `E_i`.
  - worker `eos_partition_crosses_the_shared_end_exactly_once` (Review Focus 4): `MemoryTxnSink`, shared range of 10 entries of which `a` owns 4 (the last shared batch holds only `b`'s entries), 5 namespace entries; the sink receives the 9 `a` changes once each in order, its committed offset ends at `E_0 + 5`, *K* = *W* at every step; repeated with a crash (drop the worker) after each commit.
  - worker `namespace_mismatch_halts_the_partition`: fatal in single mode (process error with the group and both namespaces), halted in leased mode.
  - e2e `pipeline_never_reads_foreign_entries` (Docker): two sources, one pipeline each, a `WrapLog` counting entries returned whose `source_id` differs from the view's namespace: 0 after both write 1,000 changes on a fresh install.
  - e2e `single_mode_fresh_install_has_three_namespaces`: shared plus two sources in `walle.log_namespaces`, no lease rows, deliveries as before.
  - e2e `seeded_shared_range_drains_then_switches`: `seed_shared_range` with 500 changes of each source (as `reader:a`/`reader:b` at positions below the slots' start), then walle starts in single mode: each pipeline delivers its source's 500 seeded changes, then the live ones, per key in order, and each delivery's `offset` per key increases. (The real old binary is Task 9.)
  - migrate unit `auto_refuses_0017_with_a_live_instance` and `auto_applies_0017_when_alone`.
- [ ] **Step 2:** Implement: `run.rs` opens one view per configured source (readers, backfills and each pipeline's workers use their source's view; partitions from `LogNamespaces::partitions`); `leased_emitter` and the gate take the source; the sampler and lag per pipeline read the pipeline's view; `NamespaceMismatch` is a `WorkerError::Log` that is fatal (single) or halts (leased) with its message.
- [ ] **Step 3:** Run the existing suites that exercise the wiring: `just ci`; Docker `e2e`, `reader_failover`, `worker_handover`, `retention_chaos` (one run) on PG 17, all unchanged assertions.
- [ ] **Step 4: Commit** `feat(run): readers, backfills and workers use their source's namespace (plan 12c)`.

### Task 7: Visibility: metrics, API, UI, CLI

**Files:**
- Modify: `crates/telemetry/src/instruments.rs`, `crates/bin/walle/src/janitor.rs` (gauges), `crates/api/src/{status,tail,dto}.rs`, `crates/api/src/routes/log.rs`, `openapi.json`, `ui/src/pages/overview/log-card.tsx`, the source card, `ui/src/pages/pipeline/backlog-panel.tsx`, `crates/bin/walle/src/{log_cmd,check,describe}.rs`
- Test: API route tests, UI tests (`just ui-check`), `crates/bin/walle/tests/{log_cmd,check,describe}.rs`

**Interfaces:**
- Consumes: Task 4's usage, Task 5's `BlockMap`.
- Produces: N12 exactly: `namespace` attribute on `walle.log.{size,entries,age}`; gauge `walle.log.blocked{source}`; gauge `walle.backlog.shared.changes{pipeline}`; DTOs `LogView.namespaces: Vec<NamespaceView { id, partitions, size, entries, oldest, blocked: Option<BlockedView> }>`, `BacklogView.shared_changes: u64`; `SourceStatus.blocked` from the source's own entry; the tail of a source reads its view.

- [ ] **Step 1: Write the failing tests:** API `log_lists_namespaces_and_their_blocks`, `source_blocked_is_only_its_own`; CLI `log_status_groups_partitions_by_namespace` (golden text and `--json`), `check_reports_namespace_mismatch_and_unconsumed_namespaces`, `describe_prints_each_sources_namespace`; UI component tests for the log card and backlog panel (shared remainder shown only when non-zero).
- [ ] **Step 2:** Implement; regenerate `openapi.json` (`just openapi`).
- [ ] **Step 3:** `just ci`, `just ui-check` green.
- [ ] **Step 4: Commit** `feat(api,ui,cli): show log namespaces and per-source blocks (plan 12c)`.

### Task 8: Isolation and distributed tests with two sources

**Files:**
- Modify: `crates/bin/walle/tests/distributed_chaos.rs`, `crates/bin/walle/tests/retention_chaos.rs`, `crates/bin/walle/tests/worker_handover.rs`

- [ ] **Step 1:** `distributed_chaos`: add source `s2` with its own writers and an `at_least_once` webhook pipeline; the existing checks (D10 order, exactly-once, no duplicate log entries, stale classification) run per pipeline; add the isolation check (every delivered change of a pipeline has its source's id) and `namespace_rows == 3`.
- [ ] **Step 2:** `retention_chaos`: the paused `block` pipeline belongs to source `a`; source `b`'s pipeline keeps delivering throughout (its delivered count grows in every 5 s window while `a` is blocked); the existing "never loses needed entries" check unchanged. Mutant check (local, reverted): make the gate unscoped; the new assertion fails.
- [ ] **Step 3:** `worker_handover`: one case `handover_across_the_shared_end` where partitions move between members while groups drain a pre-filled shared range (`seed_shared_range`), asserting no loss, no duplicate under exactly-once.
- [ ] **Step 4:** Run `distributed_chaos` 3 times on PG 17 and once each on 15 and 19, `retention_chaos` 3 times, `worker_handover` once; record seeds, event counts and change counts in the task report.
- [ ] **Step 5: Commit** `test: chaos and handover with two sources and namespaces (plan 12c)`.

### Task 9: Binary upgrade e2e

**Files:**
- Create: `crates/bin/walle/tests/upgrade_e2e.rs`
- Modify: `justfile` (`old-bin rev`: `git worktree add` at `rev` into `target/old-bin/<rev>`, `cargo build --release -p walle`, print the binary path)

- [ ] **Step 1: Write the test** `upgrade_from_shared_log_loses_and_reorders_nothing` (`#[ignore]`, returns early with a printed skip when `WALLE_OLD_BIN` is unset): two source containers and one system DB; the old binary runs `--roles=all` with sources `a`, `b`, pipelines `pa` (webhook, `at_least_once`, a key that fails twice then succeeds), `pb` (Kafka `exactly_once`, feature `kafka`) and writers inserting versioned rows per key; after 20 s SIGTERM mid-stream; `walle migrate`; the new binary starts with the same config; writers keep going for 20 s; stop writers, wait for drain. Assertions: every inserted version of every key reached its pipeline (no loss); per-key versions strictly increase (order); `pb` has no duplicate (exactly-once); each delivery's `offset` per key strictly increases across the switch; `walle.log_legacy` heads equal the old binary's last heads; the shared range is trimmed to empty at the end.
- [ ] **Step 2:** `just old-bin 22a8d1d` and run the test on PG 17 and 15; record times.
- [ ] **Step 3:** No CI job (N15, owner): document the local command (`just old-bin 22a8d1d`, then `WALLE_OLD_BIN=... cargo test -p walle --test upgrade_e2e -- --ignored`) in HANDOFF.
- [ ] **Step 4: Commit** `test: binary upgrade e2e across migration 0017 (plan 12c)`.

### Task 10: Read amplification measurement (or a recorded deferral)

**Files:**
- Modify: `bench/` (`--sources <k>`: k source tables written round-robin as k sources, one pipeline per source; prints rows read by workers, rows delivered and delivered rows/s)

- [ ] **Step 1:** Add `--sources` (default 1, which keeps today's output) and the read/delivered counters (from a `WrapLog`-style counter in the bench process).
- [ ] **Step 2:** If the 1-minute load is under 6: run `--sources 1|4` on the base revision (`22a8d1d`) and on the head, 500k rows, `--repeat 3`, alternating; record read/delivered ratios and rows/s. Otherwise record the load and the analytic figure (`S - 1` foreign entries per useful one before, 0 after the drain) as deferred, as plans 10 and 12a did.
- [ ] **Step 3: Commit** `bench: --sources and read amplification counters (plan 12c)`.

### Task 11: Docs, HANDOFF and final verification

**Files:**
- Modify: the site pages of N17, `HANDOFF.md`, `docs/superpowers/plans/2026-12-09-log-namespaces-decisions.md` (execution record)

- [ ] **Step 1:** Write the docs per N17. `limitations.md` drops "`block` stops every source" and adds "partition count fixed per log; no repartitioning" and "no downgrade across 0017". `operations/upgrades.md` gets a "Log namespaces (migration 0017)" section: stop everything (single: nothing to do; Helm: the suspend procedure), what the drain looks like (`walle log status` shows the shared remainder), no downgrade, restore the backup to go back.
- [ ] **Step 2:** HANDOFF section "Log namespaces (plan 12c)": design, decisions that are not obvious, suites, measurements, deferred items.
- [ ] **Step 3:** Final verification, one PG version at a time: `just ci`; `cargo deny check advisories licenses sources`; `cargo +1.95 check --workspace --locked`; `just ui-check`; `just docs-check`; `just helm-check`; `cargo test --workspace --no-fail-fast -- --ignored` on PG 17, 15, 19; Task 9's e2e on PG 17. Record results in HANDOFF.
- [ ] **Step 4: Commit** `docs: log namespaces (plan 12c)`.

---

## How each guarantee survives (12c)

- **Per-key order:** a key has one logical partition and one stream; its shared entries precede its namespace entries
  (frozen range), one owner per (pipeline, logical partition) as in 12a, parked runs keep their key's partition.
- **`at_least_once` / `at_most_once`:** unchanged protocol; the committed offset is one row per (group, logical
  partition) spanning both segments.
- **`exactly_once`:** *K* and *W* are stream offsets; crossing `E_i` is an ordinary transaction (possibly offset-only,
  which the sink contract allows).
- **Delivery fencing:** `walle-partition` is the logical index, epochs come from unchanged lease names, offsets are
  monotone per key across the upgrade.
- **The log:** one writer per source by lease and epoch; dedupe by `(writer, logical partition)` spans the freeze; no
  append can reach the frozen range (trigger).
- **Retention:** a namespace is trimmed only below what all of its groups (and every unadopted group) have passed; the
  shared range only below what every group has passed.
