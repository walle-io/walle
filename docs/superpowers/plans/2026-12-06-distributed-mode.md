# walle Distributed Mode (plan 12) Implementation Plan

> **Revision 2 (owner approval, 2026-12-06):** every recommended answer approved as written (D1 to D14, including the owner items D1, D2, D14, D6 and D13). Phase 2 executes 12a with subagent-driven development and stops before merging.

> **Status before approval:** The decisions (D1 to D13) are in
> `2026-12-06-distributed-mode-decisions.md`; the owner items are D1, D2, D14, D6 and D13. Revision 1: revised after an
> independent review against the code (decisions file, "Review record"). Nothing is implemented yet.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

Plan 12 is split (D13). **12a is fully planned below.** 12b, 12c and 12d are outlined at the end and get their own plans.

| Sub-plan | What | Depends on |
|---|---|---|
| **12a** | Coordination: leases and membership in the system DB, `cluster.mode`, worker partition assignment across processes, reader HA, observability, API/UI, multi-process chaos tests, docs and migration guide | — |
| 12b | Helm chart (`deploy/helm/walle`) and the role-split Kubernetes topology, chart CI, OCI publishing | 12a |
| 12c | Per-source log namespaces: a source's own partition range (no cross-source read amplification; `block` stops one source) | 12a |
| 12d | JetStream `LogStore` backend behind the conformance suite | 12a (12c helps) |

---

# Plan 12a: coordination (leases, partition assignment, reader HA)

**Goal:** Readers and workers scale out and fail over. With `cluster.mode: distributed`, any number of walle processes share the work: each source has one active reader elected by lease, with standbys that take over in seconds; each pipeline's log partitions are spread over the worker processes that run it, rebalanced when members join or leave, with per-partition epochs fencing stale owners. Per-key ordering and the three delivery guarantees hold through crashes, stalls and rebalances. `cluster.mode: single` (the default) is exactly today's behaviour.

**Architecture:** Two new tables in the system DB, `walle.leases` (name, holder, epoch, expiry on the DB clock) and `walle.members` (scope, member, expiry, items), behind a new core trait `LeaseStore` with a Postgres and a memory implementation and a shared conformance suite. One `Coordinator` task per process renews all its leases and memberships in one round trip every `renew_interval`, computes each scope's target with a pure balanced, sticky rendezvous assignment, acquires and releases leases, and publishes per-item `LeaseGuard`s (epoch plus a local monotonic deadline) over `watch` channels. Workers turn their static partition list into a leased one: a partition task runs only while its guard is valid, uses the guard's epoch as its `ConsumerLease`, checks the guard before every sink call, commit and park, and stops at a tick boundary when revoked. Readers run a leadership loop per source: on acquiring `reader:<src>` they fence the writers with the lease epoch and start the source; on losing it they stop. Grant epochs are `greatest(stored + 1, db clock millis, fencing floor + 1)`, so they stay above every epoch already in `writer_epochs` and `consumer_offsets`.

**Tech Stack:** the existing workspace (Rust 1.100, MSRV 1.95, edition 2024, sqlx 0.8 on Postgres 15–19, tokio, OpenTelemetry, axum + utoipa, React 19 UI). **No new crates** (D3: no maintained crate implements epoch-fenced leases on Postgres; rendezvous hashing uses `blake3`, already a dependency; `proptest` is already a workspace dev-dependency). Multi-process tests signal processes with the `kill` command (as `e2e.rs` already does), so no `nix`.

**Spec:** the plan 12 brief from the coordinating session, the decisions file, and:
- `HANDOFF.md`: "Core architecture", "Internal log: `LogStore` trait", "Internal transport", "Decisions round 3", "Failure handling & delivery guarantees", "Backfills (plan 4a)", "Exactly once (plan 5b)", "Packaging (plan 7)" (readiness, Helm note), "NATS sink (plan 9)", "Log retention (plan 10)".
- Code: `crates/core/src/{log,emit,instances,health}.rs`, `crates/log-sql/src/{postgres,instances,retention}.rs`, `crates/worker/src/{lib,partition}.rs`, `crates/worker/src/partition/exactly_once.rs`, `crates/sources/postgres/src/source.rs`, `crates/bin/walle/src/{run,config,heartbeat,janitor,check,describe,cli}.rs`, `crates/api/src/{status,dto}.rs`, `crates/api/src/routes/{instances,sources,pipelines}.rs`, `ui/src/pages/{overview,pipeline}`.
- Docs: `site/src/content/docs/{faq.md,concepts/architecture.md,deployment/kubernetes.mdx,operations/upgrades.md,operations/tuning.md}`.

## Global Constraints

- Rust 1.100 toolchain, MSRV 1.95, edition 2024, `unsafe_code` forbidden. `just ci` (fmt, clippy `-D warnings`, tests) stays green after every task.
- Docker tests are `#[ignore]` and use `WALLE_TEST_PG`. CI runs Postgres 15–19.
- **Nothing is added to a source database.** The only new action on a source is `pg_terminate_backend` of the slot's stale walsender under `takeover_terminate` (D6).
- **`cluster.mode: single` keeps today's behaviour**: no lease or member rows, no coordinator, every partition static, restarts immediate, `ConsumerFenced` fatal, `join` unchanged, no new telemetry resource attributes or `/readyz` fields, and the config digest unchanged for a config without `cluster`. The only single-path changes are the ones D2 lists (mode guard read, epoch floor, D14's fenced parking writes). Every existing test keeps its assertions; struct-literal construction of `WorkerConfig` in tests is updated mechanically.
- Per-key ordering and the delivery guarantees hold in `distributed` mode: no loss under `at_least_once` and `exactly_once`, no duplicate under `exactly_once`, no reordering except the documented residual (D4).
- A holder never acts after its guard's deadline: every sink call (exactly-once `open`, reopen and `resolve_unknown` included), commit, park, tombstone, redelivery record and append checks the guard, and sink calls are raced against `guard.lost()`. Safety does not rest on these checks: a stale holder's log commits are fenced by `claim`, its parking writes by D14, its appends by writer epochs, and its exactly-once transactions by the sink session.
- An acquirer never takes an unexpired lease. Epochs are strictly increasing per lease name and above the fencing floor (D3).
- Every new state lives in schema `walle` of the system DB. Migrations are forward-only and numbered after `0015_log_retention.sql`. The downgrade guard and `walle migrate` keep working.
- `discard` stays `block | old`, never `new`.
- Prefer maintained crates over custom code. No new dependency without a decision entry.
- No benchmarks on GitHub runners. No release tag or version bump.
- Commits use the repo's configured noreply email and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never reference other organizations or unrelated projects.
- Docs go to the site (`site/src/content/docs/`); the README stays short.

## Review Focus

1. **Old leader's in-flight append during reader takeover.** It must either commit before the new leader's fence (then be deduplicated when replayed) or be `Fenced` (then be replayed and appended once). Test: `reader_takeover_with_append_in_flight_loses_and_duplicates_nothing` (Task 7).
2. **A stalled worker (SIGSTOP longer than `lease_ttl`) resumed after its partitions moved,** including one stalled *between* its guard check and a park. It must not deliver, commit or park anything for a partition it lost. Tests: `stale_park_after_takeover_is_fenced` (Task 4), `stalled_member_resumes_without_acting_on_lost_partitions` (Task 6) and the chaos test (Task 12).
3. **Exactly-once across a partition move.** No change delivered twice, none lost, pending redelivery records settled by the new owner. Test: `eos_partition_moves_between_members_exactly_once` (Task 6) and the chaos test.
4. **Epoch continuity.** A distributed grant after a `single` process (clock epochs) and after lease-table loss is still above every recorded epoch. Test: `grant_epoch_exceeds_fencing_floor` (Task 1).
5. **Single mode untouched.** `cluster.mode` omitted: no lease or member rows, no coordinator task, worker and reader paths identical. Test: `single_mode_writes_no_cluster_rows` (Task 8) plus the full existing suite.
6. **Fatal errors in distributed mode** halt one partition or source on one member; they never cascade into process exits across members. Test: `fatal_partition_error_halts_without_cascade` (Task 6).

---

## File Structure

- `crates/log-sql/migrations/0016_cluster.sql` (new): `walle.leases`, `walle.members`.
- `crates/core/src/cluster.rs` (new) and `crates/core/src/cluster/{assign.rs,guard.rs,coordinator.rs}` (new): `LeaseStore`, value types, the pure assignment, `LeaseGuard`, the `Coordinator` runtime.
- `crates/core/src/log.rs`: `LogStore::claim`. `crates/core/src/parking.rs` and `crates/log-sql/src/parking.rs`: `OwnerFence` on partition-scoped writes (D14). `crates/core/src/instances.rs`: `ClusterReport` in the heartbeat.
- `crates/log-sql/src/cluster.rs` (new): `PgLeases`. `crates/log-sql/src/postgres.rs`: `claim` and its lock-order notes.
- `crates/testkit/src/{memory_leases.rs,lease_conformance.rs}` (new), `memory_log.rs`, `log_conformance.rs`.
- `crates/worker/src/{lib.rs,partition.rs,partition/exactly_once.rs}`, `crates/worker/src/assignment.rs` (new).
- `crates/bin/walle/src/reader_ha.rs` (new), `cluster_cmd.rs` (new), `run.rs`, `config.rs`, `heartbeat.rs`, `check.rs`, `describe.rs`, `cli.rs`.
- `crates/sources/postgres/src/source.rs`: stop-on-cancel contract, `takeover_terminate`.
- `crates/telemetry/src/{instruments.rs,lib.rs}`: `ClusterMetrics`, `service.instance.id`.
- `crates/api/src/{dto,status}.rs`, `crates/api/src/routes/cluster.rs` (new), `routes/{sources,pipelines,mod}.rs`; `openapi.json` regenerated.
- `ui/src/pages/overview/cluster-card.tsx` (new), `ui/src/pages/pipeline/assignment-table.tsx` (new), the source card.
- `crates/bin/walle/tests/{reader_failover.rs,worker_handover.rs,distributed_chaos.rs}` (new).
- `site/src/content/docs/concepts/scaling.md` (new), `faq.md`, `concepts/architecture.md`, `deployment/kubernetes.mdx`, `operations/{upgrades,tuning,monitoring}.md`, `reference/{configuration,cli}`; `HANDOFF.md`.

---

### Task 1: `LeaseStore`: schema, Postgres and memory implementations, conformance

**Files:**
- Create: `crates/log-sql/migrations/0016_cluster.sql`, `crates/core/src/cluster.rs`, `crates/log-sql/src/cluster.rs`, `crates/testkit/src/{memory_leases.rs,lease_conformance.rs}`
- Modify: `crates/core/src/lib.rs`, `crates/log-sql/src/{lib.rs,migrations.rs}`, `crates/testkit/src/lib.rs`, the migrations version list the downgrade guard reads
- Test: `crates/testkit/tests/memory_leases.rs`, `crates/log-sql/tests/leases_postgres.rs` (ignored), `crates/log-sql/tests/migrations.rs`

**Interfaces** (in `walle_core::cluster`):
- `pub struct MemberId(pub Uuid)` (the instance id).
- `pub enum LeaseName { Reader { source: String }, Partition { pipeline: String, partition: u32 } }` with a stable `as_key()` (`"reader:<source>"`, `"partition:<pipeline>:<partition>"`) and `fencing_floor()` describing which fencing state bounds its epochs: `Writers(["reader:<src>", "backfill:<src>"])` or `Consumer { group, partition }`.
- `pub struct Grant { pub name: LeaseName, pub epoch: u64, pub ttl: Duration }` and `pub struct LeaseRow { pub name: String, pub holder: Option<MemberId>, pub epoch: u64, pub acquired_at: i64, pub expires_at: i64 }` (unix micros, DB clock).
- `pub struct Membership { pub scope: String, pub items: Vec<String>, pub digest: String }`, `pub struct MemberRow { pub scope, pub member: MemberId, pub joined_at, pub expires_at, pub items, pub digest }`.
- `#[async_trait] pub trait LeaseStore: Send + Sync`:
  - `async fn try_acquire(&self, member: &MemberId, name: &LeaseName, ttl: Duration) -> Result<Option<Grant>, LeaseError>`: succeeds only when the row is absent, released (`holder IS NULL`) or expired on the DB clock; the epoch is `greatest(stored + 1, db_clock_millis, floor + 1)`.
  - `async fn renew(&self, member: &MemberId, held: &[(LeaseName, u64)], memberships: &[Membership], ttl: Duration) -> Result<Renewal, LeaseError>`: one round trip; extends every lease still held by `member` at that epoch and upserts every membership; `Renewal { renewed: Vec<LeaseName>, lost: Vec<LeaseName>, members: Vec<MemberRow>, leases: Vec<LeaseRow>, now: i64 }` (the current view of every scope the member is in, so the coordinator needs no second query).
  - `async fn release(&self, member: &MemberId, name: &LeaseName, epoch: u64) -> Result<(), LeaseError>`: sets `holder = NULL, expires_at = now()`, keeps the epoch, notifies.
  - `async fn leave(&self, member: &MemberId) -> Result<(), LeaseError>`: deletes the member's memberships and releases its leases (clean stop).
  - `async fn list(&self) -> Result<ClusterView, LeaseError>` (members and leases, for the API and CLI).
  - `async fn wait_change(&self, timeout: Duration) -> Result<bool, LeaseError>`: resolves on a `walle_cluster` notification or timeout (spurious wakeups allowed).
- `LeaseError { Backend(..) }`.
- Migration `0016_cluster.sql`, exactly:
  - `CREATE TABLE walle.leases (name text PRIMARY KEY, holder uuid, epoch bigint NOT NULL, acquired_at timestamptz NOT NULL, expires_at timestamptz NOT NULL)`
  - `CREATE TABLE walle.members (scope text NOT NULL, member uuid NOT NULL, joined_at timestamptz NOT NULL, expires_at timestamptz NOT NULL, items text[] NOT NULL, digest text NOT NULL, PRIMARY KEY (scope, member))` and `CREATE INDEX members_by_member ON walle.members (member)`.
- Postgres `try_acquire`, one statement: `INSERT … ON CONFLICT (name) DO UPDATE … WHERE leases.holder IS NULL OR leases.expires_at < clock_timestamp() RETURNING epoch`, with the floor as a scalar subquery over `walle.writer_epochs` (`max(epoch) WHERE writer = ANY($w)`) or `walle.consumer_offsets` (`epoch WHERE grp = $g AND partition = $p`), and `pg_notify('walle_cluster', name)` when a membership row is inserted (not on every renewal). Expired rows of other members are cleaned by `renew` (delete members expired for more than `ttl * 6`).
- `MemoryLeases`: same semantics on an injectable clock (`MemoryLeases::with_clock(Arc<dyn Fn() -> i64>)`), floors set by the test (`set_floor(name, epoch)`).

- [ ] **Step 1: Write the failing conformance suite** `lease_conformance.rs` (async factories, like `log_conformance`), with these tests:
  - `acquire_free_lease_grants_epoch_above_clock_and_floor`
  - `acquire_held_lease_is_refused_until_expiry` (Postgres: sleep past a 1 s TTL; memory: advance the clock)
  - `released_lease_is_acquirable_at_once_with_higher_epoch`
  - `grant_epoch_exceeds_fencing_floor`: floor 10^15 (above the clock) → grant `10^15 + 1`; a second grant `+2`
  - `renew_extends_held_and_reports_lost`: two members; A holds X; X expires and B takes it; A's renew reports X in `lost`
  - `renew_with_stale_epoch_is_lost`
  - `renew_returns_members_and_leases_of_its_scopes`
  - `leave_releases_everything_and_removes_memberships`
  - `wait_change_wakes_on_release_and_on_join`
  - `concurrent_acquire_has_one_winner` (16 tasks, one name)
- [ ] **Step 2: Write** `migration_0016_creates_cluster_tables` in `crates/log-sql/tests/migrations.rs`.
- [ ] **Step 3: Run** `cargo test -p walle-testkit memory_leases` and `cargo test -p walle-log-sql --test leases_postgres -- --ignored` — Expected: FAIL (no types).
- [ ] **Step 4: Implement** the trait, `PgLeases` (its own small pool argument, `PgLeases::from_pool`, and a dedicated `PgListener` for `walle_cluster`), `MemoryLeases`, the migration and its registration.
- [ ] **Step 5: Run** both suites on PG 17, then PG 15 and 19 — Expected: PASS.
- [ ] **Step 6: Commit** `feat(cluster): epoch-fenced leases and membership in the system DB`.

---

### Task 2: The assignment function

**Files:**
- Create: `crates/core/src/cluster/assign.rs`
- Test: same file (unit and `proptest`)

**Interfaces:**
- `pub fn assign(items: &[String], members: &[Candidate], holders: &BTreeMap<String, MemberId>) -> BTreeMap<String, MemberId>` where `Candidate { id: MemberId, eligible: BTreeSet<String> }` (a member may only get items it lists: a reader the sources it has configured, a worker always all partitions of its pipeline).
- Rules (D5): quota per member `floor(n/m)` plus one for the first `n mod m` members in rendezvous order of `blake3(scope || member)`; an item stays with its live holder while the holder is under quota and eligible; otherwise it goes to the eligible member with the highest `blake3(item || member)` score and room; an item no live eligible member can take is absent from the result.
- Deterministic: the same input gives the same output whatever the order of `members`.

- [ ] **Step 1: Write the failing tests:**
  - unit: `one_member_gets_everything`, `sixteen_over_three_is_six_five_five`, `more_members_than_items_leaves_some_empty`, `ineligible_member_gets_nothing`, `sticky_holder_keeps_items_within_quota`
  - `proptest`: `balanced` (max - min <= 1 among members eligible for everything), `deterministic_under_member_permutation`, `join_moves_at_most_quota` (adding one member moves at most `ceil(n/(m+1))` items), `leave_moves_only_the_leavers_items` (with holders = previous assignment).
- [ ] **Step 2: Run** `cargo test -p walle-core cluster::assign` — Expected: FAIL.
- [ ] **Step 3: Implement** `assign`.
- [ ] **Step 4: Run** — Expected: PASS (proptest default 256 cases).
- [ ] **Step 5: Commit** `feat(cluster): balanced sticky rendezvous assignment`.

---

### Task 3: `cluster` config, the mode guard, heartbeat fields

**Files:**
- Modify: `crates/bin/walle/src/{config.rs,heartbeat.rs,run.rs,check.rs,describe.rs}`, `crates/core/src/instances.rs`, `crates/log-sql/src/instances.rs`, `examples/walle.yaml`, the config schema (`crates/core/src/config_schema.rs`)
- Test: `config.rs` unit tests, `crates/bin/walle/tests/e2e.rs` (ignored)

**Interfaces:**
- Config:
  ```yaml
  cluster:
    mode: single          # single | distributed
    lease_ttl: 10s        # 3s..5min
    renew_interval: 2s    # renew_interval * 3 <= lease_ttl
    safety_margin: 2s     # < lease_ttl - renew_interval
  sources:
    - id: main
      takeover_terminate: true   # distributed only (D6)
  ```
  `cluster` omitted = `mode: single`. `takeover_terminate` is accepted in `single` mode and ignored (documented).
- `InstanceReport` gains `cluster: Option<ClusterReport { mode: ClusterMode, leads: Vec<String>, partitions: BTreeMap<String, Vec<u32>> }>` (serde default, so older rows deserialize; `None` means an older walle, treated as `single`).
- Mode guard in `run.rs`, before any reader or worker starts and only for processes with the reader or worker role. Under a transaction-level advisory lock (`CLUSTER_MODE_LOCK`): list non-stale instances, and if none conflicts, upsert this process's instance row right away (an early heartbeat with its mode), so two processes starting together cannot both pass. `distributed` conflicts with any live instance listing `single` (or no `cluster`) with the reader or worker role; `single` conflicts with any listing `distributed`. On conflict the process logs which instance blocks it and retries for up to `STALE_AFTER + 5 s` (so a crashed instance's row going stale does not cause a crash loop), then fails with `RunError::ClusterModeConflict { ours, theirs, instance, hostname }`, exit 1, message naming the fix ("stop it first; see Upgrades → single to distributed").
- The single-mode epoch becomes `max(unix_millis(), highest epoch in writer_epochs and consumer_offsets + 1)`, read once at start (D2, D3).
- `walle describe` and the config digest omit `cluster` when it is absent, so a single user's digest does not change on upgrade.

- [ ] **Step 1: Write the failing tests**: `simultaneous_starts_in_both_modes_one_refuses` (e2e), `crashed_single_instance_delays_distributed_start_until_stale` (e2e), `single_epoch_exceeds_recorded_epochs` (unit with a stub query), `config_digest_unchanged_without_cluster` (unit, golden digest), config `cluster_defaults_to_single`, `cluster_rejects_renew_interval_too_long`, `cluster_rejects_safety_margin_too_large`, `takeover_terminate_defaults_true`; e2e `distributed_refuses_to_start_beside_single` and `single_refuses_to_start_beside_distributed` (spawn two binaries against one system DB).
- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement**; `walle check` prints the mode; `walle describe` shows the `cluster` block; the config reference generator picks up the new keys.
- [ ] **Step 4: Run** `cargo test -p walle config::` and the two e2e tests — Expected: PASS. `just ci` green.
- [ ] **Step 5: Commit** `feat(config): cluster mode with a guard against mixing modes`.

---

### Task 4: `claim` and owner-fenced parking writes

**Files:**
- Modify: `crates/core/src/{log.rs,parking.rs}`, `crates/log-sql/src/{postgres.rs,parking.rs}`, `crates/testkit/src/{memory_log.rs,log_conformance.rs,memory_parking.rs,parking_conformance.rs}`, `crates/telemetry/src/metered_log.rs`, `crates/worker/src/{partition.rs,partition/exactly_once.rs}` (pass the fence), every other `ParkingStore` caller (`rg 'ParkingStore|parking\.' crates`: the `dlq` CLI, the API's DLQ routes)
- Test: `log_conformance.rs`, `parking_conformance.rs` (memory and Postgres)

**Interfaces:**
- `LogStore::claim(&self, group, lease, partition) -> Result<Offset, LogError>`: like `join`, and additionally records `lease.epoch` (and `member`) when it is not lower than the stored epoch, also for a group that has committed; lower → `ConsumerFenced`, nothing recorded. `join` is unchanged (single mode keeps using it). Postgres: the join statement with `ON CONFLICT (grp, partition) DO UPDATE SET epoch = excluded.epoch, member = excluded.member WHERE consumer_offsets.epoch <= excluded.epoch`, then the fenced check. The lock-order section of the `postgres.rs` module docs gets a `claim` entry (it locks the `consumer_offsets` row while holding `log_starts` shared; trims take `log_starts` exclusive and never lock `consumer_offsets`; commits lock `consumer_offsets` and never `log_starts`: no cycle).
- `walle_core::parking::OwnerFence { group: ConsumerGroup, partition: u32, epoch: u64 }`. Every partition-scoped mutating `ParkingStore` method used by workers (`park`, the status/attempt update, removals, `tombstone`, `begin_redelivery`, `finish_redelivery`, `abandon_redelivery`, and the retention `record_skip` path) takes `fence: Option<&OwnerFence>`; `Some` checks `SELECT epoch FROM walle.consumer_offsets WHERE grp = $g AND partition = $p FOR SHARE` `<= fence.epoch` in the same transaction (missing row = not fenced), else `ParkError::Fenced { partition, epoch, current }`. Operator paths (DLQ CLI and API) pass `None`. Workers always pass `Some` (both modes, D14).
- Workers map `ParkError::Fenced` like `ConsumerFenced` (fatal in single mode, lost partition in distributed mode).

- [ ] **Step 1: Write the failing conformance tests:**
  - log: `claim_records_epoch_for_committed_group` (commit with 5, claim with 7, commit with 6 → `ConsumerFenced { current: 7 }`), `claim_with_lower_epoch_is_fenced_and_records_nothing`, `claim_fresh_group_starts_at_log_start`, `claim_races_trim_without_truncation` (Postgres, like plan 10's join race test).
  - parking: `fenced_park_is_rejected_and_writes_nothing`, `fenced_redelivery_begin_is_rejected`, `unfenced_operator_calls_still_work`, `stale_park_after_takeover_is_fenced` (owner A epoch 5 parks; B claims with 6; A's park of a new offset → `Fenced`; B's park succeeds).
- [ ] **Step 2: Run** `cargo test -p walle-testkit` and the Postgres conformance suites — Expected: FAIL.
- [ ] **Step 3: Implement** in the memory and Postgres stores; thread the fence through the worker (built from `group`, `partition` and the partition's lease epoch).
- [ ] **Step 4: Run** the suites (PG 17, 15, 19), `cargo test -p walle-worker` and `just ci` — Expected: PASS, existing worker tests unchanged in behaviour.
- [ ] **Step 5: Commit** `feat(log,parking): claim and owner-fenced parking writes`.

---

### Task 5: `LeaseGuard` and the `Coordinator`

**Files:**
- Create: `crates/core/src/cluster/{guard.rs,coordinator.rs}`
- Test: same files (unit, `MemoryLeases` and tokio's paused clock)

**Interfaces:**
- Guards read time through an injectable `GuardClock` (production: `tokio::time::Instant`; tests: a per-member manual clock), so one member's guard can expire while another member in the same test runtime keeps running.
- `LeaseGuard` (cloneable): `epoch() -> u64`, `is_valid() -> bool` (now < deadline and not revoked), `remaining() -> Duration`, `async fn lost(&self)` (resolves when invalid), `revoke_requested() -> bool` and `async fn revoked(&self)` (the coordinator wants it back for a rebalance: finish the tick, then call `release`). Built on `watch` channels; the deadline is `t_send + ttl - safety_margin` of the last successful renewal (D4).
- `Coordinator::spawn(store: Arc<dyn LeaseStore>, member: MemberId, settings: ClusterSettings, scopes: Vec<ScopeSpec>, stop: CancellationToken) -> (CoordinatorHandle, JoinHandle<()>)` where `ScopeSpec { scope: String, items: Vec<String>, kind: ScopeKind::{Readers, Partitions { pipeline }}, digest: String }`.
- `CoordinatorHandle::subscribe(scope) -> watch::Receiver<BTreeMap<String, LeaseGuard>>` (the items this member holds now), `release(&self, name, epoch)` (called by the item's task after it stopped at a boundary), `relinquish(&self, name, epoch, reason)` (the item stopped as lost: drop it from renewals, release it if still valid, and do not re-acquire it for a backoff of 5 s doubling to 1 min), `view() -> ClusterView` (last renewal's snapshot, for heartbeats and metrics).
- Scope policy: `ScopeKind::Partitions` rebalances to quotas (revoking held items targeted elsewhere); `ScopeKind::Readers` is sticky: a live holder is never asked to give a source back, only unheld sources are assigned (D6).
- Loop, every `renew_interval` or on `wait_change`: `renew` → mark `lost` guards invalid → compute `assign` per scope from the renewal's members and leases → for targeted items that are free or expired, `try_acquire` → for held items targeted elsewhere, request revoke → publish. A renewal error leaves guards running until their deadline (they self-fence), then retries with backoff (100 ms → `renew_interval`).
- On `stop`: request revoke of everything, wait (bounded by `shutdown_timeout`) for releases, then `leave`.

- [ ] **Step 1: Write the failing tests** (paused clock, `MemoryLeases`):
  - `guard_expires_at_send_time_plus_ttl_minus_margin`
  - `renewal_failure_lets_guards_self_fence_at_deadline`
  - `two_members_split_sixteen_partitions_eight_eight`
  - `third_member_joins_and_gets_quota_after_revokes`
  - `member_leaves_and_its_partitions_are_taken_after_release_not_after_ttl`
  - `crashed_member_partitions_are_taken_after_ttl` (drop one coordinator without `leave`)
  - `revoke_waits_for_release_before_reassigning`
  - `stop_releases_everything_then_leaves`
  - `relinquished_item_is_released_and_backed_off`
  - `readers_scope_never_revokes_a_live_leader` (a second and third reader join: no revoke; the leader stops: one takes over)
- [ ] **Step 2: Run** `cargo test -p walle-core cluster::` — Expected: FAIL.
- [ ] **Step 3: Implement** guard and coordinator.
- [ ] **Step 4: Run** — Expected: PASS. `just ci` green.
- [ ] **Step 5: Commit** `feat(cluster): lease guards and the coordinator loop`.

---

### Task 6: Workers: leased partitions

**Files:**
- Create: `crates/worker/src/assignment.rs`
- Modify: `crates/worker/src/{lib.rs,partition.rs,partition/exactly_once.rs}`
- Test: `crates/worker/tests/leased.rs` (new, memory stores), `crates/worker/tests/exactly_once.rs`

**Interfaces:**
- `WorkerConfig::partitions` becomes `pub assignment: Assignment` with `Assignment::Static { partitions: Vec<u32>, lease: ConsumerLease }` (today's behaviour; `WorkerConfig::new` builds it) and `Assignment::Leased { member: String, guards: watch::Receiver<BTreeMap<String, LeaseGuard>>, release: Arc<dyn Fn(LeaseName, u64) + Send + Sync> }`. `WorkerConfig::lease` moves into `Static`.
- `PartitionWorker` takes a `PartitionLease { lease: ConsumerLease, guard: Option<LeaseGuard> }` instead of the worker-wide lease. A leased partition starts with `LogStore::claim` (both delivery modes, before any sink open). It calls `self.check_guard()?` before every sink call (`deliver`, `TransactionalSink::open`, every reopen including `resolve_unknown`'s and `open_session`'s retries, `SinkSession::write`), every `commit`, and every parking write (Task 4's fence is the real protection; the check avoids doomed work). Sink calls are raced against `guard.lost()`: under `at_least_once` losing the race is a retryable failure of the batch (nothing committed, nothing parked); under `exactly_once` the partition stops as `Lost` immediately and never reopens or resolves (an EOS write whose result is unknown is the new owner's to reconcile at its open).
- New internal outcome `PartitionStop::{Revoked, Lost, Halted}`. In `Leased` mode: a revoked partition stops at the top of its next loop iteration (where nothing is open) and calls `release`; an invalid guard, `ConsumerFenced` or `ParkError::Fenced` stops it as `Lost` and calls `relinquish`; `SinkFenced` with a valid guard reopens after a backoff (1 s doubling to 30 s); a fatal error (`SinkDiverged`, `LogTruncated`, `Fatal`, a fatal schema error, `SinkOpen`) stops it as `Halted`: the lease stays held, the error is reported (`walle.cluster.partition.halted{pipeline}`, the heartbeat, `PipelineStatus.assignment[].halted`), and the partition restarts after a backoff (30 s doubling to 5 min). In `Static` mode all of these remain fatal as today.
- `purge_oldest` and `expire_dead` run only in the partition task of partition 0 (in `Static` mode, the one holding partition 0 as today; check where they run now and keep one call site per pipeline).
- `Worker::run` in `Leased` mode: watches the guard map; starts a `PartitionWorker` task for each newly held partition (its own child `CancellationToken`) and cancels on revoke or loss; readiness is true once the first map has been applied (a member with zero partitions is ready).
- Exactly-once: the session open already commits *W* with the lease epoch before settling (plan 5b F-a); it now uses the partition's epoch. `SinkCommit.epoch` is the partition's epoch.

- [ ] **Step 1: Write the failing tests** in `crates/worker/tests/leased.rs`:
  - `leased_worker_delivers_only_held_partitions`
  - `revoke_stops_at_tick_boundary_then_releases` (a sink that blocks mid-batch; revoke; assert the batch completes and commits before `release`)
  - `lost_guard_stops_before_next_sink_call` (expire the guard while a batch is parked in the sink; assert no further `deliver` and no commit)
  - `stalled_member_resumes_without_acting_on_lost_partitions` (member A's parking store and sink are wrapped by a test gate that blocks A *after* its guard check and before the write; advance A's `GuardClock` past the deadline; B claims and delivers; release A's gate: A's park is `Fenced`, its sink call loses the race, no commit lands)
  - `consumer_fenced_stops_one_partition_not_the_worker`
  - `slow_sink_call_succeeds_while_renewals_succeed` (a 20 s sink call with `lease_ttl: 10s` and successful renewals completes and commits)
  - `sink_call_loses_race_when_guard_is_lost`
  - `fatal_partition_error_halts_without_cascade` (a sink that returns a length-mismatched outcome on one partition: that partition halts on member A, others keep flowing, A keeps running; kill A: B halts it too and keeps running)
  - `sink_fenced_with_valid_guard_reopens`
  - `pipeline_maintenance_runs_on_partition_zero_holder_only`
  - `parked_runs_follow_the_partition_to_its_new_owner` (park on member A, move the partition, member B redelivers in order)
  - in `exactly_once.rs`: `eos_partition_moves_between_members_exactly_once`, `eos_pending_redelivery_settled_by_new_owner`
- [ ] **Step 2: Run** `cargo test -p walle-worker` — Expected: FAIL.
- [ ] **Step 3: Implement.** Keep the `Static` path behaviourally identical; `rg 'config.lease|\.partitions'` in the worker and `run.rs` (including the `run.rs` unit test asserting `config.lease.epoch`) to catch every use, and update test struct literals mechanically.
- [ ] **Step 4: Run** `cargo test -p walle-worker` and `just ci` — Expected: PASS, every existing worker test's assertions unchanged.
- [ ] **Step 5: Commit** `feat(worker): leased partition assignment with self-fencing`.

---

### Task 7: Reader high availability

**Files:**
- Create: `crates/bin/walle/src/reader_ha.rs`
- Modify: `crates/sources/postgres/src/source.rs` (a takeover hook), `crates/core/src/health.rs` (a `standby` state)
- Test: `reader_ha.rs` unit tests (memory stores, a fake source), `crates/bin/walle/tests/reader_failover.rs` (new, ignored, multi-process)

**Interfaces:**
- `ReaderSupervisor::new(source: Arc<dyn Source>, emitter_factory: impl Fn(LeaseGuard) -> Arc<dyn Emitter>, guards: watch::Receiver<BTreeMap<String, LeaseGuard>>, release, readiness: ReadyFlag)` and `run(stop)`: loop { wait for the `reader:<src>` guard → build the emitter with the guard's epoch (`WriterLease { writer: "reader:<src>", epoch }`) → `source.run(emitter, child_token)` where `child_token` is cancelled on `guard.lost()`, `guard.revoked()` or `stop` → on revoke or stop, after `run` returns, `release`; on loss, do not release }. The source's own first step (`emitter.fence(&["backfill:<src>"])`) runs with the new epoch, so the old leader's writers are fenced before the first append.
- The emitter checks the guard before each append (`LogEmitter::with_guard(guard)`; an invalid guard fails the append with a new transient `LogError::LeaseLost`, which never acknowledges the LSN).
- A start that finds the slot busy (etl `InvalidState`, or the existing 60 s wait expiring) is retried while the guard is valid (with `takeover_terminate`, terminating again), never fatal. Other fatal reader errors halt the source on its leader with backoff (30 s doubling to 5 min) and are reported, like `Halted` partitions.
- **Audit of reader-side system-DB writes** (Step 1): the etl state store, backfill progress (`BackfillStore`), the schema registry. For each, record in the task report whether a stale leader's late write can regress state the new leader relies on; where it can, condition the write on the writer epoch (`WHERE (SELECT epoch FROM walle.writer_epochs WHERE writer = $w) <= $mine`) or check the guard right before it, with a test.
- Readiness: a reader in `distributed` mode is ready as `standby` while it holds no lease, and as `leader` once its source is ready (the existing slot checks). `/readyz` stays 200 for a standby; in distributed mode only, the JSON body gains `role_state: leader | standby` per reader. The emitter's new transient `LogError::LeaseLost` is added to every exhaustive match (error classification, `Interrupt::from`); the single path never produces it.
- `takeover_terminate` (D6): `PostgresSource` gains `with_takeover(TakeoverPolicy { terminate_after: Duration })`. Before starting etl, if the slot is active under a pid for longer than `terminate_after` (= `lease_ttl`) while this process holds the lease, run `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active_pid = $2` on the source (log WARN with the pid; count `walle.cluster.lease.events{event="walsender_terminated"}`). Off: keep the existing 60 s wait for the slot.

- [ ] **Step 1: Audit** the reader-side writes listed above and write down the result.
- [ ] **Step 1b: Write the failing unit tests**: `busy_slot_start_is_retried_not_fatal`, `fatal_reader_error_halts_source_with_backoff`, `standby_is_ready_and_runs_nothing`, `leader_fences_with_lease_epoch_before_first_append`, `lost_lease_cancels_source_and_does_not_release`, `revoke_stops_source_then_releases`, `append_after_guard_deadline_is_lease_lost`.
- [ ] **Step 2: Write the failing multi-instance tests** in `reader_failover.rs`. Tests that need a hook use two in-process instances (`run_with_hooks`, each with its own instance id and cancellation token; "kill" = abort its task); the others spawn two `walle --roles=reader,worker` binaries (`mode: distributed`, one source, one webhook pipeline):
  - `reader_failover_after_kill_resumes_within_bound`: 4 writers; kill -9 the leader; assert the standby leads within `lease_ttl + renew_interval + 10 s`, and every row arrives with per-key order (at-least-once check).
  - `reader_takeover_with_append_in_flight_loses_and_duplicates_nothing` (in-process): a `RunHooks::log_layer` holds the leader's append (a) before it reaches the store and (b) after it committed but before it returns (so the LSN is not confirmed); for each case let the lease expire, let the standby take over, then release the held append; assert the log holds every source row exactly once (`walle.log_batches` decoded, positions strictly increasing per partition for writer `reader:<src>`).
  - `graceful_handover_is_fast`: SIGTERM the leader; the standby leads within 5 s.
  - `stalled_leader_walsender_is_terminated` (SIGSTOP the leader; standby terminates the walsender and streams; SIGCONT the old leader: it finds its guard invalid, appends nothing, and becomes a standby).
- [ ] **Step 3: Run** — Expected: FAIL.
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run** the unit tests, then `cargo test -p walle --test reader_failover -- --ignored` on PG 17 — Expected: PASS. Record failover times in the task report.
- [ ] **Step 6: Commit** `feat(reader): lease-elected readers with standbys and fenced takeover`.

---

### Task 8: Wiring `distributed` mode in `run.rs`; `walle cluster status`

**Files:**
- Create: `crates/bin/walle/src/cluster_cmd.rs`
- Modify: `crates/bin/walle/src/{run.rs,cli.rs,heartbeat.rs,check.rs,describe.rs,main.rs}`
- Test: `crates/bin/walle/tests/e2e.rs` (ignored), `cli.rs` unit tests

**Interfaces:**
- In `distributed` mode `run.rs` builds `PgLeases` on a pool of 2 connections (renewal plus acquire) and its listener (3 connections per process in all), spawns one `Coordinator` with scope `readers` (items: this process's sources, when it has the reader role) and one scope `workers:<pipeline>` per pipeline (items: `0..partitions`, when it has the worker role), then builds readers through `ReaderSupervisor` and workers with `Assignment::Leased`. In `single` mode nothing here runs.
- Heartbeat: `ClusterReport` from `CoordinatorHandle::view()`.
- Shutdown order: cancel → readers and workers stop at boundaries and release → coordinator `leave` → janitor → telemetry flush; all inside `shutdown_timeout`.
- `walle cluster status [--json]`: mode of each instance, members per scope, every lease (holder hostname, epoch, age, expiry), and warnings (items with no holder for more than `lease_ttl * 2`, config drift). Read-only; runs the check-only migration gate like the other operator commands.
- `walle check --connect`: a `cluster` finding (mode conflict = fail; unheld items = warn).
- The `backfiller` role's CLI help says it is part of the reader for now (D7).

- [ ] **Step 1: Write the failing tests**: `single_mode_writes_no_cluster_rows` (e2e: start `--roles=all` with no `cluster`, deliver, assert `walle.leases` and `walle.members` empty), `distributed_all_roles_single_process_delivers` (one process, `mode: distributed`: same results as single), `cluster_status_lists_leases_json`, `clean_stop_leaves_no_members`.
- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the tests and `just ci`; also `cargo test -p walle --test e2e -- --ignored` on PG 17 (the whole existing e2e suite stays green in single mode).
- [ ] **Step 5: Commit** `feat(run): distributed mode wiring and walle cluster status`.

---

### Task 9: Telemetry

**Files:**
- Modify: `crates/telemetry/src/{instruments.rs,lib.rs,config.rs}`, `crates/core/src/cluster/coordinator.rs` (recording points), `crates/bin/walle/src/run.rs`
- Test: `crates/telemetry` unit tests with the in-memory exporter (`testing.rs`)

**Interfaces:**
- `ClusterMetrics::new(&meter)` with the instruments of D11: `walle.cluster.members{scope}` (gauge), `walle.cluster.leases.held{scope}` (gauge), `walle.cluster.lease.events{scope,event}` (counter; `acquired`, `released`, `lost`, `expired_taken`, `walsender_terminated`), `walle.cluster.rebalance.duration{pipeline}` (histogram, seconds, from the first target change to the member holding its full target), `walle.cluster.renew.duration` (histogram), `walle.reader.leader{source}` (gauge 0/1), `walle.cluster.config_drift{pipeline}` (gauge 0/1).
- In distributed mode only, resource attribute `service.instance.id = <instance uuid>` on the meter and tracer providers (`telemetry::init` takes `Option<instance id>`); single mode's resource is unchanged.
- `walle.cluster.partition.halted{pipeline}` (gauge, halted partitions on this member).
- Spans: `cluster.acquire` and `cluster.release` (attributes `lease`, `epoch`), and a `partition.handover` event on the worker span when a partition starts or stops with its reason.
- Label cardinality: `scope` is bounded by the number of pipelines plus one.

- [ ] **Step 1: Write the failing tests**: `cluster_metrics_record_lease_events`, `distributed_resource_has_service_instance_id`, `single_resource_is_unchanged`.
- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement**; add the new metrics to `site/src/content/docs/operations/monitoring.md` in Task 14 (list them in the task report).
- [ ] **Step 4: Run** `cargo test -p walle-telemetry` and `just ci` — Expected: PASS.
- [ ] **Step 5: Commit** `feat(telemetry): cluster metrics and service.instance.id`.

---

### Task 10: API and UI

**Files:**
- Create: `crates/api/src/routes/cluster.rs`, `ui/src/pages/overview/cluster-card.tsx`, `ui/src/pages/pipeline/assignment-table.tsx`
- Modify: `crates/api/src/{dto.rs,status.rs,state.rs,openapi.rs}`, `crates/api/src/routes/{mod.rs,sources.rs,pipelines.rs}`, `openapi.json`, `ui/src/api/schema.gen.ts`, the source card and pipeline page under `ui/src/pages/`, `crates/bin/walle/src/run.rs` (API state gets a `LeaseStore` reader)
- Test: `crates/api` route tests, UI component tests (vitest), `ui-e2e` fixture update if the overview snapshot covers the new card

**Interfaces:**
- `GET /api/v1/cluster` (viewer): `{ mode, members: [{scope, instance, hostname, roles, joined_at, expires_in_ms, digest}], leases: [{name, kind, source?, pipeline?, partition?, holder?, hostname?, epoch, acquired_at, expires_in_ms}] }`. In `single` mode: `{ mode: "single", members: [], leases: [] }`.
- `SourceStatus.leader: Option<{ instance, hostname, since, epoch }>` and `standbys: Vec<{instance, hostname}>`; `PipelineStatus.assignment: Vec<{ partition, instance?, hostname?, epoch? }>` (an unheld partition has no instance). Absent in single mode (`null`), so existing clients are unaffected.
- UI: overview cluster card (mode, members per role, unheld items highlighted); source card shows "leader: host (since …)" and the standby count; pipeline page gets a partition → instance table with epochs. Nothing editable. Hidden in single mode.

- [ ] **Step 1: Write the failing tests**: route tests `cluster_single_mode_is_empty`, `cluster_lists_members_and_leases`, `pipeline_status_has_assignment`, `source_status_has_leader`; UI tests `cluster card renders members and highlights unheld`, `assignment table lists partitions`, `single mode hides cluster card`.
- [ ] **Step 2: Run** `cargo test -p walle-api` and `just ui-check` — Expected: FAIL.
- [ ] **Step 3: Implement**; regenerate `openapi.json` and the TS schema with the existing `just` recipes.
- [ ] **Step 4: Run** both again plus the docs-reference test (`crates/bin/walle/tests/docs_reference.rs`) — Expected: PASS.
- [ ] **Step 5: Commit** `feat(api,ui): cluster view, reader leaders and partition assignment`.

---

### Task 11: Worker handover tests across processes

**Files:**
- Create: `crates/bin/walle/tests/worker_handover.rs` (ignored, Docker)
- Modify: the shared spawn harness in `crates/bin/walle/tests/` (extract the `CARGO_BIN_EXE_walle` spawner from `e2e.rs` into a `tests/common/` module if it is not shared already)

**Tests:**
- `scale_workers_one_to_three_to_one_keeps_order_and_loses_nothing`: one reader process, worker processes started and stopped (SIGTERM) on a schedule; webhook receiver; check no loss and the at-least-once order rule (D10).
- `kill_worker_partitions_move_after_ttl`: kill -9 one of three; its partitions are delivered by the others within `lease_ttl + renew_interval + 5 s`.
- `eos_kafka_scale_and_kill_delivers_each_change_once`: Kafka `exactly_once` pipeline, three workers, two kills and one join; exact per-key sequence.
- `worker_beyond_partitions_stands_by`: `log.partitions: 2`, three workers: one holds nothing, is ready, and takes over when another stops.

- [ ] **Step 1: Write the tests.**
- [ ] **Step 2: Run** `cargo test -p walle --test worker_handover -- --ignored` on PG 17 — Expected: PASS (they exercise Tasks 6 and 8). A failure is a bug in those tasks: fix there, with a regression test at the lowest level that shows it.
- [ ] **Step 3: Commit** `test: worker handover across processes`.

---

### Task 12: Multi-process chaos test

**Files:**
- Create: `crates/bin/walle/tests/distributed_chaos.rs` (ignored, Docker)

**Design** (like `retention_chaos.rs`, but with real processes):
- Containers: source Postgres, system DB Postgres, Kafka; a webhook receiver in the test process.
- Processes: 2 × `--roles=reader`, 3 × `--roles=worker`, 1 × `--roles=api`, all `cluster.mode: distributed`, `lease_ttl: 6s`, `renew_interval: 1s`, `log.partitions: 8`.
- Pipelines: `hooks` (webhook, `at_least_once`, the receiver fails 2 % of calls at random) and `eos` (Kafka, `exactly_once`).
- Load: 8 writers, each updating its own keys with a per-key version counter, for 120 s; then quiet until every pipeline has delivered every version, or a 120 s drain deadline fails the test.
- Chaos, every 5 to 10 s, one of: kill -9 a random reader or worker and restart it 1 to 3 s later; SIGSTOP a random worker or reader for `lease_ttl + 3 s` then SIGCONT; start a 4th worker; SIGTERM a worker. At least 12 events per run, at least two of each kind; the seed is printed and can be fixed with `WALLE_CHAOS_SEED`.
- Checks: (1) every version of every key reached both pipelines; (2) `eos`: each (key, version) exactly once and in version order per key; (3) `hooks`: per key the deliveries split into runs of consecutive versions, each run starting at or below the highest version delivered before it (a replay from a committed offset) and stepping by exactly 1 inside the run; the last delivered version is the key's last; (4) `walle.log_batches` holds each source change once (decode, group by writer and position); (5) no process exited with an error other than our kills; (6) `walle cluster status --json` at the end shows every partition and source held.
- Run with `cargo test -p walle --test distributed_chaos -- --ignored --nocapture`.

- [ ] **Step 1: Write the test** and a mutant check: temporarily make the worker skip the guard check before `deliver` (a `cfg(test)`-free env switch is not allowed in production code, so do it as a local patch, not committed) and confirm the test fails on ordering or duplicates; record the result in the task report.
- [ ] **Step 2: Run** it 5 times on PG 17 and once each on PG 15 and 19 — Expected: PASS every run. Record durations, event counts and change counts.
- [ ] **Step 3: Commit** `test: distributed chaos with kills, stalls and rebalances`.

---

### Task 13: Local scale-out measurement (or a recorded deferral)

**Files:**
- Modify: `bench/src/main.rs` (a `--receiver-latency <ms>` option on the bench's receiver and a `--workers <n>` option that runs n worker processes in `distributed` mode), `HANDOFF.md`

- [ ] **Step 1:** Add the options. `--workers 1` without `--distributed` stays today's bench.
- [ ] **Step 2:** If the host is quiet (1-minute load under 3 before each run, nothing else heavy running), run 500k rows, 16 partitions, receiver latency 20 ms, workers 1 / 2 / 4, `--repeat 3`; record delivered rows/s and receiver p50/p99. Otherwise record "deferred: host not quiet" with the load figures. Never on CI.
- [ ] **Step 3: Commit** `bench: worker scale-out with sink latency`.

---

### Task 14: Docs and final verification

**Files:**
- Create: `site/src/content/docs/concepts/scaling.md`
- Modify: `site/src/content/docs/{faq.md,concepts/architecture.md,deployment/kubernetes.mdx,deployment/helm.md,operations/upgrades.md,operations/tuning.md,operations/monitoring.md,limitations.md}`, the configuration and CLI reference pages, `README.md` (one line), `HANDOFF.md` ("Distributed mode (plan 12a)" section)

- [ ] **Step 1: Write** `concepts/scaling.md`: what scales and what cannot (one walsender per source), `cluster.mode`, leases and epochs in plain words, failover times (crash, stall, graceful), partition count as the parallelism limit, the residual (D4), backfills follow the reader (D7), `takeover_terminate`.
- [ ] **Step 2: Update** the FAQ "Can I run several replicas?" (yes, in distributed mode), architecture roles table, Kubernetes "Splitting roles" (example manifests for reader ×2, worker ×N, api ×N with `RollingUpdate`; CI's kubeconform covers them), Helm page (still planned, now 12b), Upgrades ("Single to distributed" and back, D12), Tuning (connections per role: +3 in distributed mode for the coordinator's pool and its listener; janitor per process; renew load), Monitoring (D11 metrics), Limitations.
- [ ] **Step 3: Write** the HANDOFF section: design, decisions, suites with timings, failover measurements, deferred items.
- [ ] **Step 4: Verify:** `just ci`; `cargo deny check advisories licenses sources`; `cargo +1.95 check --workspace --locked`; `just ui-check`; the docs build (`just docs` or the site's check recipe); `cargo test --workspace --no-fail-fast -- --ignored` on PG 17, 15 and 19 (Docker). Record counts and times.
- [ ] **Step 5: Commit** `docs: distributed mode`.

---

## How each delivery guarantee survives (12a)

- **`at_most_once`** (commit, then deliver): a partition moving between commit and delivery loses that batch, which the guarantee allows. Nothing else changes.
- **`at_least_once`** (deliver, then commit; park on failure): the new owner starts at the committed offset, so anything the old owner delivered but did not commit is delivered again (allowed). Order per key: one owner at a time (lease, guard check before every sink call, sink calls raced against the guard); `claim` fences the old owner's commits before the new owner delivers anything, and D14 fences its parking writes, so a stale owner cannot commit or park after the takeover; parked runs follow the partition (keyed by partition), and the retry path still runs before the log path in one task. Residual: a sink request the stale owner had already sent (D4).
- **`exactly_once`**: unchanged protocol, plus `claim` before the open. The new owner's open fences the old session at the sink (Kafka `transactional.id`, NATS fence marker) and reconciles *K* against *W*; a stale owner's transaction is fenced at the sink, its log commits by `claim`, its parks and redelivery records by D14, and it never reopens after losing its guard. None of this depends on clocks; clocks only decide how soon a takeover happens.
- **The log itself**: one writer per source by lease plus epoch fencing on every append, replay dedupe by position: no loss, no duplicate entries, order per key kept, across reader failover.
- **Retention**: no change; only the lease holder moves a group's committed offset, and the janitor needs no leader.

---

# 12b (outline): Helm chart and role-split topology

**Goal:** `helm install walle oci://ghcr.io/walle-io/charts/walle` runs either a single-container release or a distributed one.
- `deploy/helm/walle`: `apiVersion: v2`, Helm 3.8+ and 4.x. `mode: single | distributed`. Single: one `--roles=all` Deployment, `replicas: 1`, `Recreate`, `WALLE_SYSTEM_DB_MIGRATIONS=auto`. Distributed: Deployments `reader` (default 2), `worker` (default 2), `api` (default 2, with `ui`), each `RollingUpdate`, `terminationGracePeriodSeconds >= shutdown_timeout + 10s`, and `cluster.mode: distributed` in the rendered config.
- Migrations (owner decision): `migrations.strategy: hook` (default; a `pre-install,pre-upgrade` hook Job running `walle migrate`, `hook-delete-policy: before-hook-creation,hook-succeeded`, pods on `verify`), `initContainer`, or `auto`.
- Config from `values.config` rendered into a ConfigMap (or `existingConfigMap`); secrets only by reference (`existingSecret`, keys mapped to the `${NAME}` variables); checksum annotations roll pods on config change.
- Probes on the admin port (`/livez`, `/readyz`); admin port never in a Service; optional `ServiceMonitor` (`metrics.serviceMonitor.enabled`); Service for the API/UI; optional Ingress.
- PDB per role (`maxUnavailable: 1`); HPA templates off by default (worker: CPU, `maxReplicas` capped by a values comment at `log.partitions`, scale-down stabilization 300 s; API: CPU); pod security as in the example manifests (uid 65532, read-only root, no capabilities); topology spread for readers.
- CI: `helm lint`, `helm-unittest` (template tests), `kubeconform -strict` on `helm template` for a values matrix, and `ct install` on kind (`helm/kind-action`, `helm/chart-testing-action`) with an in-cluster Postgres serving as both source and system DB, asserting one change reaches a webhook receiver pod. If the kind job costs more than about 10 minutes, it runs on `main` and weekly only.
- Publishing: the release workflow packages the chart (version = app version) and pushes it to `oci://ghcr.io/walle-io/charts` on release tags only, with `cosign` signing if the image is signed by then; no tag until the owner says.
- Docs: `deployment/helm.md` rewritten (install, values reference, single vs distributed, migrations, upgrades).

# 12c (outline): per-source log namespaces

**Goal:** a source's changes go to its own partition range, so a pipeline reads only its source's entries and `discard: block` stops only the offending source (plan 10 D7's follow-up).
- Layout options to decide in that plan: partition ranges per source in one `log_heads`/`log_batches` space (`partition = base(source) + partition_for(key, n_source)`), or a `namespace` column on every log table. Per-source partition counts.
- Migration of an existing log (new appends go to the namespace; workers drain the shared range first, then switch, per pipeline, with a recorded boundary), the retention janitor and backlog limits per namespace, `AppendGate` per source, assignment scopes per (pipeline, namespace).
- Measured gain: read amplification today is `sources - 1` foreign entries per useful one per pipeline.

# 12d (outline): JetStream `LogStore`

**Goal:** a second log backend for deployments that outgrow one system DB's write rate, passing the same `log_conformance` and retention conformance suites.
- One stream per walle partition (gap-free stream sequence as the offset), or one stream with subject-per-partition and subject sequences; writer fencing with `Nats-Expected-Last-Subject-Sequence` per writer subject plus an epoch header checked on read; position-based replay dedupe kept in the system DB (not the time-based `Nats-Msg-Id` window); consumer offsets and floors in a KV bucket with CAS on revision; `wait_for` by an ordered consumer; retention via the stream's own limits only where they match `block`/`old` semantics, the janitor otherwise. The system DB stays for parking, controls, schemas, leases.
- Its own risk probe first: the cost and correctness of fencing two writers (reader and backfiller) on shared partitions.
