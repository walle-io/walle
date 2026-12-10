# Plan 15 (log identity in exactly-once sink commits): decisions

Companion to `2026-12-13-log-identity.md`. It closes the residual risk left by plan 14's resume guard (decision E8 in
`2026-12-12-single-container-decisions.md`, last "Deferred minors" entry). Each entry gives the question, the choice and
why. Entries marked **owner** need the owner's answer before execution. The rest are calls within the brief and the
standing decisions: reliability and consistency first, per-key order and the delivery guarantees hold, single-container
mode keeps working, upgrades are safe with no data loss, minimal infrastructure, nothing is added to the source DB,
maintained libraries, no benchmarks on GitHub runners, no release until the owner says.

Status: **Revision 1 (owner approval 2026-12-10, "Approve it"): approved as written; execution record below.**

Owner items (answered by the approval above), most important first: **L3** (positions written before this change), **L1** (what the identity names),
**L6** (check order). The rest follow from them.

## The gap

An `exactly_once` sink stores its position as a walle log offset *K* (Kafka: the consumer group's committed offset; NATS:
the offset marker). On start the worker reconciles *K* against walle's committed offset *W*. Since E8 a *K* past the log's
end stops the partition with `SinkAheadOfLog`. A *K* inside the log is still trusted. A new or moved system DB whose log
has already grown past *K* before the worker first starts passes, for example when the reader ran while the worker was
stopped. The worker then catches *W* up to *K* and skips the new log's entries `[W, K)`. Those offsets never named the
same entries. Nothing in the sink's commit says which log *K* belongs to.

## Facts the answers rest on

- **Offsets are per physical log, and a log is a system DB.** Namespaces (plan 12c) carve physical partitions out of
  one DB. A namespace's partition `i` continues the shared range's stream from `E_i` (N2). Slots are never reused.
  So inside one system DB, a pipeline's offsets never restart. Offsets restart only with a new DB.
- **The sink's commit is written only by the worker**, through `SinkSession::write(batch, SinkCommit)`, and read back
  by `TransactionalSink::open`. Both sinks already version their format: Kafka metadata `walle:1:<S>` (legacy) and
  `walle:2:<S>:<epoch>`; NATS marker JSON `{"v":1,...}` with `deny_unknown_fields`.
- **Every start of an `exactly_once` pipeline commits *W*** (`reconcile` → `commit_walle`), so any group whose sink
  holds a genuine *K* for a log also has a `consumer_offsets` row in that log.
- **Downgrades across a migration are refused**: a binary will not start on a schema with migrations it does not know.
  Both backends gain a migration here, so a binary that cannot read the new commit format never runs on a DB whose
  sinks may hold it.
- **A restored backup is byte-identical to the DB it came from**, its identity included.

## Decisions

- **L1 (owner). One identity per system DB, not per namespace.** A UUID created with the log, stored in the system DB,
  the same for every namespace and every view. Why: offsets are unique per DB (facts above), so a per-namespace
  identity adds nothing. It would also break a pipeline that crosses from the shared range into its namespace (N2),
  whose *K* is legitimately carried across that boundary. Alternative: per namespace. Rejected for that reason.
- **L2. Storage and generation.**
  - Postgres: migration `0020_log_identity.sql` adds `walle.log_meta.log_id uuid NOT NULL DEFAULT gen_random_uuid()`
    (built in since PG 13; walle supports 15–19). An existing row gets its id from the migration. A fresh DB gets it
    when `init_meta` inserts the row.
  - SQLite: migration `0008_log_identity.sql` adds `walle_meta.log_id TEXT` and fills it with a random version-4 UUID
    built from `randomblob(16)`. SQLite's `ALTER TABLE` cannot add a `NOT NULL` column with a non-constant default, so
    a NULL or unparsable value is reported as a corrupt system DB when the identity is read.
  - The id is generated in SQL, so no `uuid` feature is added. Rust only parses it. `walle_core` already depends on
    `uuid`.
  - Read once per log handle and cached: it never changes.
- **L3 (owner). Positions committed before this change carry no identity. They are accepted, and stamped by the next
  transaction, only when the pipeline's consumer group already existed in this log when the log gained its identity.
  Otherwise the start refuses.**
  - Mechanism: the same migration records every group that has a `consumer_offsets` row at that moment, in a new table
    `log_identity_legacy (grp)`. A fresh DB records none.
  - Why it is safe: a commit without an identity was written by an older binary. That binary wrote it against a log
    that existed before this migration. If this log held the group then, the commit is this log's, the common upgrade
    case. If not (a DB created by the new binary, or a group this log first saw later), the commit must belong to
    another log: exactly the gap.
  - Stamping is lazy: the next sink transaction of that partition carries the identity, as every transaction does.
    An idle partition stays unstamped. That is harmless: on this DB it is accepted as before, and on any other DB it
    is refused.
  - Alternatives:
    - *Accept every unstamped position once.* This leaves the gap open for any partition idle across the upgrade, and
      for a DB moved at the time of the upgrade. Rejected.
    - *Refuse every unstamped position.* Every `exactly_once` upgrade would stop until each pipeline gets a new sink
      position, and a new position starts at *W*, redelivering `[W, K)`: duplicates. Rejected.
    - *Accept if the DB was upgraded, regardless of group.* Simpler, one flag instead of a table. It misses a pipeline
      added after the upgrade that reuses another deployment's sink prefix. Rejected: the table costs one row per
      group.
  - Residual: a move to a new DB made *by an older binary*, upgraded afterwards, records the new DB's groups as legacy.
    That procedure already sets new sink positions (E8, step two), and `SinkAheadOfLog` still covers a *K* past the
    end.
- **L4. Commit formats.**
  - Kafka writes `walle:3:<S>:<epoch>:<log_id>` (hyphenated, lowercase). It reads `walle:3`, `walle:2` and `walle:1`;
    the latter two read as "no identity". A `walle:3` value whose id does not parse is the existing fatal error
    ("consumer group … holds offsets walle did not write"). 36 characters fit easily under Kafka's
    `offset.metadata.max.bytes` default of 4096.
  - NATS writes marker version 2: `{"v":2,"kind":…,"next":…,"seq":…,"epoch":…,"log":"<log_id>"}`. It reads v1
    (no identity) and v2. A fence marker copies the identity of the commit it copies, as it copies the rest.
  - A sink writes the old format when the commit has no identity. The worker never does that. It exists so tests can
    seed pre-upgrade positions through the real sink, and so a `SinkCommit` without an identity has an unambiguous
    encoding.
- **L5. Interface.**
  - `walle_core::log::LogId(Uuid)`, `Copy`, displayed hyphenated and lowercase, with `FromStr`.
  - `SinkCommit` gains `log: Option<LogId>`. `same_position` still compares only `next` and `seq`. The identity is not
    part of the position, like `epoch`.
  - `LogStore::identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError>`, where
    `LogIdentity { id: LogId, accepts_legacy: bool }`. It has no default: a wrapper must delegate, as with
    `shared_end`.
  - Alternative: hand the id to the worker at construction. Rejected: every composition site would have to fetch and
    pass it, and the trait keeps it next to the offsets it qualifies.
- **L6 (owner). Where the check runs, and in what order.** The check runs in `reconcile`, at start, before anything is
  delivered and before walle commits any offset of its own. The one thing a start does first is join a group with no
  committed offset at the log start (offset 0), as every start does; a refused start can leave the group there, and
  that skips nothing (Ruling D). The order:
  1. The sink's commit has an identity that differs from the log's: stop with **`SinkLogMismatch`**.
  2. *K* < *W*: `SinkDiverged`, unchanged.
  3. *K* > *W* and *K* past the log's end: `SinkAheadOfLog`, unchanged.
  4. No identity and `accepts_legacy` is false: stop with **`SinkPositionUnidentified`**.
  5. Otherwise, as today.

  Why this order:
  - A mismatched identity explains a divergence or a too-high *K*, so it is reported first.
  - An unidentified *K* past the end still gets E8's more concrete message. That also keeps plan 14's guard tests
    passing unchanged: they seed positions without an identity on fresh logs.

  The check runs only at start. A reopen during the run (`resolve_unknown`) compares positions only: anything that
  committed in between at the sink went through this worker or fenced it.
- **L7. The errors.** Both stop the partition with **Halted**, like `SinkDiverged` and `SinkAheadOfLog`. There is no
  escape hatch, as in E8: the remedy is a new sink position, which the operator already controls. The exact messages
  (`{remedy}` is E8's text: ``Give the pipeline a new sink position (Kafka: new `transactions.group_prefix` and
  `transactions.transactional_id_prefix`; NATS: a new `transactions.offsets_prefix`), then restart``):
  - `SinkLogMismatch { pipeline, partition, sink: u64, sink_log: LogId, walle_log: LogId }`:
    `pipeline {pipeline}, partition {partition}: the sink's committed position (offset {sink}) belongs to walle log
    {sink_log}, but this system DB's log is {walle_log} (a new, moved or replaced system DB); resuming at it would skip
    or misattribute entries; nothing was delivered. {remedy}`
  - `SinkPositionUnidentified { pipeline, partition, sink: u64, walle_log: LogId }`:
    `pipeline {pipeline}, partition {partition}: the sink's committed position (offset {sink}) was written before walle
    recorded log identities, and walle log {walle_log} did not hold this pipeline's offsets when it gained its identity
    (a new or replaced system DB); resuming at it could skip entries; nothing was delivered. {remedy}`
- **L8. Out of scope: a restore from backup.** A restored DB has the original's identity, so this check cannot tell
  them apart. E8's guidance stands: roll forward; if a restore cannot be avoided, give `exactly_once` pipelines new
  sink positions. `SinkAheadOfLog` still catches a restored log that is shorter than *K*. Closing this would need a
  fingerprint of the entry at *K* − 1 in the commit, compared on resume. That entry may be trimmed, and empty skip
  transactions have no entry, so it is a design of its own. It is recorded as a follow-up.
- **L9. Docs.**
  - The single-container page's backend-move section keeps the "new sink position" step. A missed step is now refused,
    not silent. The residual-risk paragraph shrinks to the restore case (L8).
  - The exactly-once guarantees page and `operations/upgrades.md` describe the identity and the upgrade rule (L3).
  - E8's variant doc comment loses its residual-risk sentence.
- **L10. Tests** (Docker, `--ignored`, both backends, both sinks), in a new test-only crate, `crates/eos-e2e`
  (package `walle-eos-e2e`, `tests/log_identity.rs`; moved from `crates/bin/walle/tests/`, see Ruling C):
  - A moved system DB whose log is longer than *K* is refused with `SinkLogMismatch`, and nothing is delivered or
    committed.
  - Upgrade: a group that existed before the identity migration, with an unidentified *K*, delivers every change once,
    and its next commit carries the identity.
  - Upgrade: the same unidentified *K* on a log that did not hold the group is refused with
    `SinkPositionUnidentified`.
  - A normal restart keeps working, and the commit carries the log's identity.
  - Unit and conformance tests cover the formats, the trait and the worker's order (L6). Plan 14's guard tests stay
    as they are.

## Rulings during execution

- **Ruling A.** Task 1 put temporary placeholder `identity` methods on the Postgres and SQLite namespaces. Tasks 2 and 3
  replaced them with the real reads.
- **Ruling B.** `LogId::from_u128` exists so testkit needs no new `uuid` feature.
- **Ruling C.** The e2e tests moved from `crates/bin/walle/tests/` to the new test-only crate `crates/eos-e2e`
  (package `walle-eos-e2e`, `tests/log_identity.rs`), so L10's location changes. The coordinator asked for this to keep
  the `walle` CI group under its time limit. The crate drives the worker directly with the real log backends and the
  real sinks. The cost: the tests do not exercise the reader path, which plan 14's `single_container` tests still
  cover on SQLite.
- **Task 3.** A damaged SQLite `log_id` is refused when the file is opened, not on the first identity read, to match
  Postgres reading the id at connect.
- **Ruling D.** L6 said refusals happen "before anything is delivered or committed (walle's offset included)". In fact,
  a group with no committed offset still joins at the log start before the checks run, as it does on every start. A
  refused start can therefore leave the group at offset 0 (the log start). That skips nothing. L6's sentence is
  corrected above to say this.
- **Task 6.** `resolve_unknown` now compares position and epoch, which is the old `==` without `log`.
- **Task 7.** The new crate's dev-dependencies include `sqlx`, `serde_json` and `tokio-util`. All are existing
  workspace dependencies.
- **Final review: 0020 joins `REQUIRE_STOPPED`.** `system_db_migrations: auto` now applies Postgres migration 0020
  only while no other walle process heartbeats, as for 0017 (`crates/bin/walle/src/migrate.rs`, test
  `auto_refuses_0020_with_a_live_instance`). Why: an older worker still running when 0020 lands would commit a group's
  first offsets after the migration's snapshot of legacy groups, so a new process refuses that group's unidentified
  position with `SinkPositionUnidentified`; and it would read the new processes' `walle:3` metadata or version 2 NATS
  markers as foreign and advise a new sink position, which redelivers. The refusal message now names each guarded
  migration's own section of the upgrades page. Cost: an `auto` rolling upgrade across 0020 must stop the instances
  first, which the documented procedure already requires.
- **Final review: migration-count expectations.** The `migrate.rs` Postgres tests that seed a pre-0017 system DB
  expected 0017 to 0019 pending; with 0020 added they expect `[17, 18, 19, 20]` (four pending). A count update, as in
  the 0018 and 0019 commits, not a weakened assertion.

## Deferred minors

- The containers in `eos-e2e` are shared only while tests overlap.
- L8's restore fingerprint is a follow-up (also listed in `HANDOFF.md`).
- No dedicated worker test for the identity-read retry (`read_identity` retrying backend errors), as for `read_end`.
