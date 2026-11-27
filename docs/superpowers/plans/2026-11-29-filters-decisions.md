# Plan 6 execution record: rulings, open items and deferred minors

This record covers the execution of [plan 6](2026-11-29-filters.md). Its entries were copied from the execution ledger before the ledger was deleted. HANDOFF.md, "Filters and routing (plan 6)", has the benchmark and the suite results.

The owner approved the plan as written, with three answers: one release build of `walle-transform` for the benchmark (R9), `target/release` deleted right after; type checking at evaluation only, no `cel-core` (a shallow startup result-type check is a follow-up); routing that varies within a key is documented, plus a startup WARN if cheap.

## Rulings

Each ruling ends with what it costs if wrong.

1. Pre-flight: `Transform::route_reads_rows()` plus a startup WARN per pipeline whose route depends on row values (the owner asked for it if cheap). Final form, after the final review: `route_may_split_keys()`, true when a route reads any variable other than `source`, `schema`, `table`, `key`. — Cost if wrong: a noisy WARN.
2. Task 2→3: glob matching allocates nothing per call (it runs per change), and `ops: []`, `tables.include: []` and a column rule's `tables: []` are config errors ("matches nothing; omit the field to select all"). An empty list delivering nothing is a config mistake under no-silent-loss. — Cost if wrong: a paused pipeline must use the filter `false`.
3. Task 3: a column rule's `include: []` is also a config error (the implementer added it; kept). — Cost if wrong: a keys-only rule must name one key column.
4. Task 4, R10: the CEL variable for the namespace is `schema`. CEL reserves `namespace`, and cel 0.16.1 refuses it with no option to allow it. A bare `namespace` gives a config error that says to write `schema`. Kafka topic template placeholders (`{namespace}`) are not CEL and are unchanged. — Cost if wrong: one rename in docs and tests.
5. Task 4: dates and timestamps outside chrono's range read as `"infinity"` / `"-infinity"` by sign, like Postgres ±infinity, never null and never a panic. Null would silently satisfy or deny `!= null` checks; a string makes timestamp comparisons fail loudly through `on_transform_error`. — Cost if wrong: far-future values read as "infinity" in expressions.
6. Task 6: `at_most_once` transform tombstones are written before the commit, not after as the brief said: the Global Constraint "every transform error has a tombstone" outranks the brief's order, and the verdicts are known before the commit. A crash now duplicates a tombstone instead of losing one. Folded in: `NotAttempted` stops its retry run, a mixed-run retry test, `FilteredCount` tied to `FilterReason` exhaustively. Accepted implementer addition: a shutdown that cuts the tombstone write short returns before the commit. — Cost if wrong: a duplicate tombstone after a crash.
7. Task 6 (accepted deviation): the retry path's skip uses the atomic `parking.remove(.., "transform_skipped")` instead of "delivered + tombstone" (two calls could lose one on a crash). — Cost if wrong: none found.
8. Task 8: webhook route headers `idempotency-key`, `traceparent` and `content-type` are rejected (Fatal), because a duplicate idempotency key would mislead receivers that dedupe on it. An empty route headers map equals no headers (no run split). `.`/`..` path segments are rejected. — Cost if wrong: an operator cannot set those three headers per change.
9. Task 8: the webhook route path check is structural. `\` is rejected, and after the join the resolved path must stay under the base path with no dot segment. Percent-encoded dots were also caught, but checking the result is what closes the class. — Cost if wrong: none.
10. Task 10: split. Docs and `just ci` ran in the task; the Docker suites ran once after the final review's fix wave, so the results describe the final code. — Cost if wrong: none (same runs, later).
11. Final fix wave scope: the review's three Important findings (README said routing by `op` keeps a key on one target; README lacked the null-row guard; webhook header-merge wording), plus: document that `changed` is mostly null and that unchanged TOAST columns read as null; reject empty glob segments; reject `%2f`/`%5c` in webhook route paths; reserve `content-length`, `transfer-encoding`, `host`, `connection` as route headers; make the e2e op-selection check non-vacuous; fix the `&l[4..]` test panic. — Cost if wrong: the out-of-scope items below stay follow-ups.

Not ruled out, left for follow-up (from the final review): `catch_unwind` or an evaluation budget around `Runner::apply` (no concrete panic found); a startup WARN when a filter reads row columns without an `op` guard.

## Open items

- Resolved (owner asked to investigate before merging): `e2e_discard_old_tombstones` failed once on PG 15, with 4 parked changes instead of 5. Root cause: a race in the test. Its poll summed two separate reads (parked list, then tombstones); a purge between them counted its victim twice, and because the worker purges before it parks, the sum reached `n` before change `n` was parked. It reproduced deterministically with widened windows on the branch and on `main` (`3e14227`), so it predates plan 6; the worker is correct. Fixed in `6696c6d`: the poll also waits for the newest change to be parked. See HANDOFF, "Filters and routing (plan 6)".
- Known flakes, each passed alone: Postgres testkit `PortNotExposed` / `SSLRequest: 0x48`. `e2e_kafka_exactly_once_survives_repeated_kills` can fail its chaos check "no aborted transaction" when no kill lands inside a transaction; its delivery checks passed.

## Deferred minors

- Task 1: `RouteValue` has no doc comment; the `payload.rs` test literal has `route: None` out of field order; `change.rs` writes `crate::Route`.
- Task 2: workspace `cel` dependency out of alphabetical order; no RED run (process).
- Task 3: a misspelled `exclude` column fails open by design (documented in the README); WARN-once is per partition; the projection cache never evicts old schema versions; an update whose changed columns were all excluded is delivered with `changed: []`; a truncate on an unknown schema with a matching column rule fails (stricter than needed); the namespace `String` is allocated on a table miss in a known namespace (miss path only).
- Task 4: a name used both as a variable and as a function namespace passes the load check and fails at evaluation (allowed by R1); no comprehension iteration budget; building the `after` map dominates a filter's cost (lazy row indexing could roughly halve it).
- Task 5: the `FilterReason`/`Stage`/`OnTransformError` attribute arrays are indexed by position (`as usize`) with no ordering guard.
- Task 6: the WARN rate limit is untested; `sleep(100ms)` negative check in `crates/worker/tests/filters.rs`; the selection closure in `wanted()` is hard to read; counters and a tombstone can repeat after a transient tick restart or the at_most_once shutdown early-return; `FILTER_REASONS` is a hand-written list (a missing entry panics, loudly); the `NotAttempted` stop has no direct test.
- Task 7: an overlong doc line in `exactly_once.rs`; no test for a `discard: block` stall combined with transform-dead parking under exactly_once; no test that a fenced worker writes no skip tombstone; transform metrics and the WARN are recorded before `eos_lease_check` (a fenced worker can count changes it never acts on); `plan_retry` builds an unused `keys` on the exactly_once retry path. A redo after a crash can deliver `[2, 4, 0]`; one key's changes stay in log order, only different keys interleave, as identity exactly_once already did. The exactly_once retry marks a dead entry before earlier entries of its run are attempted (at_least_once does not); harmless, undocumented.
- Task 8: the Kafka reserved-header rule is unit-tested only; configured (non-route) webhook headers can still duplicate `idempotency-key` (pre-existing).
- Task 9: no e2e for the webhook route path/headers, batch splitting or column `include`; `PipelineConfig` literals are repeated in `run.rs` tests.
- Final review: under exactly_once, a stalled tick counts table/op filtered changes again when redone.
