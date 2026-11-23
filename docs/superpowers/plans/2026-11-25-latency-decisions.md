# Plan 3c execution record: rulings and deferred minors

Decisions taken while executing [plan 3c](2026-11-25-latency.md), copied from the execution ledger before it was deleted. Bench results are in HANDOFF.md, "Bench v2".

## Rulings

- Setup: Ruling: models — implementers sonnet for T1, T2, T7, T8, T9, T10; opus for T4 (etl contract + concurrency), T5 (coordinator: implementer AND reviewer on the most capable model), T6 (notifier concurrency); T3 measurement run by a sonnet agent; task reviewers sonnet except opus for T4, T5, T6; final review opus — cost if wrong: extra fix rounds.
- Setup: Ruling (coordinator addition): T5 tests also include a concurrent old-epoch-vs-new-epoch append race on PG (many iterations, appends of both epochs racing across partitions; afterwards no old-epoch batch is committed after the first new-epoch commit, and every old-epoch append after the bump returned Fenced) — cost if wrong: none.
- Setup: Ruling R3: after T6 the append no longer reports `notify`; T6 removes `notify` from the README phase list and updates `pg_append_reports_every_phase` to six phases; enum variant kept only if still used, else removed — keeps the metric honest — cost if wrong: one doc line.
- Setup: Ruling R4: `LogError::Poisoned` is transient everywhere it can surface (destination → DestinationConnectionFailed; worker never sees it) — cost if wrong: a poisoned emit stops the reader instead of retrying.
- Setup: Ruling: benches run only with no compile/test running (controller never runs them concurrently with an implementer); implementers build first, then bench — load matters to the numbers — cost if wrong: noisy numbers.
- Task 1: Ruling: fold reviewer Minor 1 (visible-latency queue out-of-order pushes / push-after-return race) into the fix round — T3 ranks the worker hop by this probe, so its accuracy is load-bearing — cost if wrong: a small extra diff.
- Task 3: Ruling: T7 is re-gated after T6 — its direct on-path p99 (delivery.latency − worker.read.latency) is 0.1–0.6 ms, under the 2 ms gate; but its second half (one-statement read, wait_for without head query) acts on the visible-latency hop that T6 changes. After T6, re-measure worker phases + visible.latency; skip T7 if the hop's remaining query share is < 2 ms p99 — cost if wrong: one more measurement run.
- Task 3: Ruling: T8 drop accepted (sampler off unless telemetry configured; no detectable latency effect; 0.4% into-log dip co-occurs with a lower source insert rate) — cost if wrong: sampler load stays at 2×partitions queries per tick when telemetry is on (3b deferred minor stays deferred).
- Task 4: Ruling: keep T4 (it is the infrastructure T5 makes pay off; correctness tests pass) and set the interim default max_in_flight_batches = 1 (only value that held throughput); re-measure in-flight 1/2/4 after T5 and in T10 — cost if wrong: T4's gain never materialises and T10 records it.
- Task 4: Ruling: fold Minors 1 (JoinError sets poisoned), 2 (README "no append that has not started yet runs"), 5 (stream test asserts failure hit with >1 batch in flight) into the fix round — they back the global constraint's letter and Review Focus #1 — cost if wrong: small diff.
- Task 5: Ruling: fold Minor 1 (race test bounds old commits by the bump's commit timestamp, the contract's "recorded") and Minor 2 (README/module docs: upgrading across this change needs all writers of a source stopped, since an old-binary writer's row-lock upsert does not wait for new-binary shared holders) into one small fix round — the coordinator singled out failover safety — cost if wrong: small diff.
- Task 7: Ruling (re-gate after T6): KEEP — worker.phase{retry} p99 11.5–20.4 ms and {blocked} p99 13.7–24.0 ms run on every tick of the hop (retry before the read, blocked between read and deliver), well above the 2 ms gate even allowing for the degraded machine — cost if wrong: one task of work for a sub-2 ms gain.
- Task 7: implementer DONE_WITH_CONCERNS 74bfa3d, 50010c7. In-flight 1 vs same-window T6 control: receiver p50 112→62, p99 551→123 ms; visible p50 13→3.9. Effect larger than removed work explains; not interleaved. Ruling: reviewer on opus (per-key order safety).
- Task 7: Ruling: small fix round folding Minor 1 (single now() per tick so retry sample isn't dropped), Minor 3 (timing-dependent asserts made robust — a flaky `just ci` costs every later task), Minor 5 + ⚠️ (HANDOFF: drop the unbacked discarded-run claim; note the p99 move vs Task 6's row is within that row's spread) — cost if wrong: small diff.
- Task 9: Ruling: gate check first, inside the task — after T5 appends overlap, encode p99 per append is 1.0–1.9 ms (bucket floor ~1 ms) and worker phase{read} p99 ~10 ms includes query + JSON decode, which the bench can't split. The implementer first measures JSON vs postcard encode+decode of a bench-shaped batch (release-mode timing test / small example, the size a worker read returns); if JSON encode p99-per-batch + decode < 5 ms, skip the implementation and record the ruling in HANDOFF; else implement as planned — cost if wrong: a skipped ~ms gain or one task of work.
- Task 10: Ruling: joint sweep = fill {10, 20, 50} × max_in_flight {1, 2} at default pools (6 combos) + pools 10/10 and 32/40 at the best combo (2) = 8 × 3 runs; pools showed no measurable effect in T3, so they get a confirmation, not a full factor — cost if wrong: a pool interaction missed.
- Final: Ruling: fix wave = docs (self-echo documented, not suppressed — suppression changes the payload format and costs only an empty read; connection count; HANDOFF burst wording incl. T10 minors) + the two cheap recommended tests (T6 take-and-build-payload coalescing unit test; T7 window cleared by failed park / Transient restart) — cost if wrong: self-echo stays a small per-append cost in single-process deployments.
- Final: parked — self-echo not in module "Wakeups" docs — Ruling: real and deferred; the wait_for doc where the spurious tick happens names it, no code depends on it, and the process allows one fix wave — cost if wrong: an operator reading only the module docs misses a small per-append cost.

## Other recorded decisions

- Task 2: review Approved (spec ✅). ⚠️ checked: init_meta queries are schema-qualified; sampler on worker pool (opens worker-pool connections in a reader-only process when telemetry is on) — per plan, accepted.
- Task 3: Feasibility (ledger copy, per brief): the baseline data suggest T4+T5 alone likely land p99 ~160–230 ms; ≤150 ms is not shown reachable before T6/T10 tuning — to be settled by measurement.
- Task 4: review Needs fixes — I1 default must be 1 per ruling. ⚠️ single apply stream: confirmed by existing 3b ruling (TableSyncCopyConfig::SkipAllTables, seeded Ready tables never table-sync stream) — accepted.

## Deferred minors (not fixed unless marked)

- Task 1: minor (deferred): worker phases stringly-typed (Phase enum would be cleaner; bench duplicates names).
- Task 1: minor (deferred): park phase includes make_room on log path but not held path.
- Task 1: minor (deferred): pg_append_reports_every_phase redundant asserts; no early-exit / no-observer phase tests.
- Task 1: minor (deferred): bench README long line; `--repeat` runtime assert vs clap range.
- Task 2: minor (deferred): pool-routing test only shows both pools used, not exclusivity.
- Task 2: minor (deferred): worker pool default ignores pipeline count (Task 10 note).
- Task 2: minor (deferred): serde type errors for system_db_pool.* may not name the field.
- Task 3: minor (deferred → fix in T10's HANDOFF pass): "roughly constant per-batch cost" wording (57 vs 120 ms is ~2x); floor list omits `commit`; "fails the gate" wording ambiguous. — **fixed in Task 10**
- Task 4: minor (deferred): recover() stale-counter race comment; shutdown_within doc line about leftover appends; 20 ms sleep before negative assertion.
- Task 5: minor (deferred): thundering bumps on a new epoch (one-time per epoch; single-flight if failover latency shows it); slow-down trigger cleanup only on success path; HANDOFF fence wording rounding.
- Task 5: minor (deferred → T10 README pass): README "(plan 3c, Task 5)" internal reference in a user-facing doc. — **fixed in Task 10**
- Task 6: minor (deferred): coalescing itself untested (test asserts ≤ 20 only; plan-mandated weak) — a unit test of take-and-build-payload would pin it. — **fixed in the final fix wave (take_payloads unit test)**
- Task 6: minor (deferred): docs omit cancelled-append and clean-shutdown lost wakeups (covered by FALLBACK_POLL). — **fixed in Task 10 (README Known limitations)**
- Task 6: minor (deferred): notifier send has no timeout (half-open TCP stalls cross-process wakeups until keepalive; poll covers).
- Task 6: minor (deferred): first NOTIFY after a server-side drop of the idle notifier connection is lost (retry once would fix).
- Task 6: minor (deferred → T10 HANDOFF pass): "~2–5 ms at p50" baseline ambiguity; "waited for load < 7" wording; with_pools comment wrap. — **fixed in Task 10**
- Task 7: minor (deferred): non-empty partitions pay one extra any_parked per tick (cache "true" for IDLE_WAIT would remove it); no tests pin window clearing on Transient restart / failed park / held path; no PG test of wait_for true-after-NOTIFY without head query. — **partly fixed in the final fix wave (restart and ambiguous-park tests; the park-path clear cannot be isolated)**
- Task 9: minor (deferred → T10): HANDOFF Task 9 note lists `Float` among InfVisitor carriers (it has its own FloatVisitor). — **fixed in Task 10**
- Task 10: minor (deferred): HANDOFF burst "above" ambiguity (load 27.5 vs 26.4); "all three burst repeats ≥ 61k" should say "in that run". — **fixed in the final fix wave**

## Environment notes

- The machine was loaded or degraded for most of the pass (other sessions' builds; from Task 6 on swap ~4.8 of 6 GB and macOS storage services busy); every HANDOFF table records load per run.
- The disk filled (ENOSPC) during the final review; 32 GB were freed by the coordinating session, Docker Desktop's engine crashed, so the ignored Postgres suites waited for Docker to come back (results in the branch report).
