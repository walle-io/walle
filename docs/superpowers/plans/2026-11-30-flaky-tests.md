# walle Flaky Tests Implementation Plan — Postgres port collisions, Kafka restart wait, worker retry wait, EOS kill check, test disk use

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the five recurring flakes are fixed at their causes in the testkit helpers or the tests, with
no assertion that guards real behaviour weakened, and the Kafka restart flake (which has no local
reproduction) is first made to explain itself on CI.

**Architecture:** one shared host-port allocator in `walle-testkit` (moved out of `kafka.rs`) also
picks the Postgres host port, and `PgContainer::start_with` verifies the mapping before returning.
The Kafka helper reports broker logs and supervisor state when a restart never answers, and stops
waiting early when the broker crash-loops. The fix for that flake is decided from the CI evidence
(a checkpoint with the owner). The worker test waits for delivery, not only the commit. The EOS
chaos test measures whether each kill landed inside a transaction and keeps killing until one does.
The 60-iteration log-sql race test drops each iteration's database.

**Tech Stack:** existing workspace only (testcontainers 0.28.0, tokio, sqlx, rdkafka). No new
dependencies.

**Spec:** the task brief (five known flakes) and the root-cause findings below. Read with:
`HANDOFF.md` "Kafka sink (plan 5a)" (restart-test flake and port allocator) and "Exactly once
(plan 5b)" / "Filters and routing (plan 6)" result sections (the Postgres flake history), and
`crates/testkit/src/kafka.rs` module docs.

## Root causes (phase 1 findings)

Evidence and the diagnostic harness are in the shared notes folder (`flaky-pg_stress.rs.txt`); the
harness is not committed.

**1. Postgres container start: `PortNotExposed` and `SSLRequest: 0x48`. Testkit bug, not a product
bug. Confirmed by reproduction.** `PgContainer::start_with` lets Docker pick the host port
(`with_exposed_port` → publish-all). Docker Desktop picks the port inside its VM, from a range
(seen: 57xxx for `-p`, 61xxx for publish-all, moving upward) that overlaps macOS's ephemeral range
(49152–65535). macOS processes, including the test process itself (webhook receivers, walle's HTTP
servers, client sockets), hold ports in that range. The VM can't see them. Reproduced with
24 parallel starts while holding the ports Docker would pick next:
- a listener on `0.0.0.0:P` → 24/24 starts give a *running* container whose
  `NetworkSettings.Ports` is `{"5432/tcp":[]}` → `PortNotExposed`. The mapping never appears,
  which is why the 10 s retry in plan 5b did not help.
- a listener on `127.0.0.1:P` answering HTTP → 72/72 starts report port P, and the Postgres
  `SSLRequest` sent to `127.0.0.1:P` gets `0x48` ('H' of `HTTP/1.1`): the host listener wins.
- with no held ports, 96 parallel starts on PG 15 all passed: parallel load alone does not cause
  it. The PG version doesn't matter either. The "mostly PG 15/19" pattern is chance in how many
  ports were in use.
- On Linux CI none of the five integration jobs in the last two runs failed this way. There,
  dockerd binds the host port itself, so a collision would be a loud start error instead. The flake
  is a Docker Desktop (local) problem; the fix is still correct on Linux.
- "Timeouts" at start: not reproduced separately. Starts slowed to 34 s during the collision runs.
  The fix removes collisions. Task 1 also sets an explicit startup timeout so a slow start fails
  with a clear message.

**2. Kafka restart wait (`kafka.rs:248` "never answered: Connection reset by peer"). Root cause NOT
confirmed; harness, most likely, but logs are needed.** Seen only on Linux CI: run 46072628846
(PG 16 job: `broker_outage_is_retryable_then_recovers` and
`overlapping_restarts_keep_each_producer_on_its_broker`, both about 60 s into `restart()`'s wait) and
run 46084473659 (PG 15 job: `eos_kafka_outage_blocks_then_delivers_exactly_once`). In all three
the stop was fast and the restarted broker then didn't answer for the full 60 s. `Connection reset`
is docker-proxy accepting while nothing listens on the container's 9092. So the broker process
was not listening for 60 s, not a client-side problem. Locally (macOS): 3 full runs of both Kafka
suites passed 26/26 each, and a hand-run restart of the native image with the testkit's supervisor
takes about 0.6 s. Candidates, in order of evidence:
  a. *Disk full* (run 46072628846 only): it ran before the free-disk step, and the PG 18 job of the
     same run died on `No space left on device`. The Kafka tests run last, when disk is fullest. A
     broker that cannot write fails at startup, and the supervisor restarts it in a tight loop.
  b. *A startup failure on the second launch that crash-loops*: `/etc/kafka/docker/launch` re-runs
     `kafka.Kafka setup` and only tolerates "already formatted". Any other failure exits, and the
     supervisor relaunches at once with no backoff and no record. This doesn't explain run
     46084473659, which had 33 G free.
  c. *Slow restart under CI load*: unlikely at 0.6 s locally, but not ruled out.
  None of these points to the sink: the failing calls are the testkit's own `ApiVersions` probe.
  Tasks 2–3 collect the evidence; the fix is chosen after it (checkpoint).

**3. `retryable_failure_retries_in_order` (`worker.rs:268`, "key K lsn 0 delivered 0x"). Test bug, not
a product bug. Confirmed.** The sink fails k7's first change once. The worker parks it, parks k7's
later changes behind it, and **commits past them** (documented `at_least_once` behaviour,
`crates/worker/src/lib.rs` module docs). Redelivery follows after the 1 ms backoff. The test waits
only for `committed == 6` and then stops the worker, so under load (full binary in parallel, 1 in
60 runs locally) it stops before the retry path redelivers k7. Confirmed in two ways: with the
retry backoff raised to 300 ms the test fails 3/3 with the same message, and with a wait that also
requires every change delivered, that slowed variant passes 3/3, so the worker does redeliver. A
sweep of `crates/worker/tests/{metrics,filters,exactly_once}.rs` found no other test that waits
only on the commit after a retryable failure it expects to recover (the `metrics.rs` one never
recovers by design; `filters.rs` waits for the parked store to drain).

**4. `e2e_kafka_exactly_once_survives_repeated_kills` "no aborted transaction". Test design, not a
product bug.** Every delivery check passed in the failing run (840 records, exactly the log). The
check that failed asserts the chaos actually happened: at least one kill left an open transaction
for the next run to abort. But `observe_open_transaction` proves only that a transaction was open
at *some* moment. A probe takes a few hundred ms (two fresh consumers plus watermark queries), and
the kill comes after the probe returns and the loop notices `seen`. By then a short transaction
(linger 100 ms, then flush and commit) has usually committed. Whether a kill lands is chance per
round, and six misses in a row happen now and then. The per-round `open` flag doesn't measure
the kill.

**5. Disk use of the log-sql conformance tests. Worth a small fix; not the main disk consumer.** Each
conformance test starts its *own* container. `log_154` is a process-wide counter, not 154
databases in one container. Containers and their anonymous volumes are removed on drop
(testcontainers removes with `v=true`), so nothing piles up across tests. The outlier is
`old_and_new_epoch_appends_race_without_interleaving` (60 iterations, a fresh database plus
10,000-change appends each). Measured on PG 17, its data directory grows about 12 MB/iteration in
`base/` plus about 16 MB/iteration of WAL, reaching about 720 MB at iteration 60. That test is the
one that hit `No space left on device` in the PG 18 job of run 46072628846, before the free-disk
step. Dropping each iteration's database bounds `base/`. WAL is bounded by `max_wal_size` (1 GB
default, no slot in that test). Since the free-disk step, the runner has 40 G free at start and
33 G at the end, so this is cheap insurance, not the fix for an active failure.

## Global Constraints

- Rust 1.100, MSRV 1.95, edition 2024, `unsafe_code` forbidden; `just ci` (fmt check, clippy
  `-D warnings`, workspace tests) stays green.
- Docker-backed tests stay `#[ignore = "needs Docker"]`; Postgres version from `WALLE_TEST_PG`
  (default 17), Kafka from `WALLE_TEST_KAFKA` (default 4.3.2).
- Fix causes in helpers or tests; never weaken an assertion that guards real behaviour. No retry
  loop hides a failure without printing why it retried.
- Do not touch plan 7 areas: Dockerfile, health endpoints, CLI, release workflow, and
  `.github/workflows/ci.yml`.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Squash-merge only; the
  coordinator merges. Stop before merging.
- Record results in `HANDOFF.md` (a "Flaky tests" section), replacing the "still open" Postgres
  note under plan 5b.

## Review Focus

- A port the allocator checked is taken by another process before Docker binds it (two cargo
  invocations at once): `PgContainer` must fail or retry *loudly* (eprintln with the reason), never
  hand back a mapping to something that is not this container. Task 1 test
  `pg_start_survives_held_docker_ports` plus the post-start verification.
- `pg` and `kafka` features both enabled (e2e): one allocator, so a Postgres and a Kafka container
  in one process never get the same host port. Task 1 unit test `ports_are_unique_across_callers`.
- `PgContainer::url()` is still `127.0.0.1:<port>`, and `create_db` keeps working: every existing
  `--ignored` suite on PG 15/17/19 (Task 6).
- A Kafka broker that crash-loops after restart must fail the wait within seconds, with its logs,
  not after 60 s of resets. Task 2 test `restart_reports_a_broker_that_cannot_start`.
- The EOS test must still fail if walle ever *commits* a transaction a kill should have left open
  (that would show as duplicate or missing records): those delivery assertions are untouched;
  Task 5 only changes how kills are timed and counted.

---

### Task 1: Shared host-port allocator; Postgres picks and verifies its host port

**Files:**
- Create: `crates/testkit/src/ports.rs` (allocator moved from `kafka.rs`)
- Modify: `crates/testkit/src/lib.rs` (`#[cfg(any(feature = "pg", feature = "kafka"))] pub(crate) mod ports;`)
- Modify: `crates/testkit/src/kafka.rs:300-331` (delete `free_port`, call `crate::ports::free_port`)
- Modify: `crates/testkit/src/pg.rs:38-81` (`start_with`)
- Test: `crates/testkit/src/ports.rs` (unit), `crates/testkit/tests/pg_ports.rs` (new, `#![cfg(feature = "pg")]`, ignored)

**Interfaces:**
- Produces: `pub(crate) fn free_port() -> u16` in `walle_testkit::ports`, same contract and doc as
  today's `kafka::free_port` (one process-wide `static NEXT`, 20000..32000, pid offset, bind check
  on `0.0.0.0`). `PgContainer::{start, start_with, url, create_db}` signatures unchanged.

- [ ] **Step 1: Write the unit test** `ports_are_unique_across_callers`: 200 calls of `free_port()`
  from 8 threads; assert all distinct and all in `20000..32000`.
- [ ] **Step 2: Write the failing integration test** `pg_start_survives_held_docker_ports` in
  `crates/testkit/tests/pg_ports.rs`. Learn Docker's next publish-all port by starting a throwaway
  `GenericImage::new("postgres", v).with_exposed_port(5432.tcp())` container with
  `POSTGRES_PASSWORD` set, reading `get_host_port_ipv4(5432)`, and dropping it. Bind `0.0.0.0` listeners on
  the next 32 ports and `127.0.0.1` listeners answering `HTTP/1.1 400\r\n\r\n` on the 32 after
  those, skipping ports that are already taken. Then `join_all` 8 `PgContainer::start()`s. For
  each, connect a `tokio::net::TcpStream` to the host:port of `pg.url("postgres")`, send
  `SSLRequest` `[0,0,0,8,4,210,22,47]`, and assert the first byte is `b'N'` or `b'S'` (testkit
  has no sqlx; `create_db` runs `psql` inside the container, so it can't prove the host mapping).
- [ ] **Step 3: Run it to verify it fails** on Docker Desktop:
  `cargo test -p walle-testkit --features pg --test pg_ports -- --ignored`
  Expected: FAIL with `PortNotExposed` or the SSLRequest byte `0x48` (on Linux the pre-fix
  failure is a start error instead; either way, FAIL).
- [ ] **Step 4: Move `free_port` to `ports.rs`** (doc comment updated to say both helpers use it)
  and make `kafka.rs` call it. `cargo test -p walle-testkit --features kafka` builds.
- [ ] **Step 5: In `PgContainer::start_with`**, pick `let port = crate::ports::free_port();` and use
  `.with_mapped_port(port, 5432.tcp())` instead of `with_exposed_port`. Set
  `.with_startup_timeout(Duration::from_secs(120))`. After start, verify before returning: (a)
  `get_host_port_ipv4(5432)` equals `port`; (b) after `wait_for_tcp`, a host-side `SSLRequest`
  to `127.0.0.1:port` answers `N` or `S`. On a verification failure or a start error that names
  the port ("address already in use"/"port is already allocated"), `eprintln!` the reason and
  port, drop the container, and try again with a fresh port, at most 3 attempts. After the third,
  panic with every attempt's reason. Keep the `localhost` → `127.0.0.1` host rewrite and its
  comment. Update the module doc: why the testkit picks the port (the Docker Desktop VM can't see
  host ports in use; both symptoms above).
- [ ] **Step 6: Run the tests to verify they pass:** the Step 2 test, plus
  `cargo test -p walle-testkit --features pg,kafka` (unit). Expected: PASS.
- [ ] **Step 7: Commit** `fix(testkit): pick and verify Postgres host ports with the shared allocator`.

### Task 2: Kafka restart wait explains itself and fails fast on a crash loop

**Files:**
- Modify: `crates/testkit/src/kafka.rs` (`supervisor()`, `wait_until_answering`, `restart`)
- Test: `crates/sinks/kafka/tests/kafka.rs` (new ignored test; this crate already builds testkit with `kafka`)

**Interfaces:**
- Produces: `KafkaContainer::restart()` unchanged in signature; its panic message now carries the
  diagnostics below. New private `async fn diagnostics(&self) -> String`.

- [ ] **Step 1: Write the failing test** `restart_reports_a_broker_that_cannot_start`: start a
  broker; `stop()`; break the next launch with
  `sh("echo broken > /opt/kafka/config/server.properties && chmod 0444 /opt/kafka/config/server.properties")`
  (or another way the implementer confirms makes `setup` fail. Check it with `docker exec` first);
  run `restart()` inside `std::panic::AssertUnwindSafe(..).catch_unwind()` (futures, already a dev
  dependency of that crate; add if not) and assert it panics within 20 s, with a message that
  contains `"broker exited"` and a line of the broker's own output.
- [ ] **Step 2: Run it to verify it fails**:
  `cargo test -p walle-sink-kafka --test kafka restart_reports -- --ignored`. Expected: FAIL
  (today it panics only after 60 s with "never answered").
- [ ] **Step 3: Implement.** The supervisor appends one line per broker exit,
  `"<epoch-seconds> exit <code>"`, to `/tmp/walle-broker.exits`, and sleeps 1 s before relaunching
  if the previous run lived less than 5 s (no tight loop). `stop_broker` keeps working, since it
  waits on the pid. `wait_until_answering` remembers the exits file's line count at start (0 for the
  first start). If, after `restart`, the count grows by 2 while not answering, it panics at once
  with "broker exited N times since restart". Every panic from it (crash loop or the 60 s
  deadline) includes `diagnostics()`: the elapsed time, the exits file, `ls -l /tmp/walle-broker*`,
  `df -h / /tmp`, and the container's last 150 log lines (`docker logs --tail 150 <id>`,
  best effort, via `std::process::Command` as `remove_labelled` does). `restart` also records how
  long `stop()` took and passes it into the message.
- [ ] **Step 4: Run the test and both Kafka suites:**
  `cargo test -p walle-sink-kafka -- --ignored`. Expected: PASS, including
  `overlapping_restarts_keep_each_producer_on_its_broker` and the outage tests.
- [ ] **Step 5: Commit** `test(testkit): report broker logs and crash loops when a Kafka restart never answers`.

### Task 3: (dropped by the owner)

Owner ruling (2026-11-28): no temporary `ci.yml` change, draft PR or forced reruns. Task 2's
diagnostics merge alone and the next natural CI failure supplies the evidence; the fix for flake 2
is a follow-up then. `.github/workflows/ci.yml` is not touched by this plan (the plan 7 session is
editing it).

### Task 4: `retryable_failure_retries_in_order` waits for delivery

**Files:**
- Modify: `crates/worker/tests/worker.rs:228-276`

- [ ] **Step 1: Make the failure deterministic** (the failing test): in this test, set
  `cfg.failure.retry.initial` and `.max` to `Duration::from_millis(300)` (a slow retry, so the commit
  always comes before redelivery). Keep it: it pins that the test does not depend on retry timing.
- [ ] **Step 2: Run it to verify it fails:**
  `cargo test -p walle-worker --test worker retryable_failure_retries_in_order`.
  Expected: FAIL `key <k7> lsn 0 delivered 0x` (seen 3/3 in phase 1).
- [ ] **Step 3: Change the wait** to `"committed and every change delivered"`:
  `committed(&log, 0) == Some(Offset(seq.len()))` **and** every `(seq[i], i)` is in
  `sink.delivered()`. Comment: the worker commits past parked changes, so the commit alone does not
  mean the retry has redelivered them. Raise this test's `wait_until` timeout to 5 s (it now spans
  one 300 ms retry). All existing assertions stay unchanged.
- [ ] **Step 4: Run it to verify it passes,** then run the whole binary 100 times:
  `for i in $(seq 100); do cargo test -q -p walle-worker --test worker || break; done`.
  Expected: 100 passes (before the fix: about 1 in 60 failed).
- [ ] **Step 5: Commit** `test(worker): wait for redelivery, not only the commit, in retryable_failure_retries_in_order`.

### Task 5: EOS chaos test measures that a kill landed in a transaction

**Files:**
- Modify: `crates/bin/walle/tests/e2e.rs:3812-4014` (`observe_open_transaction`,
  `e2e_kafka_exactly_once_survives_repeated_kills`)

**Interfaces:**
- Produces: `observe_open_transaction(h, running, timeout) -> bool` keeps its signature but aborts
  the run itself the moment a probe sees open records (the caller then awaits the cancelled task
  as today; the abort is idempotent).

- [ ] **Step 1: Measure the kill, not the observation.** Right after the kill (task cancelled,
  before the next `h.start()` fences the old producer), call
  `open_transaction_records(&bootstrap, TOPIC)`. `> 0` means this kill left an open transaction
  (`landed`). Print it per round next to `open`.
- [ ] **Step 2: Shrink the observation-to-kill gap:** pass `running.task.abort_handle()` into the
  probes; the probe that sees `open > 0` calls `abort()` before setting `seen`.
- [ ] **Step 3: Keep killing until one lands.** Run at least `KILLS = 6` rounds, and continue (at
  most `MAX_KILLS = 12`) while no round has landed and the writer task is not finished.
  To give the extra rounds transactions to kill, the writer's span must cover them: keep
  `KEYS`, `ROUNDS`, `TOTAL` (the delivery assertions depend on them) and stop extra rounds when
  `writer.is_finished()`.
- [ ] **Step 4: Assertions.** Replace `misses <= 1` with `landed >= 1` and the message
  `"no kill landed inside a transaction: {rounds:?}"` (per round: observed, landed). Keep the
  `uncommitted > records.len()` assertion as is: it is now the broker-side confirmation of `landed`.
  Every delivery assertion (`log length`, `records in TOPIC`, `assert_exactly_the_log`,
  `assert_histories`, `assert_sink_caught_up`) is unchanged.
- [ ] **Step 5: Run it 5 times on PG 17:**
  `for i in 1 2 3 4 5; do cargo test -p walle --test e2e e2e_kafka_exactly_once_survives_repeated_kills -- --ignored --nocapture || break; done`.
  Expected: 5 passes; the printout shows how many rounds landed (record it in HANDOFF).
- [ ] **Step 6: Commit** `test(e2e): count kills that land inside a transaction in the EOS chaos test`.

### Task 6: Drop per-iteration databases in the log-sql race test; full verification

**Files:**
- Modify: `crates/testkit/src/pg.rs` (add `drop_db`)
- Modify: `crates/log-sql/tests/conformance_postgres.rs:668-760` (`old_and_new_epoch_appends_race_without_interleaving`)
- Modify: `HANDOFF.md` (new "Flaky tests" section)

**Interfaces:**
- Produces: `pub async fn drop_db(&self, name: &str)` on `PgContainer`. Same name check as
  `create_db`; runs `DROP DATABASE <name> WITH (FORCE)` through `psql` (PG 13+; the matrix is
  15–19). Panics on failure.
- Consumes: `fresh_db` in `conformance_postgres.rs` returns the URL; this test needs the name too.
  Add `fn fresh_db_named(pg) -> (String /*name*/, String /*url*/)`, used only here.

- [ ] **Step 1:** At the end of each iteration, after the iteration's assertions and after dropping
  `old`, `new` and `admin` (pools closed), call `pg.drop_db(&name).await`.
- [ ] **Step 2: Run it and measure:**
  `cargo test -p walle-log-sql --test conformance_postgres old_and_new_epoch -- --ignored --exact`
  while sampling `du -sm /var/lib/postgresql/data` in the container every 5 s. Expected: PASS;
  `base/` stays flat (phase 1 measured about 720 MB at the end without the drop). Record both
  figures.
- [ ] **Step 3: Full verification.** `just ci` green. Full `cargo test --workspace --no-fail-fast --
  -- --ignored` on `WALLE_TEST_PG=15`, `17` and `19`, twice each. Expected: no `PortNotExposed`,
  no `SSLRequest` errors, no worker or EOS-chaos failures; any other failure is investigated, not
  rerun away. `docker ps -a` shows no leftover containers.
- [ ] **Step 4: HANDOFF.** Add "Flaky tests (2026-11-30)": the five root causes (short form of
  this plan's findings), the fixes, that flake 2's fix awaits the next CI failure's diagnostics, the run results,
  and replace the "Postgres testkit flake (still open)" paragraph under plan 5b with a pointer.
- [ ] **Step 5: Commit** `test(log-sql): drop each race iteration's database; record the flaky-test fixes`.

## Owner rulings (2026-11-28)

1. Kafka: merge the diagnostics only (Task 2); no CI changes or reruns (Task 3 dropped).
2. A logged Postgres start retry, at most 3 attempts, on a bad port mapping is fine (Task 1).
3. Up to 12 kill rounds in the EOS chaos test is fine (Task 5).
