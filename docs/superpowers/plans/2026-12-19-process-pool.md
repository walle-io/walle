# walle Python Process Pool (plan 16e) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a pipeline can set `python.runtime: process_pool`, so its Python functions run in child processes that walle supervises. A child that crashes, hangs past its timeout or grows past `max_memory` is killed and replaced, and a change that kills its worker three times is poisoned. walle and the other pipelines keep running.

**Architecture:**
- **The contract (`walle_core::python`)** gains a kill kind on `PythonError` and two trait hooks:
  - `kills_on_timeout`: the step enforces timeouts itself, so the worker skips its stuck machinery;
  - `hold`: how many partitions this process holds, so a pool runs children only while it has work.
- **The worker** turns a killed call into a per-input retry. A killed batch is bisected (crash or memory) or halved (timeout).
- **`walle_python::pool` (new)** has four parts:
  - `wire`: frames and messages;
  - `child`: `serve()`, the child's loop, using the same `Loaded` code as in-process;
  - `supervisor`: spawning, killing, memory sampling and backoff, with std only;
  - `PoolStep`: implements `PythonStep`, with dispatch, kill counts and poisoning.
- **`PyStep` is split.** The interpreter-free half (ty, annotations, stubs, `declares`, the P6 re-check's ty half) is shared by `PyStep` and `PoolStep`, so no user Python runs in the parent for a pool pipeline.
- **The bin:**
  - adds a hidden `walle python-worker` command that calls `serve()`;
  - adds a per-pipeline `python:` config block;
  - runs a one-shot load child at start;
  - creates the pool steps for workers, dry runs and `walle dev run`.

**Tech Stack:** Rust (std `process`, `os::unix::net::UnixStream`, threads), PyO3 0.30 / CPython 3.15 (existing), `rmp-serde` (already a workspace dependency) for the wire, the existing `crates/python` conversion code.

**Spec:** [`2026-12-14-transforms-decisions.md`](2026-12-14-transforms-decisions.md), "Process pool (plan 16e)": W1–W13. It builds on P2, P7, P11, and R2, R27 and R34 in the 16c record, and on D5 and D11 in 16d. Read W1–W13 first.

Code to read:
- `crates/core/src/{python,change,route}.rs`.
- `crates/worker/src/python.rs`: `run`, `Job`, `Chained`, `Stopped`, `resolve`, `bisect`.
- `crates/worker/src/partition.rs`, around `python::run` (about lines 2055–2175).
- `crates/worker/src/{chain,lib,assignment}.rs`.
- `crates/python/src/{step,runtime}.rs`.
- `crates/bin/walle/src/{python,run,cli,main,config,dev_cmd}.rs`.
- `crates/telemetry/src/instruments.rs` (`WorkerMetrics`, `PythonMetrics`).
- `crates/testkit/src/fake_python.rs`.

## Global Constraints

- **Build isolation.** The default build has no Python. Pool code sits in `walle-python` behind its `runtime` feature, and in the bin behind `python`. `just no-python-graph` must pass.
- **No new dependencies outside `Cargo.lock`, and no CI, deny.toml, about.toml or justfile changes.**
  - Process control is std only: `std::process::{Command, Child}`, `Child::kill` (SIGKILL), `ExitStatusExt::signal`, and `UnixStream::pair`.
  - The wire uses `rmp-serde` (a workspace dependency already). Nothing else, so no `libc`, `nix` or `arrow-ipc`.
- **No Docker tests in the `walle` crate.**
  - Pool tests live in `crates/python/tests`. They spawn the test binary `walle-python-worker`, through `env!("CARGO_BIN_EXE_walle-python-worker")`.
  - Worker behaviour is tested with `FakePython` in `crates/worker/tests`.
- **`in_process` is unchanged.** Every existing test passes unmodified, except mechanical constructor updates for the new `PythonError` field.
- **No user Python in the parent for a pool pipeline (W5).** The parent never calls `Python::load`, `provide_types`, `Loaded::*` or a batch dry run for one.
- **Values:**
  - `pool.size` defaults to 2 and allows 1..=64;
  - `pool.max_memory` is unset by default;
  - a change is poisoned on its third kill;
  - restart backoff starts at 1 s, doubles to at most 30 s, and resets after a child has lived 60 s;
  - memory is sampled every 1 s;
  - on stop, a child gets 5 s after its socket closes, then SIGKILL;
  - a dry-run pool has one child and stops after 5 min idle;
  - the kill-count map holds 10,000 entries, oldest dropped first.
- **Exact messages:**
  - Poisoned: `function <f> killed its worker 3 times (last: <timeout|crash|memory>)`.
  - Degraded: `python pool: no live worker (<last reason>)`.
  - Config: `pipelines[i].python.pool needs runtime: process_pool`, `pipelines[i].python needs functions`, and `pipelines[i].python.pool.size must be within 1 and 64`.
- **Metrics (W12):**
  - `walle.python.pool.workers{pipeline}` (gauge);
  - `walle.python.pool.kills{pipeline,function,reason}`, where `reason` is `timeout`, `crash` or `memory`, and `function` is `""` for an idle child;
  - `walle.python.pool.restarts{pipeline}`.
  - Dry-run and `walle dev` pools record none of them (D11).
- **Docs.** No performance claims. Reference docs are regenerated (`just docs-ref`). Measurements go in the ledger only.
- **Commits:** conventional commits ending `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`, on branch `claude/plan-16e-process-pool`. Never push.

## Rulings made while planning (within W1–W13; reported to the owner with this plan)

- **PL1 (W3). No death signal.** `PR_SET_PDEATHSIG` needs `libc`. Instead, the child reads its socket on a thread of its own and calls `std::process::exit(0)` on EOF, even while the main thread is inside a Python call. The kernel closes the parent's end when the parent dies, however it dies.
- **PL2 (W3). The socket is the child's stdin.** `Stdio::from(OwnedFd::from(UnixStream))`. The child takes it back with `std::io::stdin().as_fd().try_clone_to_owned()`. No fd numbers are passed and no `pre_exec` is used.
- **PL3 (W8). Stop.** The parent closes the socket (the child exits by PL1), waits 5 s, then calls `Child::kill`. No SIGTERM, which would need `libc`.
- **PL4 (W10). No Arrow on the wire.**
  - The child runs the same `Loaded::call_batch` as in-process, and that already builds the Arrow frame from `&[Change]`. So the wire carries walle's own types, encoded with `rmp-serde`, for every call.
  - Arrow IPC would mean a new dependency (`arrow-ipc` is not in the lock) and a second conversion on each side.
  - This replaces the "batch frames are Arrow IPC" part of W10.
- **PL5 (W9). Memory on macOS.** macOS (development only) reads resident memory with `ps -o rss= -p <pid>`; Linux reads `/proc/<pid>/statm`. Both are std only.
- **PL6. Kill identity.** A change is keyed by `(position, output_index)` in its pipeline, since one pipeline has one source.

## Review Focus

- **A child segfaults mid-batch while another partition's call runs in a second child.** Only the first call fails. The second returns its result, the pool replaces one child, and no other pipeline is touched.
- **A Python function that never returns, with `timeout: 60s` and `pool.size: 1`.**
  - Other partitions of the pipeline wait for a free child. They are not charged a timeout.
  - The stuck call is killed at 60 s.
  - The pipeline never halts on `python.max_stuck_calls`.
- **A function whose import fails after a restart** (the file was edited on disk, or a dependency was removed).
  - The pipeline goes degraded with the import error, and backoff caps at 30 s.
  - Partitions wait instead of failing changes.
  - It recovers by itself once the import works.
- **A slow leak.** 10,000 calls each add a little memory until `max_memory` is crossed. No change is poisoned, ever. The kills and restarts metrics show it.
- **walle is killed with SIGKILL.** No orphan children stay behind, even one inside a `while True:` loop. PL1 handles it, and a test kills the parent's end and checks that the child process is gone within 2 s.

---

### Task 1: The contract and the worker's handling of kills

**Files:**
- Modify: `crates/core/src/python.rs`: `Kill`, the `PythonError.kill` field, and the trait hooks.
- Modify: `crates/core/src/route.rs`: `Serialize` and `Deserialize` on `Route`, `RouteValue`, `RouteKind` and `RouteField`, for Task 4.
- Modify: `crates/worker/src/python.rs`, `crates/worker/src/partition.rs` (around the `python::run` call), `crates/worker/src/chain.rs`, `crates/worker/src/lib.rs` and `crates/worker/src/assignment.rs` (`hold`).
- Modify: `crates/testkit/src/fake_python.rs`: `.kills_on_timeout(bool)` and `holds() -> Vec<usize>`.
- Modify: every `PythonError { message }` construction (`..` or `PythonError::failed(msg)`).
- Test: `crates/worker/tests/python.rs`, `crates/worker/tests/chain.rs`.

**Interfaces:**
- Produces, in `walle_core::python`:
  - `pub enum Kill { Timeout, Crash, Memory }` (Debug, Clone, Copy, PartialEq, Eq), with `fn as_str(&self) -> &'static str`, giving `timeout`, `crash` or `memory`.
  - `PythonError { pub message: String, pub kill: Option<Kill> }`, plus `PythonError::failed(message) -> Self` and `PythonError::killed(kill, message) -> Self`.
  - `PythonStep::kills_on_timeout(&self) -> bool { false }` and `PythonStep::hold(&self, partitions: usize) {}`, both default methods.
- Worker semantics:
  - **Per-change `call`.** `Err` with `kill: Some(_)` gives `Chained::Retry(message)` for that input only, and the job goes on with later inputs (W4).
  - **`call_batch`, crash or memory.** An `Err` with `kill: Some(Crash | Memory)` is bisected like a raise (R27). A single change that fails alone with a kill gives `Chained::Retry`, never `Failed`.
  - **`call_batch`, timeout.** `kill: Some(Timeout)` on a call of more than one change stops the job as `Stopped::Killed(function)`. The partition maps it like `Stopped::Abandoned` (halve, R34; cut under exactly-once; retryable otherwise), but with no stuck entry and no stuck ERROR log. It still increments `walle.python.timeouts`.
  - **Stuck machinery off.** When `step.kills_on_timeout()`, `run` waits for each call with no `tokio::time::timeout`, and never consults or increments `Stuck`.
  - **`hold`.** The worker calls `step.hold(n)` whenever the number of partitions it runs changes: at start, on adopt and lose (leased), and with `0` on stop.

- [ ] **Step 1: Write failing tests** in `crates/worker/tests/python.rs`:
  - `killed_change_retries_only_that_input`: a FakePython function returns `PythonError::killed(Kill::Crash, ..)` for one key. The other keys in the same batch deliver; that key is parked Retrying under `at_least_once`.
  - `killed_batch_crash_is_bisected`: a batch function returns a `Crash` kill whenever its input contains change #3. The other changes deliver; #3 is Retrying, not dead.
  - `killed_batch_timeout_halves`: returns a `Timeout` kill for any call of more than one change. The next python batch size is half, and `stuck_calls()` stays 0.
  - `kills_on_timeout_disables_stuck`: with `.kills_on_timeout(true)`, a function sleeping 3× its timeout still returns its result; nothing is abandoned and `stuck_calls()` stays 0.
  - `hold_follows_partitions`: a static worker with 3 partitions; `holds()` begins with `3` and ends with `0` after stop.
- [ ] **Step 2: Run them.** `cargo test -p walle-worker --test python`. Expected: FAIL (no `Kill`).
- [ ] **Step 3: Implement** the types and hooks, the worker semantics above, and the same mapping in `chain.rs` (the dev loop). There, a kill is `would_retry: <message>`.
- [ ] **Step 4: Run the tests.** `cargo test -p walle-worker && cargo test -p walle-core`. Expected: PASS, with the existing python and chain tests unchanged.
- [ ] **Step 5: Commit.** `feat(worker): handle killed python calls and the hold hook (plan 16e)`

### Task 2: Per-pipeline `python` config

**Files:**
- Modify: `crates/bin/walle/src/config.rs`: `PipelineConfig.python: Option<PipelinePythonConfig>` and `validate_functions`.
- Regenerate: the config reference (`just docs-ref`).
- Test: the `#[cfg(test)]` module in `config.rs`.

**Interfaces:**
- Produces:
  - `pub struct PipelinePythonConfig { pub runtime: PythonRuntime, pub pool: Option<PoolConfig> }` (`deny_unknown_fields`, JsonSchema).
  - `pub enum PythonRuntime { #[default] InProcess, ProcessPool }`, written in YAML as `in_process` and `process_pool`.
  - `pub struct PoolConfig { pub size: usize /* default 2 */, pub max_memory: Option<ByteSize> }`. It uses the same serde and schemars helpers as `max_bytes` (`ser_optional_byte_size`, `config_schema::optional_byte_size`).
  - `impl PipelineConfig { pub fn python_runtime(&self) -> PythonRuntime; pub fn pool(&self) -> PoolConfig /* defaults when unset */ }`.
- Validation, with the python feature, using the exact Global Constraints messages:
  - `pool` with `in_process` is an error;
  - `python` on a pipeline without `functions` is an error;
  - `size` outside 1..=64 is an error.
- Without the python feature, `python` on a pipeline gives the existing "needs the walle python image" error.

- [ ] **Step 1: Write failing tests.** They parse YAML with `runtime: process_pool` and `pool: {size: 4, max_memory: 512MiB}`. They assert the defaults (`in_process`, size 2, no memory cap) and each of the three errors, word for word.
- [ ] **Step 2: Run them.** `just ci-python`'s `cargo test -p walle --features python config`. Expected: FAIL.
- [ ] **Step 3: Implement it, then run `just docs-ref`.**
- [ ] **Step 4: Run the tests.** Same command, then `cargo test -p walle config`. Expected: PASS, and `just docs-check` is clean.
- [ ] **Step 5: Commit.** `feat(config): per-pipeline python runtime and pool settings (plan 16e)`

### Task 3: Split `PyStep` into an interpreter-free half and a calling half

A refactor with no behaviour change. It is the W5 line.

**Files:**
- Modify: `crates/python/src/step.rs`. If it helps, add `crates/python/src/checks.rs`.
- Test: `crates/python/tests/step.rs`, unchanged and still passing, plus one new test.

**Interfaces:**
- Produces, `pub` in `walle_python`, all usable with the `check` feature alone:
  - `pub struct Checks`: per pipeline. It holds the functions' names, paths, sources, declared tables and ops, kinds, the table snapshot and stubs, the ty verdicts, and the stale and degraded state.
  - `Checks::load(checker: &Arc<Checker>, pipeline: Pipeline<'_>, schemas: &dyn SchemaSource) -> Result<Checks, LoadError>`. This runs `stubs::generate`, `check::annotations`, the undeclared check, `claim_file` and `type_check`, and nothing that needs `Python`.
  - `Checks::functions(&self) -> &[PythonFunction]`, `declares(..) -> Declared`, `degraded_reasons() -> Vec<String>`, and `observe(&Arc<TableSchema>) -> bool`.
  - `Checks::recheck(&self, apply: &dyn Fn(&Regenerated) -> Vec<(usize, Result<(), String>)>)`. It regenerates the stubs, runs ty, then calls `apply`. In-process, `apply` sets tables and runs the batch dry run locally; the pool forwards it to a child (Task 6). It then publishes the verdicts.
  - `pub struct Regenerated { pub types_module: String, pub stubs_source: String, pub tables: Vec<TableStub>, pub schemas: Vec<Arc<TableSchema>> }`, with serde, for Task 4.
  - `PyStep` becomes `Checks` plus the in-process `Loaded`s. `PyStep::load` keeps its signature and behaviour.
  - `pub fn load_calls(python: &Python, checks_view: &LoadSpec) -> Result<Vec<Loaded>, LoadError>`. This does `provide_types`, `Python::load`, the kind check, the batch dry run and `set_tables`. The child (Task 4) uses it.
  - `pub struct LoadSpec`, with serde: the pipeline id and index, the types module, the stubs source, and per function its path, function name, expected kind, specials, tables and dry-run schemas.
  - `Checks::load_spec(&self) -> LoadSpec`.

- [ ] **Step 1: Write a failing test,** `checks_load_without_interpreter`, in `crates/python/tests/check.rs` under the `check` feature only. It runs `Checks::load` on the golden types and `examples/functions/orders.py` and asserts the function list and a `declares` verdict. `Python::start` is never called.
- [ ] **Step 2: Run it.** `cargo test -p walle-python --features check --test check`. Expected: FAIL.
- [ ] **Step 3: Implement the split.** Move code; don't rewrite it.
- [ ] **Step 4: Run the tests.** `just ci-python`. Expected: PASS, with all existing `crates/python` and `walle --features python` tests unchanged.
- [ ] **Step 5: Commit.** `refactor(python): split type checks from calls (plan 16e)`

### Task 4: The wire and the child

**Files:**
- Create: `crates/python/src/pool/{mod,wire,child}.rs`.
- Create: `crates/python/src/bin/walle-python-worker.rs`. It is `fn main() -> ExitCode { walle_python::pool::serve() }`, and Cargo.toml gets `[[bin]] name = "walle-python-worker"`, `required-features = ["runtime"]`.
- Modify: `crates/python/Cargo.toml` (`rmp-serde.workspace = true`, optional, in `runtime`) and `crates/python/src/lib.rs`.
- Test: `crates/python/tests/pool_wire.rs`.

**Interfaces:**
- Produces in `walle_python::pool::wire`:
  - Frames are a `u32` big-endian length followed by an `rmp-serde` body. A frame larger than 256 MiB is a protocol error.
  - `pub enum ToChild`:
    - `Hello { version: String, protocol: u32 }`;
    - `Load { venv: PathBuf, spec: LoadSpec }`;
    - `Schema(Arc<TableSchema>)`;
    - `RouteFields(Vec<RouteField>)`;
    - `Recheck(Regenerated)`;
    - `Call { function: usize, change: WireChange }`;
    - `CallBatch { function: usize, changes: Vec<WireChange> }`.
  - `pub enum FromChild`:
    - `Hello { version, protocol }`;
    - `Loaded(Result<(), WireLoadError>)`;
    - `Rechecked(Vec<(usize, Result<(), String>)>)`;
    - `Outputs(Result<Vec<WireOut>, WireCallError>)`;
    - `BatchOutputs(Result<Vec<Result<Vec<WireOut>, WireCallError>>, WireCallError>)`.
  - `pub struct WireChange { pub change: Change, pub output_index: u32, pub schema: (String, String, u32) }`. The schema triple is namespace, table and version; the child resolves it from the `Schema`s sent before.
  - `WireOut { change: Change, output_index: u32, route: Option<Route>, key: Option<String> }`.
  - `WireCallError { kind: PyCallErrorKind, message: String, traceback: Option<String> }`.
  - `WireLoadError { function: Option<usize>, name: Option<String>, reason: String }`, which maps back to `LoadError`.
  - `pub const PROTOCOL: u32 = 1`, and `version = env!("CARGO_PKG_VERSION")`. A mismatch on either is refused.
- Produces in `walle_python::pool::child`:
  - `pub fn serve() -> ExitCode`. It takes its socket from stdin (PL2) and starts the EOF watcher thread (PL1). Then it loops: `Hello`, then `Load` (`Python::start(venv)` and `load_calls`), then requests, each answered in order, one at a time.
  - Python's `print` goes to the child's stdout and tracebacks to its stderr. Task 5 logs both.

- [ ] **Step 1: Write failing tests.**
  - `wire_roundtrip`, a proptest over the existing `support/values.rs` value strategies: a `WireChange` encoded and decoded equals the original, including `output_index`, and JSON, bytes, non-finite and infinity values survive. If `rmp-serde` fails on `Value`'s JSON-shaped serde, stop and report it (BLOCKED). Don't switch formats silently.
  - `child_serves_calls`: spawn `CARGO_BIN_EXE_walle-python-worker` with a socketpair as stdin. Send `Hello`, `Load` (the venv and `orders.py`), `Schema`, `RouteFields` and `Call`. The outputs equal `PyStep::call`'s for the same change.
  - `child_exits_on_eof`: drop the parent's end while the child runs a `while True: pass` function; the process is gone within 2 s.
  - `handshake_mismatch_is_refused`: `Hello { protocol: 999 }` gets an error frame and exit code 2.
- [ ] **Step 2: Run them.** `cargo test -p walle-python --features check,runtime --test pool_wire`. Expected: FAIL.
- [ ] **Step 3: Implement it.**
- [ ] **Step 4: Run the tests.** Same command, then `just ci-python`. Expected: PASS, and `just no-python-graph` passes.
- [ ] **Step 5: Commit.** `feat(python): process-pool wire and child (plan 16e)`

### Task 5: The supervisor

**Files:**
- Create: `crates/python/src/pool/supervisor.rs`.
- Modify: `crates/telemetry/src/instruments.rs`: `pub struct PoolMetrics`, beside `PythonMetrics`, with the three W12 instruments and `PoolMetrics::new(meter)`, plus a disabled form for dry runs.
- Test: `crates/python/tests/pool_supervisor.rs`.

**Interfaces:**
- Produces:
  - `pub struct ChildSpec { pub program: PathBuf, pub args: Vec<OsString>, pub venv: PathBuf, pub load: LoadSpec, pub pipeline: String }`.
  - `pub(crate) struct ChildProc`, with:
    - `spawn(&ChildSpec) -> Result<ChildProc, String>`: spawn, `Hello`, `Load`, then wait for `Loaded`;
    - `request(&mut self, msg: &ToChild, deadline: Option<Duration>) -> Result<FromChild, Kill>`;
    - `kill(&mut self, reason: Kill)`;
    - `rss() -> Option<u64>` (PL5);
    - `calls_served() -> u64`, where 0 means fresh;
    - `stop(self)` (PL3).
  - `request` with a deadline sets the socket's read timeout. Past it the child is killed and `Err(Kill::Timeout)` is returned. EOF or a broken pipe returns `Err(Kill::Crash)`, after reaping the exit status for the WARN.
  - The child's stdout and stderr are read by one thread each and logged at INFO and WARN, with fields `pipeline` and `child` (the pid).
  - `pub(crate) struct Backoff`: 1 s doubling to 30 s, reset after 60 s alive.

- [ ] **Step 1: Write failing tests,** each against the test binary with small functions in `crates/python/tests/pool_functions/`:
  - `timeout_kills_child`: `time.sleep(5)` with a 200 ms deadline returns `Err(Timeout)` within 1 s, and the pid is gone.
  - `segfault_is_crash`: `ctypes.string_at(0)` returns `Err(Crash)`, and the WARN log names the signal.
  - `rss_is_read`: `rss()` is above 10 MB after `Load`.
  - `stdout_is_logged`: a function that prints `hello-from-child`; a tracing test subscriber captures it with `pipeline`.
  - `backoff_sequence`: `Backoff` yields 1, 2, 4, 8, 16, 30, 30 s, and resets after a 60 s life. Use a fake clock, not sleeps.
- [ ] **Step 2: Run them.** `cargo test -p walle-python --features check,runtime --test pool_supervisor`. Expected: FAIL.
- [ ] **Step 3: Implement it.**
- [ ] **Step 4: Run the tests.** Same command. Expected: PASS.
- [ ] **Step 5: Commit.** `feat(python): process-pool supervisor (plan 16e)`

### Task 6: `PoolStep`

**Files:**
- Create: `crates/python/src/pool/step.rs`.
- Test: `crates/python/tests/pool_step.rs`.

**Interfaces:**
- Consumes `Checks` (Task 3), the wire (Task 4), and `ChildProc` and `Backoff` (Task 5).
- Produces:
  - `pub struct PoolOptions { pub size: usize, pub max_memory: Option<u64>, pub lazy_idle: Option<Duration>, pub metrics: Option<PoolMetrics> }`.
  - `pub struct PoolStep`. `PoolStep::new(checks: Checks, spec: ChildSpec, options: PoolOptions) -> PoolStep` starts no child.
  - `impl PythonStep for PoolStep`:
    - `functions`, `declares` and `degraded_reasons` come from `Checks`, plus the W8 degraded line while no child is live and `held > 0`.
    - `kills_on_timeout` returns `true`.
    - `hold(n)` targets `min(size, n)` children, starting or stopping them on a supervisor thread with `Backoff`.
    - `call` and `call_batch` block on a free child (Mutex and Condvar). Waiting is not charged to the timeout. They send any `Schema` or `RouteFields` the child has not seen, then send the request with the function's timeout as the deadline.
  - With `lazy_idle: Some(d)` (dry runs), the first call starts the one child, and it stops after `d` without a call. `hold` is ignored.
  - **Kill counting (W4, W9, PL6).** Only single-change calls count: `call`, and `call_batch` with exactly one change. A `Memory` kill counts only when the child's `calls_served()` was 0 before the call.
    - When a memory kill in a used child misses a change, that change's next call waits for a fresh child.
    - The third counted kill returns `PythonError::failed("function <f> killed its worker 3 times (last: <reason>)")`, and the entry is removed.
    - Every other kill returns `PythonError::killed(kind, ..)`.
    - Success removes the entry. The map holds 10,000 entries, oldest dropped first.
  - **Memory sampler.** One thread per pool checks every live child once a second and kills any over `max_memory` with `Kill::Memory`. If the child was idle, that is a kill with `function=""` and a restart, charged to no change.
  - **Re-check.** `Checks::recheck`'s `apply` sends `Recheck(Regenerated)` to every live child before its next call. The batch dry-run verdict comes from the first child that answers. When no child is live, the verdict waits for the next child's `Load`, since the child's load includes the regenerated spec. Calls never wait for a verdict.
  - **Output.** A `WireOut` maps to a `PythonOutput`. The parent re-attaches `schema` (the input's `Arc` when the triple matches, otherwise the `Schema` the child sent) and `output_index`, as `PyStep` sets them.

- [ ] **Step 1: Write failing tests:**
  - `pool_equals_in_process`: the same 200 changes go through `PyStep` and through `PoolStep` (size 2), for the per-change `orders.py` and a batch function. The outputs are equal, field for field, including `schema` version, `route` and `output_index`.
  - `third_kill_poisons`: a function that segfaults on `id == 7`. Calls 1 and 2 return `kill: Some(Crash)`; call 3 returns the exact poisoned message with `kill: None`.
  - `memory_kill_in_used_child_does_not_count`: a leaking function with `max_memory` set so that the 50th call crosses it. No change is ever poisoned, and the kills metric reads `reason=memory`.
  - `memory_kill_in_fresh_child_counts`: a function that allocates 2× `max_memory` on its first call is poisoned on the third fresh try.
  - `queue_wait_not_charged`: size 1, timeout 300 ms. Two partitions call a 200 ms function at once, and both succeed.
  - `hold_zero_stops_children`: after `hold(2)` there are 2 live pids; after `hold(0)` none within 6 s.
  - `degraded_while_no_child`: a function file whose import fails after `hold(1)` (rewritten on disk after `Checks::load`). `degraded_reasons()` holds `python pool: no live worker (` and restarts back off.
  - `lazy_idle_stops`: with `lazy_idle: 300ms`, the child exists after a call and is gone 1 s later.
- [ ] **Step 2: Run them.** `cargo test -p walle-python --features check,runtime --test pool_step`. Expected: FAIL.
- [ ] **Step 3: Implement it.**
- [ ] **Step 4: Run the tests.** Same command, then `just ci-python`. Expected: PASS.
- [ ] **Step 5: Measure locally,** and record the result in the ledger only: the per-call cost of `PoolStep::call` versus `PyStep::call` on `orders.py` (median and p99 over 10,000 calls), and child start time to `Loaded`.
- [ ] **Step 6: Commit.** `feat(python): process-pool step (plan 16e)`

### Task 7: The bin

**Files:**
- Modify:
  - `crates/bin/walle/src/cli.rs`: `#[cfg(feature = "python")] #[command(hide = true)] PythonWorker`.
  - `crates/bin/walle/src/main.rs`: an early arm before `Config::load` and before `init_logging`, returning `walle_python::pool::serve()`.
  - `crates/bin/walle/src/python.rs`: `load_all`, `load_one` and `load_for_dry_runs` build a `PoolStep` for `process_pool` pipelines.
  - `crates/bin/walle/src/run.rs`: `workers_python` and `fill_devloops`.
  - `examples/walle-python.yaml`: a second pipeline with `runtime: process_pool`, so `docker-python-smoke`'s `check` covers it.
- Test: the `#[cfg(test)]` module of `crates/bin/walle/src/python.rs`.

**Interfaces:**
- `ChildSpec.program` is `std::env::current_exe()`, and `args` is `["python-worker"]`.
- **At start.** For each pool pipeline, `load_all` builds `Checks`, then spawns one child with the full `LoadSpec`. Its `Loaded` result is the load result: an error returns the same `LoadError` text as in-process (W8). The child then stops. Then it builds `PoolStep` with the live `PoolMetrics`.
- `Python::start` runs in the parent only if some pipeline is `in_process`.
- **Workers.** They get the `PoolStep` exactly as they get a `PyStep` today. Leases drive `hold` (Task 1).
- **Dry runs.** For a pool pipeline, `workers_python` and `fill_devloops` never share the live step. The API role gets its own `PoolStep` with `size: 1`, `lazy_idle: Some(300s)` and `metrics: None` (W11). `walle dev run` does the same.
- **`walle check`** (`findings`) loads pool pipelines through `Checks` plus one load child, so `docker-python-smoke` exercises a real child.

- [ ] **Step 1: Write failing tests:**
  - `python_worker_is_hidden`: `walle --help` doesn't list it, and `walle python-worker` with a closed stdin exits within 2 s.
  - `load_all_pool_import_error`: a pool pipeline whose file raises on import fails `load_all` with `pipelines[0].functions[0] (<name>): ` followed by the import error.
  - `pool_pipeline_runs_no_python_in_parent`: with only pool pipelines, after `load_all`, `walle_python` reports that the parent interpreter was never started. Add a `pub fn started() -> bool` reading `VENV`.
  - `dry_run_pool_is_separate`: in a both-roles process, the devloop step for a pool pipeline is not the worker's `Arc`.
- [ ] **Step 2: Run them.** `cargo test -p walle --features python python::`. Expected: FAIL.
- [ ] **Step 3: Implement it.**
- [ ] **Step 4: Run the tests.** `just ci-python`, then `just ci`. Expected: PASS. Then `just docker-python`, then `just docker-python-smoke`. Expected: PASS. Check `df` first, since these builds are heavy.
- [ ] **Step 5: Commit.** `feat(bin): python-worker command and process-pool wiring (plan 16e)`

### Task 8: Pipeline-level failure suite

**Files:**
- Create: `crates/python/tests/pool_pipeline.rs`. It drives a real `PoolStep` through `walle_worker` with `MemoryLog` and a memory sink; `walle-worker` and `walle-testkit` become dev-dependencies of `walle-python` if they are not already.
- Create: functions in `crates/python/tests/pool_functions/`.

**Tests (the W13 list end to end).** Each runs a pipeline of 3 partitions and 300 changes:
- `segfault_row_poisoned_rest_delivered`: one row segfaults. It is dead-parked under `on_transform_error: dead` after 3 kills, and the other 299 are delivered.
- `batch_segfault_isolated_by_bisection`: the same with a batch function. Exactly the one row is poisoned.
- `hang_is_killed_pipeline_never_halts`: a 1 in 50 chance of `sleep(10)` with a 200 ms timeout. All changes are eventually delivered or retried, and `stuck_calls` stays 0.
- `other_pipeline_unaffected`: two pool pipelines, one of which crashes on every call. The other delivers all of its changes at the same time.
- `in_process_and_pool_deliver_the_same`: the same input through an `in_process` and a `process_pool` pipeline delivers byte-equal sink payloads.
- `exactly_once_cut_on_kill`: with a transactional memory sink, a kill mid-batch commits the decided prefix only (R34 semantics).

- [ ] **Step 1: Write the tests.**
- [ ] **Step 2: Run them.** `cargo test -p walle-python --features check,runtime --test pool_pipeline`. Expected: PASS, if Tasks 1–7 are right. If one fails, fix the owning task's code, and record the fix in the ledger.
- [ ] **Step 3: Commit.** `test(python): process-pool failure suite (plan 16e)`

### Task 9: Docs and the decisions record

**Files:**
- Modify:
  - the Python functions guide under `docs/` (find it with `rg -l "max_stuck_calls" docs`): a "Process pool" section on when to choose it, the `python:` block, what a kill and a poison are, the metrics, why to set `max_memory`, and what it is not (a sandbox);
  - the metrics reference;
  - `docs/superpowers/plans/2026-12-14-transforms-decisions.md`: a "Plan 16e execution record" with PL1–PL6 and the rulings made during execution;
  - the Plans table.
- Regenerate: `just docs-ref`.

- [ ] **Step 1: Write the docs.** No performance claims.
- [ ] **Step 2: Run `just docs-check`.** Expected: PASS.
- [ ] **Step 3: Commit.** `docs(transforms): process-pool runtime guide and 16e record (plan 16e)`
