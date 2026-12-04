# walle-bench

Throughput and latency harness. One process starts Postgres in Docker (or uses `--pg-url`),
runs `walle::run::run` in-process (reader and worker roles, webhook sink) against a local
wiremock receiver, inserts rows from N writers and prints:

- rows/s into the log (rows over the time until the newest `walle.log_batches.created_at`),
- rows/s delivered to the receiver,
- commit-to-deliver latency p50/p95/p99/max,
- peak slot lag (`pg_current_wal_lsn() - confirmed_flush_lsn`, sampled every 500 ms), also
  converted to seconds at the WAL rate observed while inserting,
- each log operation's exact latency: append and read p50/p99/p999/max, one sample per call (see
  "Log operations and retention" below),
- the size of `walle.log_batches` with its TOAST table every 30 s and once at the end, with its
  rows, live payload bytes and dead tuples,
- with `--stages`: p50/p95/p99 of each pipeline stage and probe (see below).

```sh
cargo run -p walle-bench --release -- --rows 1000000 --writers 8 --batch 1000 --partitions 16
cargo run -p walle-bench --release -- --rows 1000000 --rate 50000   # steady state, paced writers
cargo run -p walle-bench --release -- --copy                        # COPY instead of INSERT ... SELECT
cargo run -p walle-bench --release -- --rate 50000 --stages        # per-stage latency breakdown
cargo run -p walle-bench --release -- --rate 50000 --stages --repeat 3   # 3 runs plus a summary
cargo run -p walle-bench --release -- --sampler 5s                  # run walle's gauge sampler too
cargo run -p walle-bench --release -- --fill-ms 20 --in-flight 2   # try a source's batch_max_fill / max_in_flight_batches
cargo run -p walle-bench --release -- --reader-pool 10 --worker-pool 10   # try system_db_pool sizes
cargo run -p walle-bench --release -- --repeat 3 --retention off     # the log is never trimmed
cargo run -p walle-bench --release -- --retention-batch 1000 --retention-interval 500ms   # tune retention
cargo run -p walle-bench --release -- --rows 500000 --sources 4 --retention off   # 4 sources, read amplification
cargo test -p walle-bench -- --ignored                              # smoke test, needs Docker
```

`--repeat N` runs the whole bench N times, each in fresh containers (an existing `--pg-url`
server is reused, its databases recreated). It prints the 1-minute load average before each run
(best effort: `/proc/loadavg` or `sysctl vm.loadavg`), each run's report, and a summary with the
median, min and max of the receiver p50/p95/p99, rows/s into the log, rows/s delivered and the
peak slot lag in seconds. Compare runs by the median and judge a change against the min-max
spread. `--sampler <duration>` sets `telemetry.sample_interval` for the run, so the sampler's own
load is measurable; it turns on the metrics capture like `--stages` does.

`--sources <k>` writes the rows round-robin (one write transaction each) over k tables, each its
own source (`bench`, `bench1`, ...) with one webhook pipeline (`hook`, `hook1`, ...), and above 1
adds the log entries the workers read per row delivered (1.00 when each pipeline reads only its own
source's entries). `--sources 1`, the default, prints what it always did.

`--fill-ms <ms>` sets the source's `batch_max_fill`, `--in-flight <n>` its `max_in_flight_batches`, and
`--reader-pool <n>` / `--worker-pool <n>` the `system_db_pool` sizes; each defaults to walle's own
default (pools: relative to `--partitions`), so omitting them measures the shipped defaults. Run
`--repeat 3` and judge a change against the min-max spread of the run before it. Check the machine
first: a 1-minute load above ~6 (swap in use, other builds or containers) makes the tail, p99 above
all, jump by seconds between repeats.

Always use `--release`. `WALLE_TEST_PG` picks the Postgres version (default 17). `--pg-url`
uses an existing server (superuser, any database; it creates and drops `bench_src` and
`bench_sys`); `--sys-pg-url` puts walle's system DB on another server. By default the source and
the system DB are two separate containers, so log writes do not show up in the source's WAL and
slot lag.

## Log operations and retention

`--retention on` (the default) runs the log janitor with walle's default `log.retention` (keep
`0s`, interval `1s`, batch `5000`, vacuum every `5s`); `--retention-batch` and
`--retention-interval` override those two. `--retention off` sets `keep: 365d` and
`interval: 60s`: the janitor still starts and reads the log's usage once a minute, but deletes and
vacuums nothing. Both are plain config, so the code under test is the shipped code.

The append and read latencies are exact: walle runs with a `RunHooks::log_layer` that wraps the
log store every reader appends through and every worker reads through, and records the duration of
every successful `append` and of every successful `read` that returned entries (an empty read is a
poll). Percentiles are by nearest rank over all samples. The janitor's own statements are not
counted.

The size sample is `pg_table_size('walle.log_batches')` (heap and TOAST, no indexes), the retained
batches, their stored payload bytes (`pg_column_size`, i.e. after compression: the live data) and
`n_dead_tup` of the table and its TOAST table from `pg_stat_all_tables` (as the statistics last
reported them). With retention on, the size should plateau once the
janitor's `VACUUM` keeps up; with it off, it grows with the rows inserted. How far above the live
data the plateau sits is meaningful only when a window of data is retained (a slow pipeline or
`keep`): with delivered batches deleted within a tick the live data is almost nothing and the
ratio is not informative. The sampler (every 30 s) runs `sum(pg_column_size(payload))`, which scans
the whole table, so it adds its own load on a large log. A run of 1M unpaced rows
lasts well under a minute, so it shows one or two periodic samples plus the final one; use
`--rate` for a long steady-state run.

## Stage breakdown (`--stages`)

`--stages` runs walle with an in-memory metrics capture instead of the default telemetry and, after
the run, prints one line per histogram next to the receiver-side commit-to-deliver figures:
`walle.source.receive.latency`, `walle.source.batch.duration`, `walle.log.append.duration`,
`walle.worker.read.latency`, `walle.delivery.duration`, `walle.delivery.latency`. All attribute
series of a histogram are merged. A second block, "probes", prints the finer probes: one line per
`phase` value of `walle.log.append.phase.duration` and `walle.worker.phase.duration`, plus
`walle.log.visible.latency` and `walle.source.batch.fill`. The percentiles are interpolated
linearly inside the histogram bucket that holds them (bucket bounds are 1, 2.5, 5, 7.5, 10, 15,
20, 25, 30, 40, 50, 60, 75, 90, 100, 125, 150, 175, 200, 250, 300, 400, 500, 750 ms and 1, 2.5, 5,
10, 30 s for the latency histograms), so they are accurate to the bucket width, not exact; the receiver-side numbers are exact. The `latency` histograms are measured from the source
commit time (`txn.commit_ts`) and share the clock caveat below; the `duration` histograms time one
operation. The capture adds a little recording overhead to the run.

## Reading the numbers

- **Latency clock.** Latency is the receiver's `SystemTime` at request arrival minus
  `txn.commit_ts` (the source commit time, Unix micros). Both clocks must be the same host
  clock: Docker Desktop and native Linux containers use the host kernel's clock, so this holds
  for the default container setup. With `--pg-url` against a remote server, clock skew goes
  straight into the numbers (negative differences are clamped to 0).
- **Per-change latency.** Every change of a transaction shares one `commit_ts`, so the last row
  of a 1000 row transaction is measured against the same commit as the first; transaction size
  (`--batch`) is a floor on the tail.
- **Unpaced runs queue everything.** Writers finish a million rows in about a second, so
  unpaced latency is queueing delay behind the pipeline, not steady-state latency. Use `--rate`
  to measure latency at a sustained input rate.
- **Delivered** counts changes received, including redeliveries; the run fails if fewer than
  `--rows` arrive.
- Slot lag is sampled, so brief peaks between samples are missed. Memory backpressure is left at
  its default (off).
