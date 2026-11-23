# walle-bench

Throughput and latency harness. One process starts Postgres in Docker (or uses `--pg-url`),
runs `walle::run::run` in-process (reader and worker roles, webhook sink) against a local
wiremock receiver, inserts rows from N writers and prints:

- rows/s into the log (rows over the time until the newest `walle.log_batches.created_at`),
- rows/s delivered to the receiver,
- commit-to-deliver latency p50/p95/p99/max,
- peak slot lag (`pg_current_wal_lsn() - confirmed_flush_lsn`, sampled every 500 ms), also
  converted to seconds at the WAL rate observed while inserting,
- with `--stages`: p50/p95/p99 of each pipeline stage (see below).

```sh
cargo run -p walle-bench --release -- --rows 1000000 --writers 8 --batch 1000 --partitions 16
cargo run -p walle-bench --release -- --rows 1000000 --rate 50000   # steady state, paced writers
cargo run -p walle-bench --release -- --copy                        # COPY instead of INSERT ... SELECT
cargo run -p walle-bench --release -- --rate 50000 --stages        # per-stage latency breakdown
cargo test -p walle-bench -- --ignored                              # smoke test, needs Docker
```

Always use `--release`. `WALLE_TEST_PG` picks the Postgres version (default 17). `--pg-url`
uses an existing server (superuser, any database; it creates and drops `bench_src` and
`bench_sys`); `--sys-pg-url` puts walle's system DB on another server. By default the source and
the system DB are two separate containers, so log writes do not show up in the source's WAL and
slot lag.

## Stage breakdown (`--stages`)

`--stages` runs walle with an in-memory metrics capture instead of the no-op telemetry and, after
the run, prints one line per histogram next to the receiver-side commit-to-deliver figures:
`walle.source.receive.latency`, `walle.source.batch.duration`, `walle.log.append.duration`,
`walle.worker.read.latency`, `walle.delivery.duration`, `walle.delivery.latency`. All attribute
series of a histogram are merged. The percentiles are interpolated linearly inside the histogram
bucket that holds them (bucket bounds are 1, 2.5, 5, 10, 25, 50, 75, 100, 150, 200, 300, 500, 750 ms
and 1, 2.5, 5, 10, 30 s for the latency histograms), so they are accurate to the bucket width, not
exact; the receiver-side numbers are exact. The `latency` histograms are measured from the source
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
