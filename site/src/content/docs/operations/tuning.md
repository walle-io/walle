---
title: Tuning
description: The knobs that trade latency against load, their defaults, and what was measured.
sidebar:
  order: 9
---

These knobs trade latency against load. All are optional; a config without them uses the
defaults, which are the best values measured with `walle-bench` (16 partitions, 50k changes/s in
1000-row transactions, 8 writers; the measurements are in the [design records](/walle/design/#the-design-records)). Measured on a laptop with Postgres in
Docker: absolute numbers will differ on your hardware, so treat the effects as directions and try
your own load with `walle-bench`.

- [`sources[].batch_max_fill`](/walle/reference/configuration/#sources) (default `50ms`, range `1ms` to `10s`): the longest a partially filled
  etl batch waits for more changes before it is appended to the log. At low load it is added to
  every change's latency; at high load batches fill first and it does not matter. Measured: 10,
  20 and 50 ms gave the same throughput; 10 and 20 ms had a lower p50 (43-54 vs 62 ms) but not a lower
  p99 beyond the run-to-run spread, and 50 ms had the lowest median p99. At 5 ms the reader could
  not keep up with 50k changes/s in an early measurement (before the pipelined emit; not re-run since).
- [`sources[].max_in_flight_batches`](/walle/reference/configuration/#sources) (default `1`, range `1` to `16`): how many batches the reader
  may have appending to the log at once. The reader dispatches a batch's append and goes on reading
  while it runs; appends to one partition still run one at a time, in order. The slot only advances
  past a batch once it and every earlier batch are durable, so at most this many batches are read
  but not yet acknowledged. After a failed append, no append that has not started yet runs
  (appends already running on other partitions may still commit, so each partition holds a prefix
  of the batches in dispatch order); the reader waits for those in flight and replays from its
  last acknowledged position. `1` makes each batch durable before the next one is dispatched.
  Measured: 1 and 2 were within each other's spread, 4 was worse in the tail. 1 (the default)
  favours tail latency under steady load; for bursty or unpaced input 4 drained faster in one
  measurement (~93k vs ~63k rows/s into the log) at the cost of tail latency on paced load. Values
  above 1 also delay acknowledgements (see [Known limitations](/walle/limitations/#running-walle)).
- [`system_db_pool.reader`](/walle/reference/configuration/#system_db_pool) and `system_db_pool.worker` (1 to 1024; defaults `log.partitions + 4`
  and `log.partitions + 8`): connections per walle process to the system DB. Readers use theirs
  for appends and schema registration; workers use theirs for reads, commits, parking, schema
  lookups and the gauge sampler. Pools connect lazily, so a process running one role opens no
  connections for the other. Too small a pool serialises appends or worker ticks; every walle
  process counts against the system DB's `max_connections`. A process also opens connections
  outside these two pools: a `LISTEN` connection and a notifier connection per log (the notifier
  connects even in a worker-only process), plus a transient migration connection at startup and,
  in a process without the API, one heartbeat connection (the API's pool serves it otherwise). A
  process running workers also holds a `LISTEN walle_control` connection and one more for reading
  the pipeline controls. A process running the API adds its own pool, `system_db_pool.api`
  (1 to 1024; default `log.partitions + 4`), and its own log's `LISTEN` and notifier connections
  (plus one more transient migration connection at startup). Add about 5 per process, and the API
  pool plus 2 where the API runs, when sizing `max_connections`. Measured at 16 partitions: in one window 10 and 10
  was slower than 20 and 24 (median p99 241 vs 139 ms), while an earlier measurement found the pool sizes indistinguishable; 32 and 40 was not faster.

`walle-bench` takes `--fill-ms`, `--in-flight`, `--reader-pool` and `--worker-pool` to try values.
