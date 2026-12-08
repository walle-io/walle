---
title: Architecture
description: How a change travels from Postgres through walle's internal log and workers to a sink.
sidebar:
  order: 1
---

walle reads changes from Postgres logical replication, writes them durably to an internal log in
its own system database, and has workers deliver them from that log to sinks. Each stage is a
role of one binary, so a single process can run everything or the roles can run apart. The source's
replication slot advances once a change is durable in the log, not when a sink has taken it.

```text
Postgres source ──(replication slot)──▶ reader ──▶ internal log ──▶ workers ──▶ sinks
                                                   (system DB)        │
                                                                      └─▶ parked changes (DLQ)
```

walle is built in Rust on top of [supabase/etl](https://github.com/supabase/etl), which handles
the Postgres replication protocol.

## Roles

`walle --roles=<list>` picks what a process does; the default is `all`. The roles are listed in
the [CLI reference](/walle/reference/cli/#walle):

| Role         | Does                                                                         |
| ------------ | ---------------------------------------------------------------------------- |
| `reader`     | streams a source's replication slot into the log (one active per slot)       |
| `worker`     | reads the log, filters and transforms changes, and delivers them to the sink |
| `backfiller` | copies tables of a source to its pipelines                                   |
| `api`        | serves the management API (when the config has an `api` section)             |
| `ui`         | serves the web console                                                       |

Every process with the `reader` or `worker` role also runs a janitor that trims the log (see
[Retention and backlog limits](/walle/concepts/retention/)).

In the default `single` mode each role runs as one process: the reader of a source, and the worker
of a pipeline, are whichever process starts. With `cluster.mode: distributed` several processes
can run the same role, and leases decide who does what:

| Role         | In distributed mode                                                                        |
| ------------ | ------------------------------------------------------------------------------------------ |
| `reader`     | one process leads each source; the others of the role stand by and take over if it stops   |
| `worker`     | each pipeline's partitions are spread over its workers, one worker per partition at a time |
| `backfiller` | no separate process yet: the process that leads a source runs its backfills                |
| `api`, `ui`  | any number of processes; they take no lease                                                |

See [Scaling out](/walle/concepts/scaling/).

## Sources, pipelines and sinks

- A **source** is one Postgres database and its publication. walle creates nothing in it except
  its replication slot (see [Postgres source](/walle/sources/postgres/)).
- A **pipeline** connects one source to one sink. It chooses which changes reach the sink and
  what they look like ([filtering and routing](/walle/concepts/routing/)), what delivery
  guarantee it promises and what happens to changes the sink fails to take
  ([delivery](/walle/concepts/delivery/)).
- A **sink** is where changes go: [stdout](/walle/sinks/stdout/),
  [webhook](/walle/sinks/webhook/), [Kafka](/walle/sinks/kafka/), [NATS](/walle/sinks/nats/),
  [SQS](/walle/sinks/sqs/), [SNS](/walle/sinks/sns/) or [Redis](/walle/sinks/redis/).

## The path of a change

1. The reader decodes a committed transaction from the replication slot and appends its changes
   to its source's namespace of the [internal log](/walle/concepts/internal-log/) in the system
   DB.
2. Only once a batch is durable in the log does the reader let the slot advance past it, so a
   crash re-reads, and the log drops what it already holds.
3. Each pipeline's workers read their source's namespace in order, apply the pipeline's filters, routes and column
   rules, and hand the changes to the sink. Order holds per primary key.
4. A change the sink fails to take is parked and retried, or goes dead, according to the
   pipeline's `on_failure` settings; dead changes are handled in the
   [dead-letter queue](/walle/concepts/dlq/).
5. The worker commits its position in the log, and the janitor later deletes what every pipeline
   of the source has delivered.

## Where the state lives

All of walle's state is in the system DB, under two migration sets: its own (schema `walle`) and
etl's state store (schema `etl`). That includes the log, every pipeline's committed offsets,
parked changes, backfills, the schema history the reader seeds from, and the management API's
audit log and sessions. In distributed mode it also holds the leases and the members that share
the work (see [Scaling out](/walle/concepts/scaling/)).
