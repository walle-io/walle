---
title: FAQ
description: Short answers to common questions about walle, with links to the details.
---

## Is walle ready for production?

Not yet. Every release is a prerelease (`0.1.0-alpha.N`), and the [Known limitations](/walle/limitations/)
page lists what it does not do yet. Pin a release tag or an image digest, and read the release
notes before upgrading.

## What does walle need besides itself?

Two Postgres databases: the source it reads, and a system DB for its own state and internal log.
No broker, queue or cache runs next to it. See [Installation](/walle/getting-started/installation/).

## Does walle change my source database?

It creates nothing in it except its replication slot. The source needs logical replication, a role
with `REPLICATION` and `SELECT`, and a publication; nothing ever migrates a source. See
[Postgres source](/walle/sources/postgres/).

## Where do changes go?

To [stdout](/walle/sinks/stdout/), a [webhook](/walle/sinks/webhook/), [Kafka](/walle/sinks/kafka/),
[NATS JetStream](/walle/sinks/nats/), [Amazon SQS](/walle/sinks/sqs/), [Amazon SNS](/walle/sinks/sns/)
or [Redis Streams](/walle/sinks/redis/), per pipeline, after optional
[filtering and routing](/walle/concepts/routing/), [transforms](/walle/concepts/transforms/) and
[enrichment](/walle/concepts/enrichment/).

## Can a change be lost or delivered twice?

Under the default `at_least_once`, a change is acknowledged to the source only once it is durable
in walle's log, and a sink can see a change twice after a retry or restart, so sinks should upsert.
`exactly_once` (Kafka and NATS only) writes each batch to the sink in one transaction together with
the pipeline's position; `at_most_once`
never retries. See [Delivery](/walle/concepts/delivery/) and
[Exactly once](/walle/concepts/exactly-once/).

## What happens when a sink is down?

Failed changes are parked per key and retried with backoff; changes of other keys keep flowing.
Changes that run out of attempts go dead and wait in the [dead-letter queue](/walle/concepts/dlq/)
until an operator retries or removes them. Limits on parked changes and on each pipeline's backlog
decide whether walle applies backpressure or drops the oldest changes, and every dropped change is
recorded. See [Delivery](/walle/concepts/delivery/) and
[Retention and backlog limits](/walle/concepts/retention/).

## Can I send changes again?

Yes, if they are still in walle's log. A [replay](/walle/operations/replay/) delivers a time range or
offset ranges again, optionally only some tables or keys, to the pipeline's sink or to another one.
Set `log.retention.keep` beforehand: by default delivered changes are deleted at once. For the
current rows of a table, use a [backfill](/walle/operations/backfills/).

## Can I run several replicas?

Yes, in distributed mode (`cluster.mode: distributed`): processes share the work through leases.
One reader leads each source and the others stand by, and a pipeline's partitions are spread over
its workers, so a dead process is replaced in seconds. In the default `single` mode, run one
replica and replace it, never overlap. API-only processes (`--roles=api`) can run in several
replicas in either mode. See [Scaling out](/walle/concepts/scaling/) and
[Splitting roles](/walle/deployment/kubernetes/#splitting-roles).

## Can I change the config from the web UI?

No. Sources and pipelines are defined in the YAML config and are read-only in the API and the web
UI. The UI shows status and runs operations: pause and resume, the dead-letter queue, backfills,
replays, schema history and the live tail. See [Web UI](/walle/operations/web-ui/).

## How does walle relate to Sequin?

Both stream changes from Postgres to sinks, so they cover the same problem space. walle's design
centers on three choices:

- **Roles that run apart.** One binary runs as reader, worker, backfiller, API or UI, in one
  process or in several (see [Architecture](/walle/concepts/architecture/)). In distributed mode
  readers fail over and workers scale out (see [Scaling out](/walle/concepts/scaling/)).
- **A durable internal log.** The reader acknowledges the source's replication slot only once
  changes are durable in walle's own log in the system DB, not when a sink has taken them (see [Internal log](/walle/concepts/internal-log/)).
- **A real dead-letter queue.** Changes that run out of retries are kept, with their last
  error, until an operator retries or removes them (or an optional
  `max_age` expires them), and every change that leaves a pipeline undelivered leaves a tombstone saying why
  (see [Dead-letter queue](/walle/concepts/dlq/)).

walle is a separate project with its own code; it is built on
[supabase/etl](https://github.com/supabase/etl) for the Postgres replication protocol.

## What license is walle under?

walle is licensed under Apache-2.0. One file is vendored from
[supabase/etl](https://github.com/supabase/etl) (Apache-2.0): etl's Postgres text-format cell
parser, used so that backfilled rows decode exactly like streamed ones. The file's header names
its origin and lists the (small) modifications; the repository's README names the pinned revision.

Release tarballs hold the binary, `LICENSE`, `README.md`, the third-party license page and the C
library notes. The image ships the web UI's third-party licenses at
`/usr/share/doc/walle/THIRD-PARTY-LICENSES-UI.txt`.
