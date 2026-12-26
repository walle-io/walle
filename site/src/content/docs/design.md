---
title: Design
description: The main design choices behind walle, and where the full design records live.
---

This page summarizes the choices that shape walle and links to the concept page for each. The
reasoning, the alternatives weighed and the measurements behind them are in the design records on
GitHub (see [The design records](#the-design-records) below).

## Nothing extra in the source

walle creates nothing in a source database except its replication slot: no tables, triggers or
schemas. The source needs logical replication, a publication and a role with `REPLICATION` and
`SELECT`. Backfills read chunks in read-only transactions and keep their state in walle's own
database. See [Postgres source](/walle/sources/postgres/) and [Backfills](/walle/operations/backfills/).

## Postgres as the only dependency

walle's state and its internal log live in a second Postgres database, the system DB, so a
deployment is walle plus Postgres, with no broker next to it. The log is partitioned by primary
key, which keeps order per key, and stores one batch of changes per row. See
[Architecture](/walle/concepts/architecture/) and [Internal log](/walle/concepts/internal-log/).

## Acknowledge after the log, not after the sink

The reader lets the source's replication slot advance only once a batch is durable in the log.
Sinks then read from the log at their own pace, each pipeline as its own consumer group, and a
crash replays from the slot while the log drops what it already holds. See
[Internal log](/walle/concepts/internal-log/#durability-and-re-reads).

## One binary, several roles

The same binary runs as reader, worker, backfiller, API and UI, all in one process by default or
apart with `--roles`. See [Architecture](/walle/concepts/architecture/#roles) and
[Splitting roles](/walle/deployment/kubernetes/#splitting-roles).

## Failures are parked per key

A change the sink fails is parked with every later change of its key and retried with backoff,
while other keys keep flowing. Changes that run out of attempts stay in a dead-letter queue until
an operator acts, and every change that leaves a pipeline undelivered leaves a tombstone. Each
pipeline declares its guarantee: `at_least_once`, `at_most_once` or `exactly_once`. See
[Delivery](/walle/concepts/delivery/) and [Dead-letter queue](/walle/concepts/dlq/).

## Exactly once through sink transactions

Under `exactly_once`, each batch and the pipeline's position are written to the sink in one
transaction, and a newer sink session fences an older one. walle's own position follows the
sink's. See [Exactly once](/walle/concepts/exactly-once/).

## Bounded log

A janitor deletes what every pipeline has delivered, and backlog limits cap how far one pipeline
may fall behind: at a limit, readers wait (`block`) or the pipeline skips its oldest entries and
records the loss (`old`). See [Retention and backlog limits](/walle/concepts/retention/).

## Defaults from measurements

Batch fill time, appends in flight and pool sizes default to the values that measured best with
walle's benchmark tool. See [Tuning](/walle/operations/tuning/).

## The design records

The design is recorded in two kinds of documents kept in the repository:

- [`HANDOFF.md`](https://github.com/walle-io/walle/blob/main/HANDOFF.md) is the design log, written
  while building walle: decisions, measurements and handoff notes between work sessions, kept as
  history. Early entries describe plans that later changed.
- [`docs/superpowers/plans/`](https://github.com/walle-io/walle/tree/main/docs/superpowers/plans)
  holds one plan per feature, each with a decisions file that records the options considered and
  the one chosen.

They are working documents, not user documentation: where they and this site disagree, this site
describes the current behavior.
