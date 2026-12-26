---
title: Replay
description: Send a stored range of a pipeline's changes to its sink again, or to another sink, without touching live delivery.
sidebar:
  order: 6.5
---

A replay reads changes that are still in walle's log and delivers them once more, to the pipeline's
sink or to another sink you configured for it. Live delivery goes on beside it: a replay has its
own place in the log, and never moves the pipeline's.

Before you send anything to a consumer that is live, read
[Order against live delivery](#order-against-live-delivery). One that keeps the latest value per key
needs its stored offsets reset first, and a replay **without the `--until`** that this example has.

```sh
# See what would be sent. Creates and holds nothing.
walle replay start --pipeline orders \
  --since 2026-01-02T09:00:00Z --until 2026-01-02T10:05:00Z --dry-run
# Send it: the same command without --dry-run. It shows the same and asks first.
walle replay start --pipeline orders \
  --since 2026-01-02T09:00:00Z --until 2026-01-02T10:05:00Z
# Follow it, or stop it.
walle replay status rp-7-4f2a9c1e
walle replay cancel rp-7-4f2a9c1e
```

## Set `keep` before you need it

:::caution[With the default there is nothing to replay]
`log.retention.keep` is `0s` by default: an entry is deleted moments after every pipeline of its
source has delivered it. Raising `keep` later brings nothing back.
:::

```yaml
log:
  retention:
    keep: 24h # delivered entries stay at least this long, up to 365d
```

- **How long.** The time it takes you to notice that a consumer went wrong, plus the time to fix
  it. `keep` counts from when a change was written to the log.
- **What it costs.** Disk in the system DB: about the payload bytes written per second, times
  `keep`. The `walle.log.size` metric and `walle log status` show what the log holds now; see
  [Sizing](/walle/concepts/retention/#sizing).
- **What else it changes.** A pipeline you add later starts at the oldest retained entry, so with a
  long `keep` it first receives that history.

The config is read at start, and every process trims the log with its own `keep`: change it in the
config of all of them and restart them.

## Replay, backfill or dead-letter queue

| You want to                                                    | Use                                                        |
| -------------------------------------------------------------- | ---------------------------------------------------------- |
| send again the changes of a period, in the order they happened | a replay                                                   |
| give a sink the current rows of a table, or seed a new sink    | a [backfill](/walle/operations/backfills/)                 |
| send changes that are no longer in the log                     | a backfill: the rows as they are now, not the past changes |
| deliver changes the sink refused                               | the [dead-letter queue](/walle/operations/dlq/)            |

A backfill reads the source database. A replay reads only walle's log and never connects to the
source, except for the lookups of [enrichments](/walle/concepts/enrichment/).

## Choose what to replay

Give a time range or offset ranges, not both. The selection is turned into one offset range per
partition when the replay is created, and never passes the end the log had then, so a replay never
chases live changes.

**By time.** `--since` and `--until` take RFC 3339 times with an offset
(`2026-01-02T09:00:00Z`, `2026-01-02T11:00:00+02:00`). `--until` is exclusive and defaults to now.

- The time is when walle **wrote the change to its log**, by the system DB's clock. It is not the
  commit time in the source: if the reader was behind, a change is in the log later than it was
  committed.
- The log is cut in whole batches, and batches written at the same moment can be slightly out of
  time order. Some changes from just before `--since` can be included. At the other edge, a
  batch from just before `--until` can be left out, so give a slightly later `--until`.

**By offset.** `--range P:FROM..TO` selects the offsets from `FROM` up to, not including, `TO` of
partition `P`, once per partition. Without `TO` it goes to the partition's end. Every delivered
change carries its `offset`, and `walle log status` shows each partition's start and end.

**By table.** `--table schema.table`, repeatable, at most 100. The table must be one the source has
shown a change of and the pipeline selects. Without `--table`, every table the pipeline selects.

**By key.** `--key '{"id": 42}'` with exactly one `--table`, repeatable, at most 1,000. Each key
names all key columns of the table and no others. Truncates have no key, so they are left out.
Command lines are visible in the process list and in shell history: to keep keys out of both, use
`--keys-file PATH`, or `--keys-file -` for standard input. The file holds a JSON array of keys or
one key per line, at most 1 MiB.

**Speed.** `--rate N` sends at most `N` changes a second, over all partitions. Without it there is
no limit. Changes the selection leaves out do not count.

### Key values by type

A key is compared with the form in which walle's payload writes the value. walle converts what you
type to that form, and refuses a value the column cannot hold.

| Column type                                                | Give                                                                                  |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `int2`, `int4`, `int8`, `oid`                              | a number or a string: `42`, `"42"`                                                    |
| `numeric(p,s)`                                             | a number or a string that needs no rounding: `"42.5"`; also `"NaN"`                   |
| `bool`                                                     | `true` or `false`                                                                     |
| `text`, `varchar`                                          | a string, exactly as stored                                                           |
| `char(n)`                                                  | a string; trailing spaces do not matter                                               |
| `uuid`                                                     | a string, with or without hyphens, in either case                                     |
| `bytea`                                                    | a base64 string                                                                       |
| `date`                                                     | days since 1970-01-01 as a number, not `"2026-01-02"`; or `"infinity"`, `"-infinity"` |
| `timestamp`, `timestamptz`                                 | microseconds since 1970-01-01 UTC as a number; or `"infinity"`, `"-infinity"`         |
| `time`                                                     | microseconds since midnight                                                           |
| `timetz`                                                   | `{"micros": 0, "offset_secs": 7200}`                                                  |
| `float4`, `float8`                                         | refused                                                                               |
| `numeric` without a scale, `char` without a length         | refused                                                                               |
| `json`, `jsonb`, arrays                                    | refused                                                                               |
| any other built-in type (`inet`, `interval`, `money`, ...) | refused                                                                               |
| a column whose type changed and is logged as text          | refused                                                                               |

Where the column's type is refused, the message ends in `select its table instead`: replay the whole
table and let the consumer pick. A value that does not fit the column is refused with what the column
expects. `null` is a value only for a column that can be null.

:::caution[Enums, domains and extension types]
walle knows these columns only as text, so it cannot check or convert their keys. Spell the value
exactly as Postgres prints it: a `citext` key in the case it was stored with, a domain over `uuid`
in lower case with hyphens. Any other spelling matches nothing. A replay by key that ends
`completed` with nothing delivered or skipped says so in its `warning`.
:::

Keys follow the table's latest schema. Changes logged before a key column's type or scale changed
have the older form and do not match.

### When part of it is already deleted

A replay never leaves a gap silently. If entries of the selection were deleted, or may have been,
nothing is created and the answer names every partition:

```text
error: replay_range_trimmed: entries of the selection were trimmed
  partition 0: asked for what was appended since 2026-01-02T09:00:00Z; the log starts at 7 (oldest retained entry appended at 2026-01-02T09:41:07.120934Z)
pass --from-log-start to replay what is left
```

`--from-log-start` accepts the gap and replays what is left.

For a time range, a partition is refused when the newest entry ever deleted from it was written at or
after `--since`. What was deleted before that does not matter, however long the partition was quiet
since. Four notes:

- With `keep: 0s` this is what almost every time range gets. The partitions then say
  `(nothing is retained)`, and the message ends with one more line: `log.retention.keep is 0, so
  delivered entries are deleted at once: it must be set before the changes to replay are delivered`.
- Batches written at the same moment can be slightly out of time order, and the newest time counts. So
  a `--since` within moments of a deleted entry can be refused although no entry after it is gone.
- **`may have been deleted`** in the first line means that walle cannot tell. A version before
  migration `0021` (SQLite: `0009`) kept no record of what it deleted, so after the upgrade a partition
  it had trimmed is judged by its oldest retained entry, as if everything up to that entry were gone.
  A partition with few changes can then be refused although nothing of the range was deleted. If you
  know that it was quiet, `--from-log-start` is right. This concerns only times before the upgrade:
  what was deleted since is recorded. If a process of the older version still trims after the
  migration, the partitions it trims are judged that way for every time, until the new version's own
  retention next trims there. That can wait until every pipeline that reads the partition has
  delivered new entries of it, so a paused or lagging pipeline delays it. Then it concerns only times
  before that.
- **Set back clocks.** walle compares times by the system DB's clock. If a process of the older version
  deleted entries, and that clock was set back before the new version recorded it, a range that starts
  between the two times can be accepted although entries of it were deleted.

## Order against live delivery

- **Within a replay**, the changes of one key arrive in the order of the log.
- **Between a replay and live delivery there is no order.** Your consumer can get an old change of a
  key after a newer one it already has. A consumer that writes each change over the last one then
  holds the old value until that key changes again.

### If the consumer applies state

This is any consumer that keeps the latest value per key: a table, a cache, a search index. To repair
it with a replay, do all three:

1. **Make it apply only what is newer.** It keeps the `(offset, output_index)` of the last change
   applied for each key and skips a change that is not greater (see
   [Make order exact at the receiver](/walle/concepts/delivery/#make-order-exact-at-the-receiver)). A
   replayed change keeps the `offset` it had live. Keep the offset of a deleted key too, or an older
   insert brings the row back.
2. **Before the replay, reset the stored offsets of the affected keys**: every key the consumer lost
   or stored wrongly. Otherwise it takes the replayed changes for old ones and skips them.
3. **Replay up to now: leave out `--until`.** With the offsets reset, a replay that ends at 10:00 puts
   the value of 10:00 over a newer one, and nothing sends the newer one again.

If the consumer cannot compare offsets, do not replay to it. If the current rows are enough, use a
[backfill](/walle/operations/backfills/): it is in order with live changes per key. It sends no
deletes, so remove rows that are gone from the source yourself.

A [separate target](#where-it-goes) keeps the live consumer out of it, but whoever merges the two
needs the same rules.

Two things that look like a protection and are not:

- **Pausing the pipeline pauses its replays too**, so it cannot be used to let a replay go first.
- **`position` is not a sort key.** It is base64 text, and the positions of backfilled rows do not
  compare with those of streamed changes. Use `offset`.

### If the consumer only appends

An event store or an audit trail needs no order protection, and a replay with `--until` is fine. It gets
each change it already has a second time: to drop those, look up `replay.of` among the
idempotency keys it has stored.

## Where it goes

Without `--target`, a replay goes to the pipeline's own sink. To send it elsewhere, name the
destinations beforehand:

```yaml
pipelines:
  - id: orders
    source: main
    sink:
      kind: kafka
      config: { brokers: "broker:9092", topic: "orders" }
    replay:
      targets:
        side:
          kind: kafka
          config: { brokers: "broker:9092", topic: "orders-replayed" }
```

A target takes `kind`, `config` and `delivery` like the pipeline's `sink`; without `delivery` it has
the pipeline's. It must accept the fields the pipeline's `route` sets. Targets are checked at start
and by `walle check`, which also warns when a pipeline has targets while `keep` is 0. See
[`pipelines[].replay`](/walle/reference/configuration/#pipelinesreplay).

:::caution[A route can send a replay to the live destination]
The pipeline's [`route`](/walle/concepts/routing/) applies to replays, and it wins over the target's
address. If it sets `topic` (Kafka), `subject` (NATS), `stream` (Redis), `queue_url` (SQS) or
`topic_arn` (SNS), the target's own topic, subject, stream or queue is not used, and **replayed
changes can go to the live consumers**. `walle check`, the preview and the web UI say so:

```text
destination: replay target side (kafka, at_least_once), as configured in walle.yaml
warning: the pipeline's route sets topic, which takes the place of the target's own: replayed changes may go to the same place as live ones
```

Do not start such a replay unless that is what you want. For Kafka, NATS and Redis, give the target
other servers: the route then names a topic, subject or stream there. For SQS and SNS a target cannot
help, because the route names the whole address.

A [Python function](/walle/concepts/python/) can set a route too, and no check can see that: read the
function. A webhook's `path` is appended to the target's own `url`, so it does not lead back to the
live endpoint.
:::

**A replay uses today's config.** Table and operation selection, filters, columns, enrichments,
Python functions and `route` are those the pipeline has now, not those it had when the change was
first delivered. Enrichment reads the database as it is now. A change the config leaves out today is
counted as `filtered`. A new config applies to a running replay from the process's next start.

## Delivery modes

The replay delivers with the `delivery` of the sink it goes to.

| `delivery`      | A sink outage                   | A crash or a restart                                           |
| --------------- | ------------------------------- | -------------------------------------------------------------- |
| `at_least_once` | retried for as long as it lasts | sends at most one batch per partition again                    |
| `at_most_once`  | **ends the replay as `failed`** | can lose one batch per partition                               |
| `exactly_once`  | retried for as long as it lasts | nothing is stored twice; each change is stored once per replay |

- **`at_most_once`.** walle records a batch as done before it sends it, so it cannot try again without
  risking a duplicate. The first change that does not arrive ends the replay, even in a short
  outage. A failed enrichment lookup does the same. What it lost is counted as
  [`undelivered`](#send-the-undelivered-changes).
- **`exactly_once`.** The replay writes under its own name, `<pipeline>~<replay id>`: permissions on
  the broker must cover it ([Kafka](/walle/sinks/kafka/#exactly-once),
  [NATS](/walle/sinks/nats/#exactly-once-on-nats)). When it has ended, that position stays at the
  broker: a consumer group on Kafka until the broker expires it, a marker message per partition on
  NATS until the stream's limits or a purge remove it. More under
  [Exactly once](/walle/concepts/exactly-once/#replays).

A replay never parks a change. Nothing of it reaches the dead-letter queue, and it leaves the
pipeline's parked changes alone.

## Recognise replayed messages

Every replayed change has a `replay` field in its payload, after `origin`. Live changes have none.

```json
"offset": 6,
"origin": { "kind": "stream" },
"replay": {
  "id": "rp-7-4f2a9c1e",
  "of": "e9708312a4893f7486ce02a9b71fcdcb",
  "epoch": 1798239277178
}
```

| Header or attribute     | Kafka, NATS, Redis | Webhook             | SQS, SNS            | Value                                                       |
| ----------------------- | ------------------ | ------------------- | ------------------- | ----------------------------------------------------------- |
| `walle-replay-id`       | yes                | yes                 | yes                 | the replay's id                                             |
| `walle-replay-epoch`    | yes                | yes                 | in the payload only | rises each time another run takes the replay over           |
| `walle-replay-of`       | yes                | in the payload only | in the payload only | the idempotency key the change has in live delivery         |
| `walle-idempotency-key` | the replay's own   | in the payload only | the replay's own    | **differs from the live key**, the same on every redelivery |
| `walle-epoch`           | absent             | absent              | absent              |                                                             |

`stdout` has no headers; the `replay` field is in each line. `walle-pipeline` and `walle-partition`
are there as in live delivery.

- **A consumer that drops keys it has seen** lets a replay through, because the replay's keys are
  new. So do NATS and FIFO queues and topics within their deduplication windows. To take only the
  changes you missed, look up `replay.of` among the keys you have processed.
- **A receiver that rejects by `walle-epoch`** must accept a delivery without it. Do not read a
  missing `walle-epoch` as 0, and never compare `walle-replay-epoch` with it or store it as the
  highest epoch: live deliveries would then be rejected. To reject a stale delivery of a replay,
  keep the highest `walle-replay-epoch` per (`walle-replay-id`, `walle-partition`).

## Limits

A replay keeps its entries in the log until it has passed them, whatever `keep` says. It never
blocks the source and is never skipped forward. Instead, `log.replay` bounds it:

| Setting                               | Default | Meaning                                                                                    |
| ------------------------------------- | ------- | ------------------------------------------------------------------------------------------ |
| `log.replay.max_backlog.max_bytes`    | `10GiB` | the most bytes one replay may keep **on its own**; above it the replay fails               |
| `log.replay.max_backlog.max_messages` | `null`  | the same, in changes                                                                       |
| `log.replay.max_running`              | `1`     | replays of one pipeline that run at once, over all instances; the others wait as `pending` |
| `log.replay.parallelism`              | `4`     | partitions one replay delivers at once                                                     |

Only entries that nothing else keeps count towards `max_backlog`: every pipeline of the source is
past them, and they are older than `keep`. So a replay of the last hour under `keep: 24h` starts at
0, and grows only if it takes so long that its entries become older than `keep`. `walle replay status` shows
the count as `held entries` and `held bytes`, and `walle check --connect` warns at 80 % of a limit.
Two exceptions:

- If no pipeline reads the source any more, everything from the replay's position to the end of
  the log counts.
- After the system DB's clock was set back, the count can be too high, never too low: a replay may
  be ended early.

## States

| State       | Means                                                                                            | Keeps entries in the log |
| ----------- | ------------------------------------------------------------------------------------------------ | ------------------------ |
| `pending`   | created, not started: it waits for its turn (`max_running`) or for an instance with its target   | yes                      |
| `running`   | started. Also while the pipeline is paused, the sink is down, or the process that ran it is gone | yes                      |
| `completed` | every change of the ranges was delivered, filtered or skipped                                    | no                       |
| `cancelled` | an operator stopped it                                                                           | no                       |
| `failed`    | it cannot go on; `error` says why                                                                | no                       |

The last three are final. A replay cannot be resumed after one of them, but you can
[start a new one where it stopped](#go-on-after-a-failure).

- **Restarts and crashes** do not end a replay. The process goes on at the last recorded position
  when it is back; in distributed mode another instance with the `worker` role takes over once the
  lease has expired.
- **Counts.** `delivered`, `filtered` and `skipped` count changes read from the log, not the
  messages a [fan-out](/walle/concepts/transforms/#fan-out) makes of them. `filtered` includes what
  the selection left out; `skipped` are changes whose transform failed under
  `on_transform_error: skip`. After a crash these can lack the last second, or under `exactly_once` the
  last transaction. The cursors are exact.
- **`at least N delivered`** after a cancel, or after the replay failed on `max_backlog`: the run has
  not reported its last counts yet. That takes about a second, and `walle replay status` then shows the
  final number (`counts_final` in the API). If the process that ran it died, it stays at least.
- **`undelivered`** is above 0 only under `at_most_once`: changes that were recorded as done and may not
  have reached the target. Around a takeover a change can be counted as both `delivered` and
  `undelivered`: too many are reported rather than too few. See
  [Send the undelivered changes](#send-the-undelivered-changes).
- **Cancelling** stops the replay within about a second. What was delivered stays delivered, and up to
  one batch per partition past the cursor may have arrived too: it is not in the count. Under
  `at_most_once` the batch being sent at that moment can be lost, and is then counted as
  `undelivered`. Under `exactly_once` a transaction whose commit was already on its way can still be
  stored. To Kafka, `read_committed` consumers of the topic usually go on within seconds of the cancel;
  if the broker throttles walle's producer it can take up to `transactions.timeout_ms`.
- **What to do next.** A replay that was cancelled or failed says in its `next step` which offsets a new
  one takes to send the rest. `walle replay status`, the API (`next_step`) and the web UI show the same
  text.

### Why a replay does not move

A `pending` or `running` replay that waits says for what, since when, and how many times in a row it
has tried. `walle replay status` and the replay's page in the web UI show it in full:

```text
waiting: the sink does not take its changes: they are sent again until it does (partition 0, kafka, retryable) (since 2026-01-02T10:12:07.120934Z, 14 attempts)
```

`walle replay list` shows the reason alone, such as `waiting: sink`:

| Reason        | It waits for                                                                                                                | What to do                                          |
| ------------- | --------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| `paused`      | its pipeline to be resumed                                                                                                  | resume the pipeline                                 |
| `sink`        | the sink, which refuses its changes for now, has not answered for 10 s, or cannot be opened (`exactly_once`)                | repair the sink; the replay goes on by itself       |
| `lookup`      | an enrichment lookup that fails or does not answer                                                                          | check the database the enrichment reads             |
| `python`      | a Python call that does not finish                                                                                          | see [below](#when-a-replay-fails)                   |
| `log`         | walle's log, which cannot be read or written                                                                                | check the system DB                                 |
| `setup`       | something its run needs at the start, such as the table schemas for its functions                                           | read walle's log                                    |
| `max_running` | its turn: `log.replay.max_running` replays of the pipeline run. A `running` one can wait too, after the setting was lowered | wait, cancel one of them, or raise the setting      |
| `no_instance` | an instance with the `worker` role and with its pipeline and target in the config                                           | start one, or give the running ones the same config |

The sink's own message is not shown, because it can quote row data: it is in walle's log. When several
partitions wait, the one that has waited longest is named. A replay held back by its `--rate` is not
waiting. For `max_running` and `no_instance` the time is that of the replay's creation, or of its last
change if it ran before. After the process that ran it has died, an old reason can still show for up
to about 30 seconds.

## When a replay fails

Read `error` with `walle replay status <id>`. walle's own log has the sink's or the transform's full
message.

- **`the <kind> sink did not take the change`**: the sink refused it (too large, invalid topic, not
  authorised), or under `at_most_once` was away. Fix the cause, then
  [go on from there](#go-on-after-a-failure).
- **`its transform failed (stage ..., on_transform_error: dead)`**: a filter, column rule, function or
  route cannot be applied to an old change. Fix the config, or set `on_transform_error: skip`, which
  also applies to live delivery.
- **`opening the <kind> sink failed`**: only under `exactly_once`. Often the replay's name,
  `<pipeline>~<replay id>`, is not covered by the permissions on the broker, or on NATS by the stream's
  subjects: see [Kafka](/walle/sinks/kafka/#exactly-once) and
  [NATS](/walle/sinks/nats/#exactly-once-on-nats). Grant them by prefix, then start again.
- **`an enrichment lookup failed`**: only under `at_most_once`; the other modes retry lookups.
- **`its python call did not finish in N attempt(s)`**: the call ran into its time limit
  `on_failure.retry.max_attempts` times (unset: it is retried without limit), or once under
  `at_most_once`.
- **`replay_hold_exceeded: max_bytes`** (or `max_messages`): it alone kept more than
  `log.replay.max_backlog`. Raise the limit or `keep`, replay less at a time, or raise its `--rate`.
- **`no running instance has replay target ...`**: the target was removed from the config or renamed.
  In distributed mode the replay fails after 5 minutes without one, so that a rolling deploy can bring
  the target; in single mode it fails at once.
- **`pipeline <id> reads source <b> now, and the replay is of source <a>`**: the pipeline's `source`
  changed. Its old entries cannot be replayed through it.
- **`pipeline <id> was removed: its consumer group was forgotten`**: the pipeline left the config and
  `log.orphan_grace` passed, or somebody ran `walle log forget-group`.

**It may have delivered past where it stopped.** Changes go to the sink in batches. When the sink
refuses one, changes of other keys in the same batch may have arrived already, so a failed replay
can have delivered up to one batch per partition past its cursor. A new replay from the cursor
sends them again.

**A Python call that never returns** does not fail the replay: it waits, as live delivery does, with
the reason `python`. Cancel it, or restart the process.

### Go on after a failure

Start soon: a failed or cancelled replay no longer keeps its entries, and those older than `keep` are
deleted within moments. The status shows what it was asked for, how far each partition got, and the
offsets of a new replay that sends the rest:

```text
target: side
delivery: at_least_once
tables: public.orders
keys: every key
partition 0: offsets 0..900, cursor 412
partition 1: offsets 0..870, cursor 870
error: the kafka sink did not take the change; walle's log has its error (partition 0, offset 412)
next step: to send the rest, start a new replay with the same target, tables, keys and rate of: partition 0 offsets 412..900. Fix the cause first: a change that the target refused for good fails the new replay too. Changes in these ranges that did arrive are sent twice. Start soon: this replay no longer keeps the entries, and once the log has deleted them they cannot be replayed
```

Start it with those ranges and **the same target, tables and keys** (and `--rate`, if the status shows
one): without them it sends everything, to the pipeline's own sink. A partition that is done is not
in the list. Under `at_most_once` read
[Send the undelivered changes](#send-the-undelivered-changes) too.

```sh
walle replay start --pipeline orders --range 0:412..900 --target side --table public.orders
```

If the change at that offset can never be delivered, start one after it: `--range 0:413..900`.

**If the status says `keys: 1 (not shown)`**, or another number, the new replay needs those keys too, or
it sends every key. The command line never prints them. The replay's page in the web UI and
`GET /api/v1/replays/{id}` show them to a user with `data:read`.

### Send the undelivered changes

Under `at_most_once` the cursor is not enough: the batch that was lost is behind it, and several
partitions can have lost one in the same outage, while `error` names only one of them. The status
counts them all and says where they are. The list, the API and the web UI warn too:

```text
target: side
delivery: at_most_once
state: failed
tables: every table
keys: every key
undelivered: 23
undelivered in partition 0: offsets 400..412, 12 changes
undelivered in partition 1: offsets 859..870, 11 changes
partition 0: offsets 0..900, cursor 412
partition 1: offsets 0..870, cursor 870
error: the kafka sink did not take the change; walle's log has its error (partition 0, offset 400)
warning: 23 changes may not have reached the target (at_most_once commits a change before it sends it): its next step sends them
next step: to send the rest, start a new replay with the same target, tables, keys and rate of: partition 0 offsets 400..900, partition 1 offsets 859..870. Fix the cause first: a change that the target refused for good fails the new replay too. Changes in these ranges that did arrive are sent twice. Start soon: this replay no longer keeps the entries, and once the log has deleted them they cannot be replayed
```

**First fix the cause**, which walle's log has: an `at_most_once` replay that meets it again fails again,
and loses another batch. But do not wait long, because the log may delete the entries.

The undelivered offsets are only what was lost. A failed or cancelled replay also has the rest of its
ranges to send. So the next step takes each partition from its **first undelivered offset** to the end
of its range, and one that lost nothing from its cursor. Start it with the same target, tables and keys
(and `--rate`, if the status shows one):

```sh
walle replay start --pipeline orders --range 0:400..900 --range 1:859..870 --target side
```

If the change named in `error` can never be delivered, start that partition one after it:
`--range 0:401..900`.

- An undelivered range can hold changes that did arrive. They are sent twice. walle keeps at most 8
  ranges per partition and then joins the two oldest, so a range can also cover changes between them
  that were never lost. The count does not include those.
- A target that applies state must skip older offsets, as
  [above](#if-the-consumer-applies-state): newer changes may have reached it meanwhile.
- A `cancelled` replay can have undelivered changes too, and so can one that `completed` after another
  instance took it over. Look at the count, not only at the state. For a completed one the next step has
  only the undelivered ranges. A replay takes one range per partition, so start another one for a second
  range of the same partition.
- After a failure, look again some seconds later: a partition that was still sending is counted when
  its sink has answered.
- **If the log no longer has them**, the new replay is refused with `replay_range_trimmed`. Those
  changes are gone. A [backfill](/walle/operations/backfills/) can give the pipeline's own sink the
  current rows, but it cannot go to a replay target.
- **After a process was killed**, some losses are not counted: the batches it was sending, at most one
  per partition, and what it had lost in its last second. The only sign of them in the status of a
  `completed` replay is that `delivered`, `filtered` and `skipped` together are fewer than the entries of
  its ranges. If that matters, replay the whole selection again. walle's log has a line with `from`, `to`
  and `changes` for each loss it knew of.

## Recipes

In all of them, `--dry-run` first: read `destination`, any `warning`, and the number of entries.

### A consumer lost an hour

It was down, or stored the wrong thing, from 09:00 to 10:00 UTC, and is healthy again.

**First: does the consumer apply state** (a table, a cache, an index)? Then make sure that it skips a
change with an older offset, as [Order against live delivery](#if-the-consumer-applies-state) says. A
replay can bring it an old value after a newer one, and so can a dead-letter retry with
`on_failure.exhausted: skip`. If it cannot skip them, send neither: use a
[backfill](/walle/operations/backfills/).

**Second: does walle still have the changes to deliver?** If the consumer answered with errors, look at
the [dead-letter queue](/walle/operations/dlq/). Each list shows only the oldest 50 unless you raise
`--limit` (if you get as many as the limit, raise it further), and `CREATED` is when a change was
parked:

```sh
walle dlq list --pipeline orders --status retrying --limit 1000
walle dlq list --pipeline orders --status dead --limit 1000
```

- **`retrying`**: walle sends them again by itself, except those that wait behind a `dead` change of the
  same key. Those follow once it is retried or removed.
- **`dead`**: they wait for you. Send the ones from that hour by their `ID`:

  ```sh
  walle dlq retry --pipeline orders --id 12 --id 15
  ```

  `--all-dead` in place of the ids sends **every** dead change of the pipeline to the live sink, however
  old, and does not ask. With `on_failure.exhausted: skip` retried changes arrive after later changes of
  their keys.

- **Nothing there?** Under `exactly_once` an outage holds the pipeline, which goes on by itself. Under
  `at_most_once` the changes were dropped: replay them.

**Third: replay** what the consumer accepted and then lost or stored wrongly, or what `at_most_once`
dropped.

If it applies state, reset the stored offsets of the affected keys, then replay from a little before
the hour **up to now**:

```sh
walle replay start --pipeline orders --since 2026-01-02T08:55:00Z --dry-run
walle replay start --pipeline orders --since 2026-01-02T08:55:00Z
```

If it only appends, the hour is enough, with a few minutes on either side:

```sh
walle replay start --pipeline orders \
  --since 2026-01-02T08:55:00Z --until 2026-01-02T10:05:00Z --dry-run
walle replay start --pipeline orders \
  --since 2026-01-02T08:55:00Z --until 2026-01-02T10:05:00Z
```

Add `--rate 500`, or what the consumer can take, if it must keep up with live changes too. Follow it
with `walle replay status <id>` until it is `completed`, and check that `undelivered` is 0.

### Send one customer's changes again

These commands replay **up to now**, to the live sink. A consumer that applies state must skip older
offsets and needs its stored offsets for these keys reset first, as
[above](#if-the-consumer-applies-state).

By the key of the table:

```sh
walle replay start --pipeline orders --since 2026-01-02T00:00:00Z \
  --table public.customers --key '{"id": 42}'
```

For the customer's rows in another table, give the keys of those rows. Write them to a file, look at
it, then replay:

```sh
psql "$APP_DB" -Atc "select json_build_object('id', id) from orders where customer_id = 42" > keys.jsonl
wc -l keys.jsonl
walle replay start --pipeline orders --since 2026-01-02T00:00:00Z \
  --table public.orders --keys-file keys.jsonl
```

- **Rows that no longer exist are missing** from such a query, and so are their deletes. If they matter,
  add their keys from another record, or replay the table without keys.
- **A replay takes at most 1,000 keys**, and more are refused. Split the file
  (`split -l 1000 keys.jsonl keys-`) and start one replay per part. They run one after the other.
- The file holds row data: delete it afterwards.

With `--keys-file -` the keys come from standard input. walle then cannot ask, so `--yes` is needed: do
a `--dry-run` first.

### Replay to a side topic

Add a target such as `side` [above](#where-it-goes) and restart walle. Then check that the pipeline's
`route` does not send the replay to the live topic after all:

```sh
walle check
walle replay start --pipeline orders --since 2026-01-02T09:00:00Z --target side --dry-run
```

If either warns that the route sets `topic`, **stop**: the changes would go to the topic the route
names, not to the side topic (see [Where it goes](#where-it-goes)). The same is true, without a
warning, if a Python function sets the topic. Otherwise start it:

```sh
walle replay start --pipeline orders --since 2026-01-02T09:00:00Z --target side
```

The live topic gets nothing, and you can compare or merge from the side topic at your own pace.

### See what would be sent first

`--dry-run` prints the destination, the selection and the offset ranges, or the reason for a
refusal:

```text
pipeline: orders
destination: replay target side (kafka, at_least_once), as configured in walle.yaml
selection: appended since 2026-01-02T09:00:00Z until now
tables: public.orders
keys: 1 (not shown)
partition 0: offsets 0..6 (6 entries)
partition 1: offsets 0..5 (5 entries)
up to 11 entries, before the table, key and pipeline filters
An open end is taken again when the replay starts.
Replayed changes go out beside live ones: walle does not pause live delivery or order the two.
```

The number is an upper limit: it counts every entry in the ranges, also those of other tables and
keys. To see the messages themselves, replay to a side target first.

### Stop it now

To stop everything a pipeline replays, cancel the **pending** replays first, then the running one: when
a running one ends, the next pending one starts within about a second.

```sh
walle replay list --pipeline orders --state pending running
walle replay cancel rp-9-0c31d5ab --yes   # the pending ones
walle replay cancel rp-7-4f2a9c1e --yes   # then the running one
```

Pausing the pipeline stops its replays with one action, and they go on at the resume. It stops the
pipeline's **live** delivery too.

## By command line, API or web UI

All three do the same and write the same audit records, `replay.start` and `replay.cancel`.

**Command line.** [`walle replay`](/walle/reference/cli/#walle-replay) works on the system DB, so it
needs the config file and no running API. A replay is delivered by a running walle with the
`worker` role, which picks it up within about a second.

- The destination it shows comes from the config file you give it. The running instance delivers with
  its own, so use the same file.
- With a SQLite system DB, run it where that file is. In a container:
  `docker compose exec walle walle replay list`.
- `start` and `cancel` ask first. Without a terminal, pass `--yes`.
- Keys are never printed, only counted.
- `start`, `list` and `status` take `--json`: the API's shapes on standard output, and messages on
  standard error.

```sh
walle replay list --pipeline orders --state running pending   # newest first
# id, pipeline, state, target or -, delivered, entries left; then, if any: what the route sets in
# place of the target's address, why it waits, and a warning
walle replay status rp-7-4f2a9c1e --json
walle replay cancel rp-7-4f2a9c1e --yes
walle describe --connect                                      # each pipeline's open replays
```

Exit codes, for scripts:

| Code | Meaning                                                                                                                                                                         |
| ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0`  | done; also when the replay to cancel was cancelled already                                                                                                                      |
| `1`  | refused or failed, for example a time that cannot be read, an unknown pipeline, more than 1,000 keys or entries that are gone. No replay was created; a cancel may be run again |
| `2`  | the command line is wrong: a missing or unknown option, a `--key` that is not JSON, a keys file that cannot be used, a stray word                                               |
| `5`  | nothing to replay: the selection holds nothing                                                                                                                                  |
| `6`  | unknown whether the replay was created. Look at `walle replay list` before you try again                                                                                        |
| `7`  | the replay was created or cancelled, but the output could not be written. Look at `walle replay status`                                                                         |

**API.** Starting and cancelling need the `operator` role, reading `viewer`. Keys are shown only with
`data:read`. A request, also from the web UI, is at most 64 KiB (`413` above that), which can be fewer
than 1,000 keys: for more, use the command line, which takes 1 MiB of them.

```sh
curl -s -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"since": "2026-01-02T09:00:00Z", "until": "2026-01-02T10:05:00Z",
       "tables": ["public.orders"], "keys": [{"id": 42}], "target": "side", "rate": 100,
       "dry_run": true}' \
  http://walle:8464/api/v1/pipelines/orders/replays
# {"ranges":[{"partition":0,"from":0,"to":6}],"max_entries":6,"routed_by":[]}
```

If `routed_by` is not empty, the pipeline's `route` decides the destination and not the target:
see [Where it goes](#where-it-goes). Leave out `dry_run` to start it: `201` with the replay. For
offsets, give `"ranges": [{"partition": 0, "from": 10, "to": 20}]` in place of the times.

A replay's `waiting` (`null` when it does not wait) has `reason`, `message`, `since` and `attempts`;
`undelivered` is the count, and `undelivered_ranges` says where. `routed_by` is there too. `next_step`
(`null` until there is one) says how to have the rest sent, and `counts_final` whether the counts are
final.

| Status | `code`                 | When                                                                                                                                                                   |
| ------ | ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `400`  | `invalid_replay`       | a bad time, range, table, key or rate                                                                                                                                  |
| `404`  |                        | no such pipeline, replay target or replay                                                                                                                              |
| `409`  | `replay_range_trimmed` | entries are gone (`"deleted": true` in `partitions`) or may be. `"from_log_start": true` replays what is left                                                          |
| `409`  |                        | cancelling a replay that completed or failed                                                                                                                           |
| `422`  | `replay_empty`         | the selection holds nothing                                                                                                                                            |
| `413`  |                        | the request is larger than 64 KiB                                                                                                                                      |
| `503`  |                        | a start that got this, or no answer, may have created the replay: look at the list first. One whose request ends while walle still looks up the ranges creates nothing |

The routes are [start](/walle/reference/api/#tag/replays/POST/api/v1/pipelines/{pipeline}/replays),
[list](/walle/reference/api/#tag/replays/GET/api/v1/replays),
[status](/walle/reference/api/#tag/replays/GET/api/v1/replays/{id}) and
[cancel](/walle/reference/api/#tag/replays/POST/api/v1/replays/{id}/cancel).

**Web UI.** The Replays page lists every pipeline's replays, and each pipeline's page shows its own.
**Preview** shows the ranges, and only then **Start replay** appears; changing a field takes the
preview away. Times are in your browser's zone, with the UTC time shown beneath. When entries are
gone, **Preview what is left** is the counterpart of `--from-log-start`. See
[Web UI](/walle/operations/web-ui/).

![A replay's page: its progress, target, selection and ranges](../../../assets/screenshots/replay-light.png)

**Audit.** The records name who, what and how many keys. A start from the command line or the web UI
leaves two: the preview (`dry_run`) and the start. What is not valid is stored as `<invalid>` in the
parameters, so that a key typed into the wrong option does not end up there. Two cases are not caught:

- a value typed as the pipeline, or as the id to cancel: the record's `resource` keeps its first 32
  characters;
- a bare value with exactly one dot in it, typed as a table: it can pass for a table name.

## Watching replays

- [`walle.replay.*`](/walle/operations/monitoring/#replay-metrics) counts changes, running and
  finished replays. Alert on `walle.replay.finished` with `state="failed"`, and on
  `walle.replay.changes` with `outcome="undelivered"`. That count never goes down, also when a loss
  turns out to be none, so the replay's status is the one to act on.
- `walle.log.replay.held.*` is what replays alone keep in the log.
- The pipeline's own delivery metrics do not include replays.
- `walle log status` lists each open replay with what it keeps.

See also [Known limitations](/walle/limitations/#replays).
