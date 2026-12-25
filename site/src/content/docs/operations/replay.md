---
title: Replay
description: Send a stored range of a pipeline's changes to its sink again, or to another sink, without touching live delivery.
sidebar:
  order: 6.5
---

A replay reads changes that are still in walle's log and delivers them once more, to the pipeline's
sink or to another sink you configured for it. Live delivery goes on beside it: a replay has its
own place in the log, and never moves the pipeline's.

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

Where a key is refused, the message ends in `select its table instead`: replay the whole table and
let the consumer pick. `null` is a value only for a column that can be null.

:::caution[Enums, domains and extension types]
walle knows these columns only as text, so it cannot check or convert their keys. Spell the value
exactly as Postgres prints it: a `citext` key in the case it was stored with, a domain over `uuid`
in lower case with hyphens. Any other spelling matches nothing. A replay by key that ends
`completed` with nothing delivered or skipped says so in its `warning`.
:::

Keys follow the table's latest schema. Changes logged before a key column's type or scale changed
have the older form and do not match.

### When part of it is already deleted

A replay never leaves a gap silently. If entries of the selection may be gone, nothing is created
and the answer names every partition:

```text
error: replay_range_trimmed: entries of the selection were trimmed
  partition 0: asked for what was appended since 2026-01-02T09:00:00Z; the log starts at 7 (oldest retained entry appended at 2026-01-02T09:41:07.120934Z)
pass --from-log-start to replay what is left
```

`--from-log-start` accepts the gap and replays what is left. Two notes:

- With `keep: 0s` this is what almost every time range gets, and the message says why.
- A source added to an older log starts above offset 0, so a `--since` before its first entry is
  refused although nothing of it was deleted. `--from-log-start` is right there.

## Order against live delivery

- **Within a replay**, the changes of one key arrive in the order of the log.
- **Between a replay and live delivery there is no order.** Your consumer can get an old change of a
  key after a newer one it already has. A consumer that writes each change over the last one then
  holds the old value until that key changes again.

Protect a consumer that applies state in one of these ways:

1. **Apply only what is newer.** Keep the `(offset, output_index)` of the last change applied for
   each key and skip a change that is not greater, as described in
   [Make order exact at the receiver](/walle/concepts/delivery/#make-order-exact-at-the-receiver). A
   replayed change keeps the `offset` it had live. If the consumer lost its data, reset these
   stored offsets with it, or it will skip the replay.
2. **Replay to a separate target** (a side topic or another endpoint) and merge from there.

Two things that look like a protection and are not:

- **Pausing the pipeline pauses its replays too**, so it cannot be used to let a replay go first.
- **`position` is not a sort key.** It is base64 text, and the positions of backfilled rows do not
  compare with those of streamed changes. Use `offset`.

A consumer that only appends, such as an event store or an audit trail, needs no protection, but it
gets each change a second time.

## Where it goes

Without `--target`, a replay goes to the pipeline's own sink. To send it elsewhere, name the
destinations beforehand:

```yaml
pipelines:
  - id: orders
    source: main
    sink: { kind: kafka, config: { brokers: "broker:9092", topic: "orders" } }
    replay:
      targets:
        side:
          {
            kind: kafka,
            config: { brokers: "broker:9092", topic: "orders-replayed" },
          }
```

A target takes `kind`, `config` and `delivery` like the pipeline's `sink`; without `delivery` it has
the pipeline's. It must accept the fields the pipeline's `route` sets, and a `route` that sets the
topic, subject, stream, queue or path sets it for the target too. Targets are checked at start and by
`walle check`, which also warns when a pipeline has targets while `keep` is 0. See
[`pipelines[].replay`](/walle/reference/configuration/#pipelinesreplay).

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
  outage. A failed enrichment lookup does the same.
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
  new. So do NATS and FIFO queues and topics within their deduplication windows. To take only the changes you
  missed, look up `replay.of` among the keys you have processed.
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
- **A replay that does not move says why**, since when, and how many times in a row it tried:
  `waiting: the sink does not take its changes: they are sent again until it does (partition 0, kafka,
  retryable) (since 2026-01-02T10:12:07.120934Z, 14 attempts)`. The list shows the reason alone:

  | Reason        | It waits for                                                                      |
  | ------------- | --------------------------------------------------------------------------------- |
  | `paused`      | its pipeline to be resumed                                                        |
  | `sink`        | the sink, which refuses its changes for now or has not answered for 10 s          |
  | `lookup`      | an enrichment lookup that fails or does not answer                                |
  | `python`      | a Python call that does not finish                                                |
  | `log`         | the system DB, which fails                                                        |
  | `setup`       | something its run needs at the start, such as the table schemas for its functions |
  | `max_running` | its turn: `log.replay.max_running` replays of the pipeline run (`pending`)        |
  | `no_instance` | an instance with the `worker` role and with its pipeline and target in the config |

  It never shows the error's own message, which can quote row data: walle's log has that. When
  several partitions wait, it names the one that has waited longest. A replay held back by its
  `--rate` is not waiting. `max_running` and `no_instance` count from when the replay was created, or,
  if it ran before, from the last change of its status.
- **Counts.** `delivered`, `filtered` and `skipped` count changes read from the log, not the
  messages a [fan-out](/walle/concepts/transforms/#fan-out) makes of them. `filtered` includes what
  the selection left out; `skipped` are changes whose transform failed under
  `on_transform_error: skip`. `undelivered` is above 0 only under `at_most_once`: changes that were
  recorded as done and may not have reached the target, with their offsets per partition. After a crash the counts can lack the last second, or under
  `exactly_once` the last transaction, and after a system DB outage they can be slightly high. The
  cursors are exact.
- **Cancelling** stops the replay within about a second. What was delivered stays delivered. Under
  `at_most_once` the batch being sent at that moment can be lost to this replay, which then counts it
  as `undelivered`, and under `exactly_once` a
  transaction whose commit was already on its way can still be stored.

## When a replay fails

Read `error` with `walle replay status <id>`. walle's own log has the sink's or the transform's full
message.

- **`the <kind> sink did not take the change`**: the sink refused it (too large, invalid topic, not
  authorised), or under `at_most_once` was away. Fix the cause, then
  [go on from there](#go-on-after-a-failure).
- **`its transform failed (stage ..., on_transform_error: dead)`**: a filter, column rule, function or
  route cannot be applied to an old change. Fix the config, or set `on_transform_error: skip`, which
  also applies to live delivery.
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

**A Python call that never returns** does not fail the replay: it waits, as live delivery does, and
the status says so.
Cancel it, or restart the process.

### Go on after a failure

Start soon: a failed replay no longer keeps its entries, and those older than `keep` are deleted
within moments. The status shows how far each partition got:

```text
partition 0: offsets 0..900, cursor 412
partition 1: offsets 0..870, cursor 870
error: the kafka sink did not take the change; walle's log has its error (partition 0, offset 412)
```

Start a new replay from each cursor to the end of its range, with the same tables, keys and target.
Leave out partitions that are done:

```sh
walle replay start --pipeline orders --range 0:412..900
```

If the change at that offset can never be delivered, start one after it: `--range 0:413..900`.

**Under `at_most_once` the cursor is not enough.** The batch that was lost is behind the cursor, and
several partitions can have lost one in the same outage, while `error` names one of them. The status
counts them all as `undelivered`, warns, and shows where they are:

```text
undelivered: 23
undelivered in partition 0: offsets 0..12, 12 changes
undelivered in partition 1: offsets 0..11, 11 changes
```

Replay those offsets too, with the same tables, keys and target: `--range 0:0..12 --range 1:0..11`.
A range can hold a few changes that did arrive, which are then sent twice. A `cancelled` replay, and
one that `completed` after another instance took it over, can have undelivered changes as well. A
partition that a failure of another one interrupted while it was sending is counted when its call
has ended, some seconds after the replay `failed`.

One case nobody can count: when the process is killed, the batches it was sending (at most one per
partition), and what it had lost in its last second, are missing from `undelivered`. walle's log has
a line with `from`, `to` and `changes` for each loss it knew of.

## Recipes

### A consumer lost an hour

It was down, or stored the wrong thing, from 09:00 to 10:00 UTC, and is healthy again.

1. If it applies state, read [Order against live delivery](#order-against-live-delivery) first.
2. Look at what is there, with a few minutes on either side, as in the first command on this page:
   `--since 2026-01-02T08:55:00Z --until 2026-01-02T10:05:00Z --dry-run`.
3. Run it without `--dry-run`, with `--rate` if the consumer must keep up with live changes too.
4. Follow it with `walle replay status <id>` until it is `completed`.

If the consumer was down and answered with errors all the time, check the
[dead-letter queue](/walle/operations/dlq/) first: walle still has those changes and delivers them by
itself.

### Send one customer's changes again

```sh
walle replay start --pipeline orders --since 2026-01-02T00:00:00Z \
  --table public.customers --key '{"id": 42}'
```

This selects by the key of the table. For the rows of another table that belong to the customer,
give the keys of those rows, for example from a query:

```sh
psql "$APP_DB" -Atc "select json_build_object('id', id) from orders where customer_id = 42" |
  walle replay start --pipeline orders --since 2026-01-02T00:00:00Z \
    --table public.orders --keys-file - --yes
```

With `--keys-file -` standard input is taken, so walle cannot ask: `--yes` is needed.

### Replay to a side topic

Add a target such as `side` [above](#where-it-goes), restart walle, then:

```sh
walle replay start --pipeline orders --since 2026-01-02T09:00:00Z --target side
```

The live topic gets nothing. Compare or merge from the side topic at your own pace.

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

## By command line, API or web UI

All three do the same and write the same audit records, `replay.start` and `replay.cancel`.

**Command line.** [`walle replay`](/walle/reference/cli/#walle-replay) works on the system DB, so it
needs the config file and no running API. A replay is delivered by a running walle with the
`worker` role, which picks it up within about a second.

- The destination it shows comes from the config file you give it. The running instance delivers with
  its own, so use the same file.
- `start` and `cancel` ask first. Without a terminal, pass `--yes`.
- Keys are never printed, only counted. `status` does print the `error` of a failed replay, which the
  API hides from callers without `data:read`: whoever runs the command has the system DB's
  credentials.
- `--json` prints the API's shapes on standard output, and messages on standard error.

```sh
walle replay list --pipeline orders --state running pending   # newest first
# id, pipeline, state, target or -, delivered, entries left; why it waits and a warning, if any
walle replay status rp-7-4f2a9c1e --json
walle replay cancel rp-7-4f2a9c1e --yes
walle describe --connect                                      # each pipeline's open replays
```

Exit codes, for scripts:

| Code | Meaning                                                                                                                                                   |
| ---- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0`  | done; also when the replay to cancel was cancelled already                                                                                                |
| `1`  | refused or failed, for example a time that cannot be read, an unknown pipeline or entries that are gone. No replay was created; a cancel may be run again |
| `2`  | the command line is wrong: a missing or unknown option, a `--key` that is not JSON, a keys file that cannot be used, a stray word                         |
| `5`  | nothing to replay: the selection holds nothing                                                                                                            |
| `6`  | unknown whether the replay was created. Look at `walle replay list` before you try again                                                                  |
| `7`  | the replay was created or cancelled, but the output could not be written. Look at `walle replay status`                                                   |

**API.** Starting and cancelling need the `operator` role, reading `viewer`. Keys, and the message of
a failure at one change, are shown only with `data:read`.

```sh
curl -s -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"since": "2026-01-02T09:00:00Z", "until": "2026-01-02T10:05:00Z",
       "tables": ["public.orders"], "keys": [{"id": 42}], "target": "side", "rate": 100,
       "dry_run": true}' \
  http://walle:8464/api/v1/pipelines/orders/replays
# {"ranges":[{"partition":0,"from":0,"to":6}],"max_entries":6}
```

Leave out `dry_run` to start it: `201` with the replay. For offsets, give
`"ranges": [{"partition": 0, "from": 10, "to": 20}]` in place of the times.

| Status | `code`                 | When                                                                                        |
| ------ | ---------------------- | ------------------------------------------------------------------------------------------- |
| `400`  | `invalid_replay`       | a bad time, range, table, key or rate                                                       |
| `404`  |                        | no such pipeline, replay target or replay                                                   |
| `409`  | `replay_range_trimmed` | entries may be gone; `partitions` lists them. `"from_log_start": true` replays what is left |
| `409`  |                        | cancelling a replay that completed or failed                                                |
| `422`  | `replay_empty`         | the selection holds nothing                                                                 |
| `503`  |                        | a start that got this, or no answer, may have created the replay: look at the list first    |

The routes are [start](/walle/reference/api/#tag/replays/POST/api/v1/pipelines/{pipeline}/replays),
[list](/walle/reference/api/#tag/replays/GET/api/v1/replays),
[status](/walle/reference/api/#tag/replays/GET/api/v1/replays/{id}) and
[cancel](/walle/reference/api/#tag/replays/POST/api/v1/replays/{id}/cancel).

**Web UI.** The Replays page lists every pipeline's replays, and each pipeline's page shows its own.
**Preview** shows the ranges, and only then **Start replay** appears; changing a field takes the
preview away. Times are in your browser's zone, with the UTC time shown beneath. When entries are
gone, **Preview what is left** is the counterpart of `--from-log-start`. See
[Web UI](/walle/operations/web-ui/).

**Audit.** The records name who, what and how many keys, never a key. A start from the command line
or the web UI leaves two: the preview (`dry_run`) and the start. A time, table, target or pipeline that is not valid is
stored as `<invalid>`, so that a key typed into the wrong option does not end up in the log. One
case is not caught: a bare value with exactly one dot in it can pass for a table name.

## Watching replays

- [`walle.replay.*`](/walle/operations/monitoring/#replay-metrics) counts changes, running and
  finished replays. Alert on `walle.replay.finished` with `state="failed"`.
- `walle.log.replay.held.*` is what replays alone keep in the log.
- The pipeline's own delivery metrics do not include replays.
- `walle log status` lists each open replay with what it keeps.

See also [Known limitations](/walle/limitations/#replays).
