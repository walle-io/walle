---
title: Kafka
description: Produce one Kafka record per change, with at-least-once, at-most-once or exactly-once delivery.
sidebar:
  order: 3
---

`kind: kafka` produces one Kafka record per change, through librdkafka (the binary's default
`kafka` feature). Every option, with its values and default, is in the configuration reference
under [Sink `kafka`](/walle/reference/configuration/#sink-kafka).

```yaml
pipelines:
  - id: users-to-kafka
    source: main
    sink:
      kind: kafka
      config:
        brokers: "kafka-1:9092,kafka-2:9092"
        topic: "cdc.{source}.{namespace}.{table}"
        security:
          sasl:
            mechanism: scram_sha_512
            username: walle
            password: "${KAFKA_PASSWORD}"
```

`delivery` is `at_least_once` (default), `at_most_once` or `exactly_once` (transactional produce;
consumers must read with `isolation.level=read_committed`, see [Exactly once](#exactly-once)).
Under the first two, outcomes are per change: one failed record does not fail the rest of the
batch.

## Records

- **Value**: the change object (JSON), the same object the stdout sink prints and the
  [webhook sink](/walle/sinks/webhook/#payload) sends as an element of `changes`. A delete is an
  ordinary record with `op: delete`, not a null-value tombstone.
- **Key**: the change's walle group key (unless the route sets `key`): source, namespace, table
  and primary key in walle's canonical, versioned binary encoding. Treat it as opaque bytes.
  Equal walle keys give equal Kafka keys, so every change of a row lands in one Kafka partition.
  The default partitioner `murmur2_random` is the Java client's, so other producers keyed by the
  same bytes pick the same partition. An empty route `key` is a Fatal error for that record, not
  a zero-length key.
- **Headers** on every record:

| header                  | value                                                                                                        |
| ----------------------- | ------------------------------------------------------------------------------------------------------------ |
| `walle-idempotency-key` | 32 lowercase hex characters, the change's `idempotency_key`; identical on every redelivery                   |
| `walle-schema-version`  | the change's `schema_version`, in decimal                                                                    |
| `walle-op`              | the change's `op` (`insert`, `update`, `delete`, `truncate`, `message`, `read`)                              |
| `walle-origin`          | `stream` or `backfill`                                                                                       |
| `walle-backfill-id`     | the backfill's id; only on backfill rows                                                                     |
| `walle-source`          | the source id                                                                                                |
| `walle-payload-version` | `1`; the version of the value's shape                                                                        |
| `walle-pipeline`        | the id of the pipeline delivering                                                                            |
| `walle-partition`       | the log partition the record comes from                                                                      |
| `walle-output-index`    | the output's index within a fan-out; only when above 0 (see [Fan-out](/walle/concepts/transforms/#fan-out))  |
| `walle-epoch`           | the delivering owner's lease epoch; it only rises per partition of the pipeline; absent on a replayed record |
| `traceparent`           | W3C trace context; only when the delivery is traced                                                          |

The value has an `offset` field: the change's position in the log of its partition (see the
[webhook payload](/walle/sinks/webhook/#payload)). `exactly_once` records have the same headers
and `offset` as `at_least_once` records. A change that a pipeline
[enriches](/walle/concepts/enrichment/) has an `enriched` field (enrichment name to row).

**Stale records after a takeover.** Under `at_least_once` in distributed mode, walle checks the
partition's lease before it produces each record. Once a worker has lost its lease, it hands
librdkafka nothing more. Records already in librdkafka's buffers before the loss can still be
flushed after the worker resumes, after the new owner has produced newer records of the same keys.
Such a record is a duplicate, never a loss. Consumers that need exact per-key order keep the
highest `walle-epoch` per (`walle-pipeline`, `walle-partition`) and ignore a record with a lower
one, or apply a change only if its `(offset, output_index)` is greater than the last one applied
for its (`walle-pipeline`, source, namespace, table, key), compared lexicographically, an absent
`output_index` being 0. See
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries).
`exactly_once` is not affected.

**Replays.** A [replayed](/walle/operations/replay/) record has no `walle-epoch`. In its place it has
`walle-replay-id`, `walle-replay-epoch` and `walle-replay-of` (the idempotency key the change has in
live delivery), and its `walle-idempotency-key` is the replay's own. The payload has a `replay` field.
A consumer that rejects by epoch must accept a record without `walle-epoch` and leave its highest
epoch as it is. See [Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages).

A pipeline's `route` can replace the topic per record and add headers (see
[Filtering and routing](/walle/concepts/routing/#route)); the `key` route field sets the record
key (see [Re-keying](/walle/concepts/transforms/#re-keying)).

## Topics

`topic` is a template. `{source}`, `{namespace}` and `{table}` are replaced by the change's
source id, schema and table; `{{` and `}}` are literal braces. A template without placeholders is
one static topic. An unknown placeholder or an unbalanced brace stops walle at startup.

A topic name must be 1 to 249 characters from `[A-Za-z0-9._-]`, and not `.` or `..` (Kafka's
rule). A static topic that breaks the rule stops walle at startup. A change whose rendered topic
breaks it (say, a table name with a space) fails as fatal: it goes to the dead-letter queue with
an error naming the topic, and other changes keep flowing. walle does not create topics: the
cluster's `auto.create.topics.enable` or the operator does. Until a topic exists, its changes fail
as retryable and are parked.

## Config

The fields map to librdkafka properties:

| field                | librdkafka property                                                                                                                                                                                   |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `brokers`            | `bootstrap.servers`                                                                                                                                                                                   |
| `client_id`          | `client.id`                                                                                                                                                                                           |
| `acks`               | `acks` (`all` / `1`), `enable.idempotence`                                                                                                                                                            |
| `compression`        | `compression.codec`                                                                                                                                                                                   |
| `compression_level`  | `compression.level`                                                                                                                                                                                   |
| `linger_ms`          | `linger.ms`                                                                                                                                                                                           |
| `batch_size`         | `batch.size`                                                                                                                                                                                          |
| `batch_num_messages` | `batch.num.messages`                                                                                                                                                                                  |
| `message_timeout_ms` | `message.timeout.ms`                                                                                                                                                                                  |
| `request_timeout_ms` | `request.timeout.ms`                                                                                                                                                                                  |
| `message_max_bytes`  | `message.max.bytes`                                                                                                                                                                                   |
| `max_in_flight`      | `max.in.flight.requests.per.connection`                                                                                                                                                               |
| `queue_max_messages` | `queue.buffering.max.messages`                                                                                                                                                                        |
| `queue_max_kbytes`   | `queue.buffering.max.kbytes`                                                                                                                                                                          |
| `partitioner`        | `partitioner`                                                                                                                                                                                         |
| `security.protocol`  | `security.protocol`                                                                                                                                                                                   |
| `security.sasl`      | `sasl.mechanism`, `sasl.username`, `sasl.password`                                                                                                                                                    |
| `security.tls`       | `ssl.ca.location` (`probe`, the system's CA store, without `ca_file`), `ssl.certificate.location`, `ssl.key.location`, `ssl.key.password`, `ssl.endpoint.identification.algorithm` (`https` / `none`) |
| `transactions`       | `transactional.id`, `transaction.timeout.ms`                                                                                                                                                          |
| `properties`         | as given, applied last                                                                                                                                                                                |

- `acks: all` turns on the idempotent producer: retries inside librdkafka neither duplicate nor
  reorder records of a partition. `acks: leader` turns it off and sends one request at a time per
  connection, so retries cannot reorder a partition either; a leader failover can lose
  acknowledged records. There is no `acks: none`: use `delivery: at_most_once` for that trade.
- `compression_level` is not allowed with `compression: none` or `snappy`.
- `message_timeout_ms` is how long a record may wait for the cluster before it fails (retryable):
  then walle parks it and retries it under `on_failure`. librdkafka's own default of 5 minutes
  would hold a partition that long in an outage.
- Without an explicit `security.protocol`, it is `sasl_ssl` whenever `sasl` is set (with or
  without `tls`), `ssl` when only `tls` is set, and `plaintext` otherwise. `security.sasl` with
  protocol `plaintext` or `ssl`, `security.tls` with `plaintext` or `sasl_plaintext`, and a
  `sasl_*` protocol without `security.sasl` are rejected. `cert_file` and `key_file` go together.
- `properties` cannot set what walle owns: a key that a typed field sets (listed above, plus the
  aliases `metadata.broker.list`, `queue.buffering.max.ms`, `delivery.timeout.ms`,
  `max.in.flight`, `compression.type`, `request.required.acks`), `transactional.id`,
  `transaction.timeout.ms`, `isolation.level`, `queuing.strategy` (`lifo` would reorder a key's
  records), any `sasl.*` key, any `ssl.*` key when `security.tls` is set, and any other key walle
  sets for this config (such as `ssl.ca.location` and `ssl.endpoint.identification.algorithm` with
  protocol `ssl` and no `tls` block). Each of these is also owned in its `topic.` form
  (`topic.partitioner`, `topic.acks`), which librdkafka applies to the topic config as the bare
  key. Such a key is rejected with `property "<key>" is set by walle; use the typed field <field>`;
  for a key no typed field sets (`transactional.id`, `isolation.level`, `queuing.strategy`) the
  message ends `; it cannot be overridden` instead.
- Put secrets in the environment: `password: "${KAFKA_PASSWORD}"`. `password` and `key_password`
  never appear in logs or errors.
- Config errors name the field and stop walle at startup, before it connects to anything.
- librdkafka's logs go to walle's log under the target `walle_sink_kafka::librdkafka`.

## Ordering and failures

This section describes `at_least_once` and `at_most_once`; for `exactly_once` see
[Exactly once](#exactly-once).

Within one sink call, walle hands the changes to the producer in log order and waits for all of
their delivery reports. Records of one key share a partition.

- **One key's changes are sent one at a time.** A key's next change of a call is handed to the
  producer only after the previous one was acknowledged; different keys are pipelined. The
  reason: a record that waits in the producer past `message_timeout_ms` (a broker outage) fails,
  while the records queued behind it are still written once the broker is back, which would put a
  later change of the key in Kafka ahead of the failed one. The cost: a key with _k_ changes in
  one call takes _k_ round trips, each up to `linger_ms` plus the broker's acknowledgement (500
  changes of one key took about 3.8 s with the default `linger_ms: 5` and 0.2 s with
  `linger_ms: 0` against a local broker). Lower `linger_ms` if a few keys change very often.
- A failed change stops its key: the key's later changes in the call are reported failed
  (retryable) and not sent. So a key's changes are parked and redelivered in order, starting from
  the first failed one.

- Errors that cannot succeed on retry are fatal and go straight to the dead-letter queue: record
  too large (`message_max_bytes`), invalid topic, topic or cluster authorization failed, policy
  violation and other invalid-record errors. Everything else (timeouts, brokers down, unknown
  topic or partition, not enough replicas, a full local queue) is retryable.
- Keep `message_max_bytes` at or below the topic's (or broker's) `max.message.bytes`. Otherwise
  the broker rejects a whole produce batch as too large, librdkafka fails every record in it, and
  the other changes in that batch, of other keys too, are dead-parked with it. They can be
  redriven with `walle dlq retry`. A record over `message_max_bytes` is rejected by the client
  alone and never takes other changes with it.
- If the producer reaches a fatal state, walle reports that call's changes retryable and builds a
  new producer before the next call.
- **Duplicates.** Delivery is at-least-once: a record whose acknowledgement was lost (a timeout
  after it was sent) is sent again, and consumers should drop duplicates by
  `walle-idempotency-key`. A redelivery repeats a key's changes from the failed one on, in order;
  a later change of a key never reaches Kafka before an earlier one that failed. The last record
  of each key is the source's current state.
- To avoid duplicates altogether use `delivery: exactly_once`.

Not supported yet: AWS MSK IAM and GSSAPI (Kerberos) authentication, null-value tombstones for log
compaction (`op: delete` records carry the key and the old row instead), other value formats (no
Avro, Protobuf or schema registry) and key formats (such as hex), and Kafka client statistics as
metrics (walle's delivery metrics cover the sink's latency and outcomes).

## Exactly once

With `delivery: exactly_once` every change reaches Kafka in a transaction, and the pipeline's
progress is committed in the same transaction. The model is described under
[Exactly once](/walle/concepts/exactly-once/); this section has the Kafka specifics.

**Consumers must read with `isolation.level=read_committed`.** Kafka's default,
`read_uncommitted`, also shows the records of aborted transactions, which look like duplicates.
A `read_committed` consumer sees each change at most once, in log order per key.

### What it guarantees

Per walle partition, walle keeps the sink's offset _K_ (the next log offset the sink has
committed), a transaction sequence _S_, and its own committed offset _W_, with `W <= K`:

1. walle opens a transactional producer for the partition. Its `transactional.id` fences any
   older producer of the same partition, and the transactions it left open are aborted.
2. It asks the sink for _K_ and _S_, read from the `walle-offsets` topic (the consumer group
   `{group_prefix}{pipeline}-{partition}`, metadata `walle:2:<seq>:<epoch>`, where _epoch_
   identifies the walle worker that wrote it), and reconciles with _W_. It then commits _W_
   (even when unchanged), which fences any older walle worker of the pipeline in walle's own log.
3. It begins a transaction, produces the batch, and sends _K_ := the batch's end and _S_ + 1 to
   the offsets topic as the transaction's consumer offsets.
4. It commits the transaction. Records and offsets become visible together, or not at all.
5. Only then does walle commit _W_ := _K_ in its own log. A crash between 4 and 5 is repaired at
   the next start by `W := K`.

Records are the same as under `at_least_once` (see [Records](#records)), with the same
`walle-idempotency-key` header.

### The `transactions` block

The block sits inside `sink.config` and is allowed only with `delivery: exactly_once`; its fields
and defaults are in the reference under
[`transactions`](/walle/reference/configuration/#pipelinessinkconfigtransactions):
`transactional.id` is `{transactional_id_prefix}{pipeline}-{partition}`, the offsets' consumer
group is `{group_prefix}{pipeline}-{partition}` on `offsets_topic` (default `walle-offsets`),
which walle creates at start when it is missing (one partition, the broker's default replication)
unless `create_offsets_topic` is `false`, and `timeout_ms` is `transaction.timeout.ms`.

Rules, all checked at startup: `acks: leader` is rejected (transactions need `acks: all`);
`message_timeout_ms` must not exceed `transactions.timeout_ms`; a `transactions` block with
`at_least_once` or `at_most_once` is rejected; `transaction.timeout.ms`, `isolation.level` and
`transactional.id` cannot be set in `properties`.

`transactional_id_prefix` and `group_prefix` must be unique per deployment among deployments that
share a Kafka cluster. Two walle deployments with the same prefixes and a pipeline of the same id
would fence each other's producers and share offsets.

A replay uses `{pipeline}~{replay id}` in place of `{pipeline}` in both names, for example
`walle-orders~rp-7-4f2a9c1e-0`. With ACLs, grant the transactional id and the group as prefixes
(`walle-orders`), not as literal names, or the replay fails when it opens the sink. Its groups stay
until the broker expires them.

### Cost and outages

**Cost.** One transactional producer, with its own connections to the brokers, per walle
partition per `exactly_once` pipeline. Each transaction carries one batch, so throughput depends
on batch size more than at_least_once does.

**Sink outages block the partition.** Under `exactly_once` a failed transaction is never parked
per key: the partition stops and retries until the sink answers, so changes behind it wait.
`on_failure.retry.max_attempts` does not apply. Only rejected changes (too large, invalid topic,
authorization) go to the [dead-letter queue](/walle/concepts/dlq/); `exhausted` decides what a
rejected change means for its key, as under `at_least_once`. Changes parked for those reasons are
redelivered in exactly-once transactions too.

**Metrics.** `walle.transactions` counts transactions.

**After an outage.** walle's transactional producers set `metadata.recovery.strategy=none`
(overriding any value in `properties`): librdkafka 2.16's default, `rebootstrap`, can make
`send_offsets_to_transaction` block past its timeout after every broker was down. walle also
watches each transactional call and, if one blocks past its timeout, reports the transaction's
outcome as unknown. The worker then reopens the session with a fresh producer (which
re-bootstraps), asks the sink what committed, and carries on.

A newer producer with the same `transactional.id` fences the older one: the older worker stops
with `partition N: fenced by a newer sink session`. If the sink session cannot be opened with a
fatal error, the worker stops with `partition N: opening the sink failed`; that includes a
principal not authorized to use the `transactional.id` (the message names it and the ACL to
grant: WRITE and DESCRIBE on that transactional id). An authorization failure in the middle of a
transaction reports the transaction's outcome unknown; the reopen then fails the same way.

### Sink and walle disagree (`SinkDiverged`)

walle stops the worker with a non-zero exit and `partition N: sink and walle disagree: ...` when
the sink's state and walle's cannot both be right. It never resolves this silently. Stop every
walle instance of the pipeline before changing anything below. walle's own state lives in its
system DB (schema `walle`): its committed offset _W_ per partition in `walle.consumer_offsets`
(`grp` is the pipeline id), the pending parked-change redelivery per partition, if any, in
`walle.parked_redelivery`.

```sql
-- W of each partition of pipeline p1
SELECT partition, next_offset FROM walle.consumer_offsets WHERE grp = 'p1' ORDER BY partition;
-- the pending redelivery of each partition: the sink transaction seq that carries the
-- walle.parked ids, and the worker epoch that wrote it
SELECT partition, seq, epoch, ids FROM walle.parked_redelivery WHERE pipeline = 'p1';
```

The sink's state is the group `{group_prefix}{pipeline}-{partition}` on the offsets topic: its
offset is _K_, and its commit metadata `walle:2:<seq>:<epoch>` (or `walle:1:<seq>`, from before
epochs were recorded) holds _S_.

#### "walle is ahead of the sink"

_`the sink has offset {K}, walle has committed {W}: walle is ahead of the sink (a reset consumer
group, another cluster, or deleted offsets); resolve it before restarting`._ At start _K_ is below
_W_: the changes between them were acknowledged to the source but may not be in the sink. Decide
which side is right:

- _walle is wrong_ (it was reset or restored from an old backup): set walle's committed offset
  for that partition back to _K_. The pipeline then continues from the sink's offset, with no
  duplicates. walle refuses to move its offset back itself (`walle dlq` handles parked changes,
  not offsets), so do it in the system DB:

  ```sql
  UPDATE walle.consumer_offsets SET next_offset = 1042   -- K, from the sink's group
   WHERE grp = 'p1' AND partition = 3;
  ```

- _the sink is wrong_ (the offsets topic or its group was deleted, or points at another
  cluster): delete the group. With no offsets, walle starts at _W_ with _S_ = 0. Two risks:
  any change between the real sink position and _W_ that is not in the topic is not sent again
  (a loss), and because _S_ restarts at 0, a parked-change redelivery that had already committed
  in Kafka but whose pending record walle still holds is judged not committed and sent again (a
  duplicate). Alternatively, commit the group's offset to _W_ yourself, with the commit
  metadata set to exactly `walle:1:<seq>`: walle accepts only its own metadata, so tools that
  write empty metadata (such as `kafka-consumer-groups --reset-offsets`) are rejected with an
  error naming the group ("offsets walle did not write"), and then deleting the group is the only
  way. Pick _seq_ against the partition's pending redelivery record, if it has one (record seq
  _r_): `seq = r` treats that redelivery as committed (it is not sent again; a loss if it did not
  commit); any other `seq` treats it as not committed (it is sent again; a duplicate if it did
  commit). With no pending record any `seq` works; the next transaction uses `seq + 1`.

Check the topic first (read it with `read_committed` and compare) before picking.

#### "the sink's position belongs to another log"

_`the sink has committed offset {K} but walle's log ends at {end} (walle has committed {W}): the
sink's position belongs to another log (a new or restored system DB) …`._ At start _K_ is past the
end of walle's log, so the group's offset was stored against another log: a new system DB or one
restored from a backup. walle refuses before it delivers or commits anything. Change
`transactions.group_prefix` and `transactions.transactional_id_prefix`, then start again. See
[A sink offset ahead of the log](/walle/deployment/single-container/#a-sink-offset-ahead-of-the-log).

#### "a parked redelivery is pending"

_`a parked redelivery with seq {r} is pending but the sink is at seq {S}`._ The partition's
pending redelivery record was written by the same worker as the sink's last commit, yet the sink
is past it. walle's own transactions never do that (it settles the record before any further
transaction), so one side was changed by hand or restored. Look for the record's changes in the
topic (`walle dlq list --pipeline p1 --partition N --json` shows them, by the ids of the record),
then settle the record yourself:

```sql
-- not delivered: drop the record only; its changes stay parked and are sent again
DELETE FROM walle.parked_redelivery WHERE pipeline = 'p1' AND partition = 3;
-- delivered: also delete its changes (no tombstone, as walle does when the redelivery commits)
DELETE FROM walle.parked
 WHERE pipeline = 'p1' AND partition = 3 AND id = ANY ('{17,18}');   -- the record's ids
```

#### "after an unknown commit outcome"

_`after an unknown commit outcome the sink reports {...}; expected offset {K} seq {S} or offset
{K'} seq {S + 1}`._ A transaction's outcome was unknown (a timeout, a lost connection), and the
sink reopened with neither the state before the transaction nor the state after it: something
else committed to the partition's group meanwhile, typically another walle deployment with the
same `group_prefix` and pipeline id, or a tool. Nothing was re-sent or assumed. Find and stop the
other writer (give each deployment its own prefixes), then restart: walle reconciles with what
the sink then reports as at any start, and stops with the first message above if the sink is
now behind walle.

### Offsets retention fallback

When the sink has no offsets for a partition, walle starts at _W_ and logs a warning. That happens
when the group has been idle longer than the broker's `offsets.retention.minutes` (7 days by
default), or when the offsets topic is new or on another cluster. Changes in the one window
between a Kafka commit and walle's commit (the crash case in step 5, when the offsets are also
gone) can then be sent again, and so can a parked-change redelivery that committed just before
(the sequence restarts at 0): this fallback and the deleted-group case above are the cases where
a `read_committed` consumer can see a duplicate. Raise the
broker's `offsets.retention.minutes`, or keep pipelines from sitting idle that long.

**Switching an existing pipeline to `exactly_once`.** The sink has no offsets, so it takes the
fallback above: it starts at walle's committed offset _W_. There are no duplicates, because _W_
is exact when nothing was in flight.

### Overlapping instances of one pipeline

Run at most one walle instance per pipeline at a time: deploy with stop-before-start (on
Kubernetes, a Deployment with `strategy: Recreate` or `maxSurge: 0`, or a StatefulSet). Overlap is
safe for the log path: the newer instance fences the older one at the sink, and its start fences
it in walle's log. A parked-change redelivery record the fenced instance leaves behind is told
apart by the instance's epoch and abandoned (its changes stay parked and are delivered once). An
instance whose transaction outcome is unknown, and whose reopen finds a commit written by another
instance, stops with `partition N: fenced by a newer sink session: after an unknown commit
outcome ... another worker owns the partition` and drops its own redelivery record; its changes
stay parked. Its reopen may in turn fence the newer instance, which then stops too: restart one
instance. Parking-store writes are fenced too: every park and every redelivery record checks, in
the same transaction, that no newer instance has claimed the partition. An older instance that
stalls after its lease check and before such a write has that write refused once the newer
instance has claimed the partition, which it does before it delivers anything; a write that lands
before the claim is one the newer instance then sees and delivers once.

This is about `exactly_once` and the parking store. The stale `at_least_once` delivery of a worker
that froze and then resumed after a takeover is a different case, described under
[Records](#records).
