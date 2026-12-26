---
title: Redis Streams
description: Append one Redis Streams entry per change with XADD, to Redis, Valkey or a Cluster, with at-least-once or at-most-once delivery and optional WAITAOF durability.
sidebar:
  order: 7
---

`kind: redis` appends one entry per change to a [Redis Stream](https://redis.io/docs/latest/develop/data-types/streams/)
with `XADD` (the binary's default `redis` feature, built on `redis-rs`). Every option, with its
values and default, is in the configuration reference under
[Sink `redis`](/walle/reference/configuration/#sink-redis). It works with Redis 7.2 and later,
Redis 8 and Valkey, standalone or Cluster.

```yaml
pipelines:
  - id: orders-to-redis
    source: main
    sink:
      kind: redis
      delivery: at_least_once
      config:
        url: "redis://redis:6379"
        stream: "cdc.{source}.{namespace}.{table}"
        max_len: 1000000
```

walle never creates, alters or deletes a key beyond the entries it appends. The first `XADD`
creates a stream. The only trimming is `MAXLEN ~` when you set `max_len`. `delivery` is
`at_least_once` (default) or `at_most_once`; `exactly_once` is refused at startup (see
[Delivery modes](#delivery-modes)).

## Config

- `url` is a `redis://` or `rediss://` URL, or a list of them (Cluster seeds). A user, a password
  and a `/db` in the URL work, but `auth` is preferred. The only query parameter allowed is
  `protocol`; any other, and any `#fragment`, stops walle at startup (a misspelled parameter would
  otherwise be ignored silently, and `#insecure` would switch certificate checks off). A `/db`
  that is not a number stops walle at startup too. Credentials in a URL are masked in logs and
  errors.
- `cluster: true` makes the `url` items Cluster seeds, and `/db` is refused. Several URLs without
  `cluster: true` are refused.
- `auth` is `{ username, password }`: the ACL user (default `default`) and a password, normally
  `${REDIS_PASSWORD}`. Not together with credentials in the URL. The password never appears in
  logs, errors or `Debug`.
- `tls` requires `rediss://`: `cert_file` and `key_file` go together (mutual TLS). `ca_file`
  **replaces** the system root store, rather than adding to it (redis-rs cannot merge them): with
  a private CA, the server certificate must be signed by it. A missing TLS file is retried like an
  unreachable server; a file with no usable PEM stops walle at startup.
- `stream` is a key template, see [Streams and keys](#streams-and-keys).
- `max_len` adds `MAXLEN ~ n` to every `XADD`. See [Memory and trimming](#memory-and-trimming).
- `max_pipeline` (default 1000) is the number of `XADD`s in one pipeline round trip.
  `response_timeout_ms` (10 s) bounds the wait for a pipeline's replies; `connect_timeout_ms`
  (5 s) bounds a connection attempt.
- `wait_aof` is [off by default](#durability).
- The connection is made at the first delivery, not at startup: an unreachable server is a
  retryable failure, parked and retried under `on_failure`.
- Every block rejects unknown fields.

## Streams and keys

`stream` is a template with the placeholders `{source}`, `{namespace}`, `{schema}` (an alias of
`{namespace}`), `{table}` and `{key}`; `{{` and `}}` are literal braces. An unknown placeholder or
an unbalanced brace stops walle at startup. Unlike an SQS queue or an SNS topic, a Redis key is
binary-safe, so any table name is valid. A rendered key must be 1 to 1024 bytes; otherwise that
change is Fatal (dead-letter queue).

- `{key}` is 26 lowercase base32 characters, the first 16 bytes of the `blake3` of the change's
  group key (the same token NATS uses), so a template such as `cdc.{table}.{key}` spreads a table
  over many streams while each key's changes stay in one stream, in order. Many small streams
  cost memory in Redis and make consumers read more keys.
- A CEL `route.stream` replaces the template for a change (see
  [Filtering and routing](/walle/concepts/routing/#route)). `route.fields` adds fields to the entry.
- A key's changes are in order within one stream as long as the key always goes to the same
  stream. That holds for a template; a route that reads row values can split a key across streams
  (walle warns at startup).
- Under Cluster, every stream is a key, so streams spread over the shards by hash slot. Order is
  per stream, as in Redis.

## Message

Each entry is an `XADD stream * payload <json> walle-idempotency-key … …`. The fields:

- `payload`: the change as payload v1 JSON, byte-identical to the [Kafka](/walle/sinks/kafka/)
  value (see the [webhook payload](/walle/sinks/webhook/#payload)). There is no U+FFFE escape; Redis
  strings are binary.
- The Kafka header set, with the same names and values: `walle-idempotency-key`,
  `walle-schema-version`, `walle-op`, `walle-origin` (plus `walle-backfill-id` for backfill rows),
  `walle-source`, `walle-payload-version: 1`; on a fenced delivery `walle-pipeline`,
  `walle-partition` and `walle-epoch` (and the payload's `offset`); and `traceparent` inside a
  sampled trace.
- The fields of `route.fields`, after those. A name that is empty, `payload`, starts with
  `walle-` or is `traceparent` (any case) is Fatal for that change.

**Replays.** A [replayed](/walle/operations/replay/) entry has no `walle-epoch`. In its place it has
`walle-replay-id`, `walle-replay-epoch` and `walle-replay-of` (the idempotency key the change has in
live delivery), and its `walle-idempotency-key` is the replay's own. The payload has a `replay` field.
A consumer that rejects by epoch must accept an entry without `walle-epoch` and leave its highest
epoch as it is. See [Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages).

The entry id is the server's (`*`). **Consumers dedup on `walle-idempotency-key`**: an `XADD`
repeated after a lost reply is a second entry (there is no idempotent `XADD`).

## Delivery modes

- **`at_least_once`.** A batch goes out in waves: wave _n_ holds the _n_-th change of every key,
  so a key never has two changes in flight, and a key's next change is sent only after its
  previous one was accepted. A wave is cut into pipelines of at most `max_pipeline` `XADD`s, sent
  one at a time, each `XADD` with its own reply and so its own outcome. Before every pipeline the
  sink checks the delivery fence (distributed mode): a worker that lost its lease sends nothing
  more.
  - The sink retries nothing itself. A failed pipeline's changes go back to the worker's parking.
    The redis client's own retries and redirects are off for the same reason: after a lost lease
    nothing may be re-sent behind the fence check. So there is no hidden resend. A duplicate entry
    appears after any redelivery of an entry that was already written: an unknown outcome (a
    lost reply), a short `WAITAOF`, a partial pipeline failure, a lease loss or a restart before
    the commit.
  - A key with _k_ changes in one batch takes _k_ round trips, one per change.
- **`at_most_once`.** The same path without parking: a failed change is tombstoned
  `at_most_once_failed` instead of retried.
- **`exactly_once`** is refused at startup. It would need the batch and an offset key written
  atomically (a Lua script, all keys in one hash slot on Cluster); that is a later design.
  Redis 8.6's idempotent `XADD` is not used either (Valkey does not have it).

## Durability

By default an acknowledged entry is what the server has in memory: a primary crash, or a failover
to a replica that had not copied it, can lose entries the sink counted as delivered. For more:

- **Run with `appendonly yes`.** With AOF on, a restart replays the log (with the default
  `appendfsync everysec`, up to a second of writes can still be lost).
- **Set `wait_aof`.** After each pipeline walle sends `WAITAOF local replicas timeout_ms`.
  `local: true` waits for the primary's own `fsync`, `replicas: n` waits for _n_ replicas'
  `fsync`; `timeout_ms` (default 1000) bounds the wait and must be less than
  `response_timeout_ms`, which is refused at build otherwise. When fewer confirm, the pipeline's changes
  are retryable, and the rest of the batch is not sent: an acknowledged change is persisted as
  configured. The cost is one more round trip per pipeline and, with `appendfsync everysec`, up to
  a second of latency; a retried pipeline can leave duplicate entries (dedup on
  `walle-idempotency-key`).
- It is off by default because `WAITAOF` with `local` fails when AOF is disabled, which is the
  Redis default. `walle check --connect` fails a `wait_aof.local` without AOF.
- Under Cluster, `WAITAOF` runs per hash slot that took writes.

`wait_aof` needs a server that implements `WAITAOF` (Redis 7.2 or later; walle's tests run it on Valkey 9.2).

## Memory and trimming

- **Eviction can silently drop streams.** With `maxmemory-policy` `allkeys-*` or `volatile-*`, a
  server at `maxmemory` evicts keys, a stream included, without an error. Use `noeviction`: a
  full server then answers `OOM` and walle retries. `walle check --connect` warns about an
  evicting policy.
- **Streams grow without a bound by default.** Nothing trims them unless you set `max_len`
  (`MAXLEN ~ n` on every `XADD`: Redis trims in whole macro nodes, so a stream can be somewhat
  longer than `n`). Trimming deletes entries whether or not consumers have read them: a consumer
  group that lags more than `max_len` entries loses data. Choose `max_len` from your slowest
  consumer, or trim from the consumer side (`XTRIM`, or `XDEL` after `XACK`) and leave `max_len`
  unset. That is why walle does not set one for you.

## Cluster

With `cluster: true` walle discovers the topology from the seeds and sends each `XADD` to the
node that owns its stream's slot. redis-rs sends a pipeline to one node and refuses one that spans
slots, so walle sends one pipeline per hash slot, concurrently within a chunk. Only a single-node
cluster owning all slots is part of walle's own tests, and Cluster together with `wait_aof` is
not tested yet.

**Slot migration is noisy.** Cluster client retries are off (see
[Delivery modes](#delivery-modes)), so while a slot moves, `MOVED`, `ASK` and `TRYAGAIN` replies
surface as retryable errors and those changes are redelivered by the worker instead of being
followed inside the client. Expect some retry noise (log lines, `walle.retries`) during a
reshard or a failover, and no loss.

Sentinel is not supported. Point `url` at a Cluster, or at a single endpoint (a managed service's
primary endpoint, a proxy or a virtual IP).

## Errors

| condition                                                                    | class                                                           |
| ---------------------------------------------------------------------------- | --------------------------------------------------------------- |
| stream key empty or over 1024 bytes; reserved route field                    | fatal, that change only                                         |
| `WRONGTYPE`: the key exists and is not a stream                              | fatal, that change only                                         |
| `NOPERM`, `NOAUTH`, `WRONGPASS`, a refused `AUTH`                            | retryable, the rest of the batch is not sent, logged at `error` |
| connection lost, timeout, unparsable or short reply, no connection to a node | retryable, the rest of the batch is not sent, logged at `error` |
| `OOM`, `READONLY`, `LOADING`, `BUSY`, `MASTERDOWN`, `CLUSTERDOWN`            | retryable                                                       |
| `MOVED`, `ASK`, `TRYAGAIN`                                                   | retryable (Cluster slot migration)                              |
| fewer `WAITAOF` acknowledgements than asked                                  | retryable, the rest of the batch is not sent                    |
| any other server error                                                       | retryable                                                       |

Operator-fixable errors (permissions, credentials, persistence) and lost connections are logged at
`error` at most every 10 seconds per sink. After one of those, a reconnect that another delivery
already began can delay a pipeline by up to `connect_timeout_ms`.

## ACL permissions

The user needs `+xadd` on the stream keys. For `walle check --connect` add `+ping`, `+info`,
`+config|get` and `+type`; the check reports what it could not read and does not fail on it. For
`wait_aof`, add `+waitaof`. With `cluster: true` the client discovers the topology with
`CLUSTER SLOTS` (from the redis-rs 1.8.4 source; not tested against an ACL user here), so add
`+cluster|slots`. A non-zero `/db` in the URL (`redis://host/2`) makes the client send `SELECT`,
so add `+select` for that case.

```text
ACL SETUSER walle on >secret ~cdc.* -@all +xadd +ping +info +type +config|get +waitaof +cluster|slots
```

Leave `+waitaof` out without `wait_aof` and `+cluster|slots` without `cluster: true`.

## `walle check --connect`

Reports per Redis pipeline: `connect` (with the server version and mode; Fail when `cluster` and
the server's mode disagree, Warn when a Cluster node is addressed without `cluster: true`),
`eviction` (Warn for an evicting `maxmemory-policy`), `persistence` (whether AOF is on, and Fail
for `wait_aof.local` without AOF) and `stream` (for a static `stream`: Ok when the key is a
stream or absent, Fail when it holds another type). Templated and routed stream keys are not
checked. A user that may not run `CONFIG GET`, `INFO` or `TYPE` gets an "unknown" Ok, not a Fail.
See the [CLI reference](/walle/reference/cli/#walle-check).

## Valkey and Redis

The commands walle uses (`XADD`, `MAXLEN ~`, `WAITAOF`, `TYPE`, ACLs, Cluster) behave the same on
Redis 7.2 and later, Redis 8 and Valkey. walle's own tests and the compose profile `redis` use
`valkey/valkey:9.2.1-alpine` (BSD-3-Clause); the suite was also run once against `redis:8.6-alpine` and passed.
The check shows which one it found (`valkey 9.2.1` or `redis 8.6.0`).
