---
title: NATS
description: Publish one JetStream message per change, with at-least-once, at-most-once or exactly-once delivery.
sidebar:
  order: 4
---

`kind: nats` publishes one JetStream message per change (the binary's default `nats` feature,
built on `async-nats`). Every option, with its values and default, is in the configuration
reference under [Sink `nats`](/walle/reference/configuration/#sink-nats).

```yaml
pipelines:
  - id: orders-to-nats
    source: main
    sink:
      kind: nats
      delivery: at_least_once
      config:
        servers: "nats://nats-1:4222,nats://nats-2:4222"
        subject: "cdc.{source}.{schema}.{table}"
        stream: CDC
        auth: { token: "${NATS_TOKEN}" }
```

walle never creates, alters or purges a stream: create one that binds the subjects first (see
[Streams](#streams)). `delivery` is `at_least_once` (default), `at_most_once` or `exactly_once`.

## Config

- `servers` take `nats://`, `tls://` or bare `host:port`; there are no `ws://` or `wss://`
  servers.
- `stream`, when set, is the expected stream: it is sent as `Nats-Expected-Stream` on every
  non-atomic publish. Under `exactly_once`, the stream that binds the marker subject must be this
  one.
- `auth` is exactly one of `{ user, password }`, `{ token }`, `{ nkey_seed }` or
  `{ credentials_file }`. `password`, `token` and `nkey_seed` never appear in logs, errors or
  `Debug`; use `${ENV}`.
- A `tls` block's presence requires TLS; `cert_file` and `key_file` go together (mutual TLS).
- `transactions` (`offsets_prefix`, default `walle.offsets`, and `timeout_ms`, default `5000`) is
  allowed only with `delivery: exactly_once`. `timeout_ms` is 1-9000 and bounds one whole atomic
  batch (it stays under the server's 10 s abandon timer).
- Every block rejects unknown fields. Config errors name the field and stop walle at startup,
  before it connects.
- Credentials inside a server URL work (`nats://user:pass@host`) and are masked in logs and
  errors, but prefer `auth`.
- The connection is made at the first delivery, not at startup: an unreachable server is a
  retryable failure, parked and retried under `on_failure`, not a startup error.

## Subjects and keys

`subject` is a template with the placeholders `{source}`, `{namespace}`, `{schema}` (an alias of
`{namespace}`), `{table}` and `{key}`; `{{` and `}}` are literal braces. A placeholder must fill a
whole dot-separated token (`cdc.{table}` is valid, `cdc.t_{table}` is not). An unknown
placeholder, an unbalanced brace or a static subject that breaks NATS's rules stops walle at
startup.

- `{key}` is 26 lowercase base32 characters (RFC 4648 alphabet, no padding): the first 16 bytes
  of `blake3` of the change's group key. It is fixed-length and subject-safe, and equal walle keys
  give equal tokens, so a stream can spread a template over partitions and keep per-key order. A
  stream-side subject transform does it. For `cdc.{source}.{schema}.{table}.{key}`, the key is the
  fourth wildcard token, so the stream config
  `"subject_transform": { "src": "cdc.*.*.*.*", "dest": "cdc.{{wildcard(1)}}.{{wildcard(2)}}.{{wildcard(3)}}.{{partition(16,4)}}" }`
  stores each key under one of 16 subjects (`{{partition(16, 4)}}` is the partition of the fourth
  wildcard). The stream applies it, not walle; walle only chooses the template.
- A rendered `{source}`, `{namespace}` or `{table}` value that is empty, or contains `.`, `*`,
  `>`, whitespace or a control character, fails that change as fatal (it goes to the dead-letter
  queue with the subject and value named). There is no escaping; a CEL `route.subject` can encode
  such names on purpose (see [Filtering and routing](/walle/concepts/routing/#route)).
- A rendered subject, and a `route.subject`, must have non-empty tokens, no whitespace, control
  characters, `*` or `>`, not start with `$`, be at most 1024 bytes, and under `exactly_once` not
  lie under the offsets prefix. A failure is fatal for that change only.
- A change keeps its place among the changes of its subject as long as all of a key's changes go to
  one subject. That always holds for the template; a CEL route that reads row values can split a
  key across subjects (walle warns at startup).

## Message

The payload is the change as payload v1 JSON, byte-identical to the [Kafka](/walle/sinks/kafka/)
value (see the [webhook payload](/walle/sinks/webhook/#payload) for its fields). The headers are
the Kafka sink's, with the same names and values: `walle-idempotency-key`, `walle-schema-version`,
`walle-op`, `walle-origin` (plus `walle-backfill-id` for backfill rows), `walle-source`,
`walle-payload-version: 1`, `walle-pipeline` (the id of the pipeline delivering),
`walle-partition` (the log partition the change comes from), `walle-epoch` (the delivering owner's
lease epoch; it only rises per partition of the pipeline), and `traceparent`
inside a sampled trace. The payload has an `offset` field, the change's position in the log of its
partition. `exactly_once` messages carry the same headers and `offset`. A change that a pipeline
[enriches](/walle/concepts/enrichment/) has an `enriched` field (enrichment name to row). Outside atomic batches the
sink adds `Nats-Msg-Id` (the same 32 hex characters as `walle-idempotency-key`) and, when `stream`
is set, `Nats-Expected-Stream`. There is no `content-type` header.

**Stale messages after a takeover.** Under `at_least_once` in distributed mode, walle checks the
partition's lease before it publishes each message. Messages already in async-nats's buffers
before the loss, or resent by async-nats after a reconnect, can still be stored after the new owner has stored
newer messages of the same keys. Such a message is a duplicate, never a loss. Consumers that need
exact per-key order keep the highest `walle-epoch` per (`walle-pipeline`, `walle-partition`) and
ignore a message with a lower one, or apply a change only if its `(offset, output_index)` is
greater than the last one applied for its (`walle-pipeline`, source, namespace, table, key),
compared lexicographically, an absent `output_index` being 0. See
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries).
`exactly_once` is not affected: the marker fences the old session.

**Replays.** A [replayed](/walle/operations/replay/) message has no `walle-epoch`. In its place it has
`walle-replay-id`, `walle-replay-epoch` and `walle-replay-of` (the idempotency key the change has in
live delivery), and its `walle-idempotency-key` is the replay's own. The payload has a `replay` field.
A consumer that rejects by epoch must accept a message without `walle-epoch` and leave its highest
epoch as it is. See [Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages).

`route.headers` names must be visible ASCII without `:`, and must not start with `walle-` or
`nats-` (any case) nor be `traceparent`: `Nats-*` headers change JetStream semantics. A value must
not contain CR or LF. A violation is fatal for that change.

Before publishing, the sink checks payload plus headers against the server's `max_payload`; a
larger change is fatal. Under `exactly_once` it also checks the stream's `max_msg_size`, headers
over 64 KiB, and reserves 98 bytes per message for the batch headers the sink adds, so a change
that fits the limit only without them is rejected alone instead of failing its batch.

## Delivery modes

- **`at_least_once`.** Every change is a JetStream publish with `Nats-Msg-Id`; at most
  `max_in_flight` acks are outstanding, and every ack is awaited, so each change has its own
  outcome (a failed one is parked per key, as with every sink). A change acked `Ok` is in the
  stream, in per-key order within its subject. It is stored twice only when it is published again
  after `duplicate_window` has passed since the first copy was stored. It is published again when
  an ack is lost and the change is retried from parking, when the worker restarts between the ack
  and walle's commit, or when a later change of a failed key, which NATS did store, is redelivered
  behind its key's head. So no duplicate is stored while redelivery happens inside the window.
  Set the stream's `duplicate_window` to at least 10 minutes (it costs one entry per message in
  the window); it must exceed the restart time plus the longest retry backoff
  (`on_failure.retry.max`, plus the ack timeout). Past the window a change is delivered again,
  as with Kafka `at_least_once`. A `duplicate: true` ack counts as delivered and is counted in
  `walle.nats.duplicates`.
  - **One key's changes are sent one at a time.** A key's next change of a batch is published only
    after the previous one was acked; different keys are pipelined. The reason: after a reconnect
    the client resends publishes that were queued while the lost write buffer is gone, and with
    `Nats-Msg-Id` dedup that would leave a key's stored final state stale. The cost: a key with
    _k_ changes in one batch takes _k_ round trips (500 changes of one key took 160-400 ms against
    a local server). A failed or timed-out change stops its key; the key's later changes in the
    batch are reported retryable and not sent.
- **`at_most_once`.** The same publish path: acks are awaited, so a failed change is tombstoned
  `at_most_once_failed` instead of lost silently. There is no retry and no parking. The residual:
  a publish whose ack timed out may still be sent by the client after a reconnect and then land
  behind a later change of its key. A fire-and-forget core-NATS publish is not offered.
- **`exactly_once`.** Each change of the log is stored exactly once, independent of
  `duplicate_window`. See [Exactly once on NATS](#exactly-once-on-nats) and the
  [concept page](/walle/concepts/exactly-once/).

## Exactly once on NATS

Each `write` is one JetStream atomic batch: the data messages in log order, then an offset marker
last, committed together (all stored, or none). The marker is the partition's position; the worker
reads it back at open, and resolves an unknown outcome by reopening and comparing it.

Requirements. walle refuses to start the pipeline when any of them fails, and
`walle check --connect` reports the same:

- server 2.12.1 or newer (a pre-release of 2.12.1 counts as older);
- a stream with `allow_atomic` and without `persist_mode: async`;
- one stream that binds both the template's subject pattern and `walle.offsets.<pipeline>.*` (the
  `offsets_prefix` can change the first part; the pipeline id must be a single subject token), and
  is `stream` when that is set.

```bash
nats stream add CDC --defaults --subjects 'cdc.>' --subjects 'walle.offsets.>' --allow-batch --dupe-window 10m
```

`--allow-batch` is the CLI flag for the stream setting `allow_atomic`.

The marker subject is `{offsets_prefix}.{pipeline}.{partition}`. Its payload is JSON,
`{"v":1,"kind":"commit","next":K,"seq":S,"epoch":E}`, where `kind` is `commit` (a write) or
`fence` (written at open, copying the last commit; `next`, `seq` and `epoch` are omitted when
there is none). **Consumers must filter out `walle.offsets.>`**, for example with a consumer
`filter_subject` of `cdc.>`. Data messages carry no `Nats-Msg-Id` (a duplicate id would reject the
whole batch); `walle-idempotency-key` is still there for consumers.

A newer session fences an older one: its commit fails with 10071 and nothing of its batch is
stored. Atomic batches are limited to 1000 messages, one of which is the marker; the worker's
batch size stays below that.

A replay keeps its markers under `{pipeline}~{replay id}` in place of `{pipeline}`, for example
`walle.offsets.orders~rp-7-4f2a9c1e.0`. The stream must bind those too, so bind `walle.offsets.>` rather
than one pipeline's subjects, and let the user publish to them. A replayed change is stored even
within the stream's duplicate window of its live delivery. The replay's markers stay after it ends.

Residual: if stream limits (`max_age`, `max_msgs`, `max_bytes` with `discard: old`) or a purge
remove a partition's last marker, the next open reports no commit and the worker starts at its own
committed offset with a warning. The writes between the last NATS commit and walle's commit (at
most one batch) can then be stored twice, the same fallback as Kafka's offsets retention. Every
write refreshes the marker, so only a partition idle for longer than `max_age` is exposed.

A marker whose `next` is past the end of walle's log was stored against another log (a new
system DB or one restored from a backup): the partition refuses to start with `the sink has
committed offset {K} but walle's log ends at {end} …` before it sends anything. Change
`transactions.offsets_prefix`, then start again. See
[A sink offset ahead of the log](/walle/deployment/single-container/#a-sink-offset-ahead-of-the-log).

## Streams

- Each sink logs one line per subject pattern on first use (the template with each placeholder
  replaced by `*`): INFO when a stream binds it, with its settings, WARN when none does. This never
  stops startup, because a stream may be created later; publishes fail as retryable until one
  exists. A pattern decided only by `route.subject` is not checked.
- Stream limits matter: `discard: new` with a full stream fails changes as retryable (the
  analogue of `discard: block`).

## Errors

| condition                                                                                  | class                                                                                                                                                                 |
| ------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| payload over `max_payload`, stream `max_msg_size` (10054) or header limit (10097) exceeded | fatal                                                                                                                                                                 |
| invalid subject or header; `route.subject` under the offsets prefix                        | fatal, that change only                                                                                                                                               |
| `Nats-Expected-Stream` mismatch (10060): another stream binds the subject                  | fatal                                                                                                                                                                 |
| no stream binds the subject (503 no responders)                                            | retryable                                                                                                                                                             |
| stream full with `discard: new` (10077)                                                    | retryable                                                                                                                                                             |
| ack timeout, connection lost, JetStream not enabled, storage error, too many batches       | retryable                                                                                                                                                             |
| connect or auth failure, publish permission violation                                      | retryable (whole batch), logged at `error`; an unreadable credentials file is retried by `at_least_once` and `at_most_once` and stops the worker under `exactly_once` |

A publish permission violation reaches walle only as a server error followed by an ack timeout, so
it cannot be told apart per message; walle retries it instead of dead-parking every change for a
bad password. The `exactly_once` outcomes: a local fatal check rejects the changes concerned and
sends nothing; 10071 is fenced; no reply to the commit is unknown; a server rejection that cannot
be traced to one message rejects the whole batch; anything else is retried.

## `walle check --connect`

Reports per NATS pipeline: `connect` (with the server version), `jetstream`, `stream` (Ok with the
name, `subjects`, `retention`, `discard`, `duplicate_window`, `max_msg_size`, `num_replicas`,
`storage` and `allow_atomic`; Warn when no stream binds a pattern) and `duplicate_window` (Warn
under `at_least_once` when it is shorter than `on_failure.retry.max`). Under `exactly_once` it
fails when no stream binds the markers, `allow_atomic` is off, `persist_mode` is `async`, the
server is older than 2.12.1 or a template pattern is not covered by the markers' stream. See the
[CLI reference](/walle/reference/cli/#walle-check).
