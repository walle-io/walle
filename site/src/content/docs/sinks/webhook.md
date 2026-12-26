---
title: Webhook
description: Deliver batches of changes as JSON POST requests to an HTTP endpoint.
sidebar:
  order: 2
---

`kind: webhook` sends each delivered batch as one HTTP `POST` with a JSON body. Its options
(`url`, `headers`, `timeout_ms`) are in the configuration reference under
[Sink `webhook`](/walle/reference/configuration/#sink-webhook).

```yaml
pipelines:
  - id: users-to-hook
    source: main
    sink:
      kind: webhook
      delivery: at_least_once
      config: { url: http://localhost:9000/hook }
```

## Payload

The body is payload v1:

```json
{
  "version": 1,
  "changes": [
    {
      "idempotency_key": "3be738d67db0037a66d822c3ef322f4e",
      "source_id": "main",
      "namespace": "public",
      "table": "users",
      "op": "update",
      "schema_version": 2,
      "key": { "id": { "t": "int", "v": 1 } },
      "before": null,
      "after": {
        "id": { "t": "int", "v": 1 },
        "name": { "t": "text", "v": "new" }
      },
      "changed": ["name"],
      "position": "...",
      "offset": 1042,
      "txn": { "...": "..." },
      "origin": { "kind": "stream" },
      "message": null
    }
  ]
}
```

Each element of `changes` is one change. `idempotency_key` is 32 lowercase hex characters that are
identical on every redelivery of that change, so receivers can drop duplicates (delivery is
at-least-once). The `idempotency-key` header identifies the whole batch the same way.

`op` is one of `insert`, `update`, `delete`, `truncate`, `message` or `read`. `read` is a row's
current state read by a backfill, not a change made at that moment (`origin.kind` is `backfill`,
with the `backfill_id` and, when the backfill is limited to some pipelines, `pipelines`).

Rows (`key`, `before`, `after`) are objects keyed by column name, in column order, whose values
are tagged `{"t", "v"}` values. `key` holds the primary-key columns in key order. `changed` lists
the names of the columns an update changed, or is `null` when the source does not know. Names come
from the table's schema at `schema_version`, as recorded by the reader (see `walle schemas`). A
change written before schemas were recorded (`schema_version` 0) is still delivered, with
positional names `"1"`, `"2"`, ... and a warning logged once per table.

`offset` is the change's position in the log of its partition. It is there on every delivery from a
worker (the normal case). With `output_index` it is the key for "apply only if greater" at the
receiver: apply a change only if its `(offset, output_index)` is greater, compared
lexicographically, an absent `output_index` being 0, see
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries).
It is an additive field of payload v1. Payload v1 grows only by adding fields: a consumer must
ignore fields it does not know.

A pipeline with [enrichments](/walle/concepts/enrichment/) adds `enriched`, right after
`after`, to each change of a table they match: enrichment name to the matched row as a JSON object,
or `null`. Another change has no `enriched` field.

A change sent by a [replay](/walle/operations/replay/) has a `replay` field after `origin`: `id` (the
replay), `of` (the `idempotency_key` the change has in live delivery) and `epoch` (which run of the
replay sent it). Its own `idempotency_key` differs from the live one, and its `offset` is the same.

The [stdout sink](/walle/sinks/stdout/) prints the same change objects, and the
[Kafka](/walle/sinks/kafka/) and [NATS](/walle/sinks/nats/) sinks send them as record values.

## Delivery

- `delivery` is `at_least_once` (default) or `at_most_once`; `exactly_once` is rejected at startup.
- The sink takes a batch all or nothing: under `at_least_once` a failed request fails the whole
  batch, which is retried under `on_failure` (see [Delivery](/walle/concepts/delivery/)); under
  `at_most_once` any failure drops the whole batch.

## Request headers

Besides `content-type: application/json` and `idempotency-key`, every request carries:

| header            | value                                                                           |
| ----------------- | ------------------------------------------------------------------------------- |
| `walle-pipeline`  | the id of the pipeline delivering                                               |
| `walle-partition` | the log partition the batch comes from                                          |
| `walle-epoch`     | the delivering owner's lease epoch; it only rises per partition of the pipeline |
| `traceparent`     | W3C trace context; only when the delivery is traced                             |

A receiver that keeps the highest `walle-epoch` per (`walle-pipeline`, `walle-partition`) and
rejects a lower one (HTTP 409 is the right answer) drops every stale delivery of a worker that
came back after a takeover. Epochs of different pipelines are unrelated, so a receiver several
pipelines post to must include `walle-pipeline` in the key. See
[Per-key order and stale deliveries](/walle/concepts/delivery/#per-key-order-and-stale-deliveries).
Single mode sends the same headers, with the process's own epoch; it is not affected by stale
deliveries.

**Replays.** A request of [replayed](/walle/operations/replay/) changes has `walle-replay-id` and
`walle-replay-epoch` in place of `walle-epoch`. A receiver that rejects by epoch must accept a request
without `walle-epoch` and leave its highest epoch as it is. Replayed and live changes never share a
request. The live idempotency key of each change is in the body, as `replay.of`; there is no
`walle-replay-of` header, because a request can hold many changes. See
[Recognise replayed messages](/walle/operations/replay/#recognise-replayed-messages).

`walle-` is a reserved prefix, and walle also sets `idempotency-key`, `traceparent`,
`content-type`, `content-length`, `transfer-encoding`, `host` and `connection`. A header in
`config.headers` with one of these names stops walle at startup, except `host`: the sink config may
set it to override the URL's host (virtual hosts, a proxy in front of the receiver). A route header
with any of these names, `host` included, fails the batch with a fatal delivery error (see
[Routing](#routing)).

## Lease loss during a request

In distributed mode walle checks the partition's lease before every 64 KiB of the request body.
The request has an explicit `Content-Length`. If the lease is lost before the body is complete,
walle aborts the request and closes the connection: the receiver gets fewer bytes than announced
and never sees a complete request. The batch is retried by whoever owns the partition now. A body
of at most 64 KiB is one chunk: the lease is checked once, before it is sent.

The residual is a request whose last chunk was handed to the HTTP stack before the loss. The stack
buffers at most about 448 KiB, and the kernel's send and receive buffers come on top, so a small
batch can still arrive late, after the new owner's deliveries. That copy is a duplicate, never a
loss. The headers and `offset` above let the receiver drop it.

## Routing

A pipeline's `route` can set two fields (see [Filtering and routing](/walle/concepts/routing/#route)):

- `path`: appended to the configured URL's path. It must start with `/`, must not contain `?`,
  `#`, `\`, or `.`/`..` segments (also percent-encoded) and must stay under the base path, else
  the change fails with a fatal delivery error.
- `headers`: merged over the configured headers (a route header replaces a configured one of the
  same name); any name starting with `walle-`, `idempotency-key`, `traceparent`, `content-type`,
  `content-length`, `transfer-encoding`, `host` and `connection` are rejected: the change fails
  with a fatal delivery error. The same names in `config.headers` stop walle at startup.

The webhook always POSTs; the method cannot be routed. A batch whose changes route differently is
split into consecutive runs of equal route, posted in order as separate requests. A failed run
fails the whole batch, so earlier runs of that batch may be delivered again on retry.
