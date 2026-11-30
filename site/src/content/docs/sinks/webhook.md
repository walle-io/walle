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

The [stdout sink](/walle/sinks/stdout/) prints the same change objects, and the
[Kafka](/walle/sinks/kafka/) and [NATS](/walle/sinks/nats/) sinks send them as record values.

## Delivery

- `delivery` is `at_least_once` (default) or `at_most_once`; `exactly_once` is rejected at startup.
- The sink takes a batch all or nothing: under `at_least_once` a failed request fails the whole
  batch, which is retried under `on_failure` (see [Delivery](/walle/concepts/delivery/)); under
  `at_most_once` any failure drops the whole batch.

## Routing

A pipeline's `route` can set two fields (see [Filtering and routing](/walle/concepts/routing/#route)):

- `path`: appended to the configured URL's path. It must start with `/`, must not contain `?`,
  `#`, `\`, or `.`/`..` segments (also percent-encoded) and must stay under the base path, else
  the change fails with a fatal delivery error.
- `headers`: merged over the configured headers (a route header replaces a configured one of the
  same name); `idempotency-key`, `traceparent` and `content-type` are rejected.

The webhook always POSTs; the method cannot be routed. A batch whose changes route differently is
split into consecutive runs of equal route, posted in order as separate requests. A failed run
fails the whole batch, so earlier runs of that batch may be delivered again on retry.
