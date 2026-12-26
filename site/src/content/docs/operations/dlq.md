---
title: Operating the dead-letter queue
description: The walle dlq commands for listing, retrying, skipping and discarding parked changes.
sidebar:
  order: 5
---

`walle dlq` inspects and acts on a pipeline's parked changes (`retrying` and `dead`) straight in
the system DB, so it works whether or not walle is running. What parked and dead changes are, and
the tombstones they leave, is on the [Dead-letter queue](/walle/concepts/dlq/) concept page.

Every command takes the pipeline id and the config file (default `walle.yaml`, for `system_db` and
the pipeline's settings). The flags of each are in the
[CLI reference](/walle/reference/cli/#walle-dlq).

```sh
# Show parked changes, oldest first (50 by default; --limit for more): id, partition, offset,
# key (hex), status, attempts, next attempt, last error.
walle dlq list --pipeline users-to-hook --config walle.yaml
walle dlq list --pipeline users-to-hook --status dead --partition 3 --limit 20
walle dlq list --pipeline users-to-hook --json        # one JSON array, with each full change

# Retry now: attempts reset, due immediately. Read "Before you retry" below.
walle dlq retry --pipeline users-to-hook --id 12 --id 15
walle dlq retry --pipeline users-to-hook --all-dead             # every dead change, however old; does not ask

# Give up on changes; each leaves a tombstone (no payload) in walle.discarded.
walle dlq skip --pipeline users-to-hook --id 12                 # reason skipped_by_operator
walle dlq discard --pipeline users-to-hook --id 12 --id 15      # reason discarded_by_operator
walle dlq discard --pipeline users-to-hook --all-dead           # every dead change; does not ask
walle dlq discard --pipeline users-to-hook --all --yes          # retrying entries too; needs --yes

# What left the pipeline undelivered, most recent first (50 by default).
walle dlq tombstones --pipeline users-to-hook --limit 20 --json
```

## Before you retry

- **Look at all of them.** `list` shows the oldest 50 unless you raise `--limit`, and mixes both
  statuses unless you give `--status dead`. `CREATED` is when a change was parked.
- **Prefer `--id`.** `--all-dead` sends every dead change of the pipeline to the live sink at once, also
  those of an older incident, and does not ask.
- **With `exhausted: skip`, retried changes arrive after later changes of their keys.** A consumer that
  writes each change over the last one then holds an old value. It must skip older offsets, see
  [Make order exact at the receiver](/walle/concepts/delivery/#make-order-exact-at-the-receiver). The
  warning that `walle dlq retry` prints comes when the changes are already due.

## Notes

- `discard --all` also removes `retrying` entries, so it needs `--yes`.
- `walle dlq retry` makes changes due at the CLI host's clock; if that host's clock runs ahead of
  the walle host's, the retry starts that much later.
- With `exhausted: block`, a dead change keeps blocking its key until it is retried or removed. The
  key's later changes wait behind it as `retrying`, and follow it in order.
- Commands exit non-zero on any error (unknown pipeline, unreachable system DB); with `--json`,
  only the JSON goes to stdout, logs go to stderr.
- Like the other operator commands, `walle dlq` refuses a system DB with pending migrations (run
  `walle migrate` first).

A dead change under `exhausted: block` keeps collecting its key's later changes behind it. A busy
key can so fill the limits by itself and, under `discard: block`, hold back the whole pipeline:
watch `walle dlq list --status dead`.

To send again changes that were delivered, use a [replay](/walle/operations/replay/).

## Through the API and the web UI

The same operations are in the [management API](/walle/operations/api-and-tokens/#endpoints), with
roles and an audit log: [list](/walle/reference/api/#tag/dlq/GET/api/v1/pipelines/{pipeline}/dlq),
[retry](/walle/reference/api/#tag/dlq/POST/api/v1/pipelines/{pipeline}/dlq/retry),
[skip](/walle/reference/api/#tag/dlq/POST/api/v1/pipelines/{pipeline}/dlq/skip),
[discard](/walle/reference/api/#tag/dlq/POST/api/v1/pipelines/{pipeline}/dlq/discard) and
[tombstones](/walle/reference/api/#tag/dlq/GET/api/v1/pipelines/{pipeline}/dlq/tombstones). Reading parked payloads, keys
and full errors needs the `data:read` permission (see
[Roles](/walle/operations/api-and-tokens/#roles-and-dataread)). The
[web UI](/walle/operations/web-ui/) has a dead-letter queue view on each pipeline.
