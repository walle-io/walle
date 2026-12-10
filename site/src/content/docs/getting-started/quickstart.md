---
title: Quickstart
description: Run the Docker Compose demo, stream a row from Postgres to a webhook, and open the web UI.
sidebar:
  order: 1
---

The compose demo in `deploy/compose/` runs a Postgres (as both source and system DB), walle and a
small webhook receiver that logs every request it gets. In a few minutes you insert a row, watch
it arrive at the receiver, and look at the pipeline in the web UI.

You need Docker with Compose and a clone of the repository: the demo builds the image `walle:dev`
from it, unless `WALLE_IMAGE` names another image.

## Start it

```bash
cd deploy/compose
docker compose up -d --wait            # builds walle:dev from this repo unless WALLE_IMAGE is set
```

`--wait` returns once every service is healthy. The demo's Postgres is set up by
`init/01-source.sql`, the source setup the [installation](/walle/getting-started/installation/#what-the-databases-need)
page describes: a system database `walle`, a source database `app` with a table `public.orders`,
a replication role and the publication `walle_pub`. The walle config, `walle.yaml`, has one
pipeline, `orders-to-hook`, that sends every change of the source to the receiver with the
[webhook sink](/walle/sinks/webhook/).

## Send a change

Insert a row into the source:

```bash
docker compose exec postgres psql -U postgres -d app -c "insert into orders values (1, 'new', 9.5)"
```

## See it at the receiver

```bash
docker compose logs receiver
```

The receiver prints one line per request: the path (`/hook`) and the JSON body walle posted. The
body is a batch of changes, here one `insert` into `public.orders` with the new row in `after`.
The [webhook sink](/walle/sinks/webhook/) page explains every field.

## Open the web UI

The management API and the web UI are published on `127.0.0.1:8464` with one operator token, the
public demo token `walle.demo.IWtyXh4SvBHwnR30IMlx7XLTHglNqbkFr2MzmNYmyeQ`. Its hash is the
default of `WALLE_API_TOKEN_DEMO` in `docker-compose.yml`; set your own for anything but a local
demo.

Open <http://localhost:8464> and sign in with that token. The overview shows the source and its
pipeline:

![The web UI overview](../../../assets/screenshots/overview-light.png)

The same token works with the API:

```bash
curl -s -H 'authorization: Bearer walle.demo.IWtyXh4SvBHwnR30IMlx7XLTHglNqbkFr2MzmNYmyeQ' \
  http://127.0.0.1:8464/api/v1/pipelines
```

The compose config sets `api.session` with a public demo key and `cookie_secure: false` (plain
HTTP on a non-loopback listener), **for this demo only**.

## Stop it

```bash
docker compose down -v
```

`-v` also removes the demo's volumes, so the next `up` starts with a fresh database.

## Stopping and exit codes

SIGTERM or SIGINT starts a graceful stop: `/readyz` turns `503`, readers and workers finish their
current batch and the process exits `0`. A stop gets
[`shutdown_timeout`](/walle/reference/configuration/#shutdown_timeout) (top-level, default `25s`,
`1s` to `10min`), counted from the signal; if it is not done by then walle logs one error and
exits `1`. Nothing is lost either way: unacknowledged changes are redelivered on the next start.
A second SIGTERM or SIGINT exits at once with `130`.

Keep the orchestrator's grace period above `shutdown_timeout`: the demo's walle service has
`stop_grace_period: 30s`, and on Kubernetes it is `terminationGracePeriodSeconds`.

## Other variants

The same directory holds variants of the demo:

- `docker-compose.separate-db.yml` moves the system DB to its own Postgres:
  `docker compose -f docker-compose.yml -f docker-compose.separate-db.yml up -d --wait`.
- `docker-compose.sqlite.yml` keeps the system DB in a SQLite file on a named volume, so walle
  needs no Postgres of its own (the `postgres` service is then only the source):
  `docker compose -f docker-compose.yml -f docker-compose.sqlite.yml up -d --wait`. See
  [Single-container mode](/walle/deployment/single-container/).
- The `kafka` profile adds a Kafka broker and a [Kafka sink](/walle/sinks/kafka/):
  `WALLE_CONFIG_FILE=walle.kafka.yaml docker compose --profile kafka up -d --wait`.
- The `nats` profile adds a JetStream server, creates the `CDC` stream (it binds `cdc.>` and the
  offset markers) and adds an `at_least_once` [NATS](/walle/sinks/nats/) pipeline:
  `WALLE_CONFIG_FILE=walle.nats.yaml docker compose --profile nats up -d --wait`. Then
  `docker compose --profile nats run --rm -T nats-init nats --server nats stream subjects CDC`
  lists what arrived (`stream get CDC --last-for <subject>` prints a message).
- The `aws` profile adds moto (an AWS emulator), creates the FIFO queue `cdc.fifo` and a FIFO
  topic subscribed to it, and adds an `at_least_once` [SQS](/walle/sinks/sqs/) pipeline:
  `WALLE_CONFIG_FILE=walle.sqs.yaml docker compose --profile aws up -d --wait`. Then
  `docker compose --profile aws run --rm -T --entrypoint aws aws-init sqs receive-message --queue-url http://moto:5000/123456789012/cdc.fifo --message-attribute-names All`
  prints a message (it hides the message for the visibility timeout, so a second run shows nothing). `walle.sqs.yaml` shows how to publish through the [SNS](/walle/sinks/sns/)
  topic instead.
- The `redis` profile adds Valkey with the append-only file on and an `at_least_once`
  [Redis Streams](/walle/sinks/redis/) pipeline with `wait_aof`:
  `WALLE_CONFIG_FILE=walle.redis.yaml docker compose --profile redis up -d --wait`. Then
  `docker compose --profile redis exec redis valkey-cli xrange cdc.main.public.orders - +` lists
  the entries.
- The `oidc` profile adds a demo Dex for single sign-on in the web UI:
  `WALLE_CONFIG_FILE=walle.oidc.yaml docker compose --profile oidc up -d --wait`.

`docker-compose.yml` also holds a commented `migrate` one-shot, for running system DB migrations
as a separate step with `system_db_migrations: verify`.
