---
title: Docker Compose
description: The compose files in deploy/compose, their profiles and variants, and how to adapt them.
sidebar:
  order: 2
---

`deploy/compose/` runs Postgres (as source and system DB), walle and a webhook receiver. The
[quickstart](/walle/getting-started/quickstart/) walks through it end to end; this page covers
what the files hold and how to vary them.

```bash
cd deploy/compose
docker compose up -d --wait            # builds walle:dev from this repo unless WALLE_IMAGE is set
docker compose exec postgres psql -U postgres -d app -c "insert into orders values (1, 'new', 9.5)"
docker compose logs receiver
docker compose down -v
```

To run a published image instead of building one, set `WALLE_IMAGE`, for example
`WALLE_IMAGE=ghcr.io/walle-io/walle:edge` (see [Docker](/walle/deployment/docker/#pulling) for
pulling it while the package is private).

## What is in it

- **`postgres`**: one Postgres holding both the source database `app` and the system DB `walle`,
  set up by `init/01-source.sql` (a replication role, the table `public.orders` and the
  publication `walle_pub`).
- **`walle`**: the image, with the config file named by `WALLE_CONFIG_FILE` (default
  `walle.yaml`) mounted read-only at `/etc/walle/walle.yaml`, a read-only root filesystem, and
  `walle health` as its health check. The admin port `9464` and the management API port `8464`
  are published on the host's loopback only.
- **`receiver`**: a small webhook receiver that logs every request it gets.

The variables the config files interpolate (`${WALLE_SYSTEM_DB}`, `${WALLE_SOURCE_DB}`, the API
token hash and the session key) are set once in `docker-compose.yml` and shared by walle and the
optional `migrate` one-shot.

## The demo's API token and session key

The management API is published on `127.0.0.1:8464` with one operator token, the public demo token
`walle.demo.IWtyXh4SvBHwnR30IMlx7XLTHglNqbkFr2MzmNYmyeQ`. Its hash is the default of
`WALLE_API_TOKEN_DEMO` in `docker-compose.yml`; set your own for anything but a local demo, with
[`walle token create`](/walle/operations/api-and-tokens/#tokens).

The web UI is on the same port: open <http://localhost:8464> and sign in with that token. The
compose config sets `api.session` with a public demo key and `cookie_secure: false` (plain HTTP on
a non-loopback listener), **for this demo only**. Outside the demo, make your own key with
`export WALLE_API_SESSION_KEY=$(walle session-key)`.

## Variants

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
- The `oidc` profile adds a demo Dex for single sign-on in the web UI, see
  [Try it with Dex](/walle/operations/oidc/#try-it-with-dex-compose).

## Migrations as a separate step

`docker-compose.yml` also holds a commented `migrate` one-shot that runs `walle migrate`. To try
that pattern, set `system_db_migrations: verify` in `walle.yaml`, then uncomment the one-shot and
the `depends_on` lines it names under the `walle` service, so walle starts only once the
migrations have run. The comments also show how to point it at the separate system DB. See
[Migrations](/walle/operations/migrations/) for when to use it.

## Stopping

`docker compose down` sends SIGTERM: walle drains and exits `0`, the deadline
[`shutdown_timeout`](/walle/reference/configuration/#shutdown_timeout) (default 25 s) exits `1`,
a second signal exits `130`. The `walle` service sets `stop_grace_period: 30s`, above that
deadline; keep it above `shutdown_timeout` if you raise it.
