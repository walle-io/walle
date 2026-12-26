# walle

Postgres change data capture to webhooks, queues and streams, with per-sink delivery guarantees and
horizontal scale-out.
Open-source, built in Rust on top of [supabase/etl](https://github.com/supabase/etl):
Postgres → durable internal log → workers → sinks. With `cluster.mode: distributed`, readers fail
over and workers scale out (see [Scaling out](https://walle-io.github.io/walle/concepts/scaling/)).

walle streams every change of a Postgres publication into a durable log in its system DB, then
delivers it to stdout, a webhook, Kafka or NATS JetStream, with per-key order,
retries, a dead-letter queue, backfills, change replay (send a stored range again, to the same sink or
another), a management API and a web UI. Built-in transforms
(computed columns, cast, mask, hash, drop and fan out) reshape changes on the way, and SQL
enrichment attaches rows of other tables to them, read-only, with one query per batch. Typed
Python functions, per change or per batch with Polars, run in the `walle:<version>-python` image
(see [Python functions](https://walle-io.github.io/walle/concepts/python/)). The system
DB is a Postgres database, or in single-container mode one local SQLite file, so walle can run as
one container next to your source with no database of its own.

In distributed mode, a receiver that needs exact per-key order rejects stale deliveries by `walle-epoch` or `offset` (see [Delivery](https://walle-io.github.io/walle/concepts/delivery/#per-key-order-and-stale-deliveries)).

Status: early prerelease (`0.1.0-alpha.N`). See the [known limitations](https://walle-io.github.io/walle/limitations/).

**Documentation: <https://walle-io.github.io/walle/>**

## Quickstart

With Docker and a clone of this repository:

```bash
cd deploy/compose
docker compose up -d --wait            # builds walle:dev from this repo unless WALLE_IMAGE is set
docker compose exec postgres psql -U postgres -d app -c "insert into orders values (1, 'new', 9.5)"
docker compose logs receiver           # the change, as the webhook received it
docker compose down -v
```

The [quickstart](https://walle-io.github.io/walle/getting-started/quickstart/) also opens the web
UI on <http://localhost:8464>.

To keep the system DB in a SQLite file instead (single-container mode,
`system_db: sqlite:///var/lib/walle/walle.db`), add the override:
`docker compose -f docker-compose.yml -f docker-compose.sqlite.yml up -d --wait`. See
[Single-container mode](https://walle-io.github.io/walle/deployment/single-container/).

## Install

- Image: `docker pull ghcr.io/walle-io/walle:edge` (newest `main`) or `:0.1.0-alpha.N` (a release).
  The package is private until the owner makes it public; until then, `docker login ghcr.io` with
  a token that can read packages. See [Docker](https://walle-io.github.io/walle/deployment/docker/).
- Tarballs for Linux and Apple Silicon macOS, with `SHA256SUMS`, on the GitHub releases.
- From source: `cargo install --path crates/bin/walle`. See
  [Installation](https://walle-io.github.io/walle/getting-started/installation/).

## Documentation

- [Getting started](https://walle-io.github.io/walle/getting-started/quickstart/) and
  [concepts](https://walle-io.github.io/walle/concepts/architecture/)
- [Sources](https://walle-io.github.io/walle/sources/postgres/) and
  [sinks](https://walle-io.github.io/walle/sinks/webhook/)
- [Deployment](https://walle-io.github.io/walle/deployment/docker/) (Docker, Compose, Kubernetes, Helm,
  [single-container mode](https://walle-io.github.io/walle/deployment/single-container/))
  and [operations](https://walle-io.github.io/walle/operations/monitoring/) (monitoring, API, web
  UI, OIDC, backfills, replay, upgrades)
- Reference: [configuration](https://walle-io.github.io/walle/reference/configuration/),
  [CLI](https://walle-io.github.io/walle/reference/cli/),
  [API](https://walle-io.github.io/walle/reference/api/)
- [Security](https://walle-io.github.io/walle/security/), [FAQ](https://walle-io.github.io/walle/faq/)
  and [design](https://walle-io.github.io/walle/design/)

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md). The design log is [HANDOFF.md](HANDOFF.md).

## Third-party code

`crates/sources/postgres/src/backfill/text_codec.rs` is vendored from
[supabase/etl](https://github.com/supabase/etl) (Apache-2.0), pinned at rev
`bb1eec6342d4a7437c74d5fe26c0f994b7ab6a0d`, files `crates/etl/src/postgres/codec/{text,time,bool,hex}.rs`.
It is etl's Postgres text-format cell parser, so backfilled rows decode exactly like streamed
ones. The file's header names its origin and lists the (small) modifications.

Licensed under Apache-2.0.
