---
title: Installation
description: Install walle from a release tarball, the container image or source, and run it against your databases.
sidebar:
  order: 2
---

walle is one process (`walle --roles=all`, the default) that needs two Postgres databases: the
source it reads and its own system DB. Nothing else runs next to it. To try it first without
setting anything up, follow the [quickstart](/walle/getting-started/quickstart/).

## Install

Versions are prereleases (`0.1.0-alpha.N`).

- **Tarball**: `walle-<version>-<target>.tar.gz` plus `SHA256SUMS` on the GitHub release. Check
  it with `sha256sum -c SHA256SUMS`. Linux tarballs run on glibc 2.36 or later (Debian 12,
  Ubuntu 22.04); there is also an Apple Silicon macOS build. Each tarball holds the binary,
  `LICENSE`, `README.md`, the third-party license page and the C library notes.
- **Image**: `ghcr.io/walle-io/walle:0.1.0-alpha.N` (linux/amd64 and linux/arm64). The package is
  private: `docker login ghcr.io` with a token that can read packages. The image has no shell,
  runs as user `65532` with `WALLE_CONFIG=/etc/walle/walle.yaml`, and exposes the admin port 9464
  and the management API port 8464; mount the config file at that path. See
  [Docker](/walle/deployment/docker/) for the tags, verifying the image and running it, and
  [Kubernetes](/walle/deployment/kubernetes/) for example manifests.
- **From source**: `cargo install --path crates/bin/walle`. The default build has every sink
  and the web UI. The `kafka` feature builds librdkafka and needs a C toolchain (a C compiler,
  `make` and `perl`); the AWS and Redis sinks are pure Rust.
- **A slimmer binary**: the sinks are cargo features, `kafka`, `nats`, `sqs`, `sns` and `redis`,
  and `ui` is the embedded web UI; all six are on by default. `stdout` and `webhook` are always
  built. The AWS SDK makes the SQS and SNS sinks the largest addition, so to build only the
  kinds you use:

  ```sh
  cargo build --release -p walle --no-default-features --features nats,redis
  ```

  A pipeline whose sink kind is not built is a config error at startup.

## What the databases need

The source needs logical replication: `wal_level = logical`, a free replication slot and WAL
sender, a role with the `REPLICATION` attribute and `SELECT` on the published tables, and a
publication that holds the tables to stream. walle creates nothing in it except its replication
slot. The full list, and the URL options for TLS, are on the
[Postgres source](/walle/sources/postgres/) page.

The system DB holds walle's state and its internal log:

- Postgres 15 or later, and a database the walle role can `CREATE` schemas in (`walle` and `etl`).
- Put it on its own cluster when you can. On the source's cluster its writes become WAL that the
  source's slot then has to read past: every change walle logs generates more WAL for walle.

`walle check --connect` verifies all of this without writing anything (see the
[CLI reference](/walle/reference/cli/#walle-check)).

## Run it

```sh
walle --roles=all --config walle.yaml
```

This runs reader, log, worker and sink in one process; `examples/walle.yaml` in the repository is
a starting point, and the [configuration reference](/walle/reference/configuration/) lists every
key. `--config` can also come from `WALLE_CONFIG`.

String values in the config may use `${ENV_VAR}`; keep secrets such as database URLs in the
environment this way. An error loading the config, building a pipeline's sink or transform from
it, or connecting at start shows an interpolated value (as written, escaped or percent-encoded) as
its `${ENV_VAR}` reference. A value under 8 characters is masked only where it is a whole token, so
`5432` in `:5432/` is masked but not in `x5432y`. A short value can therefore mask an unrelated
word of the message.

`--log-format json` (or `WALLE_LOG_FORMAT=json`) writes one JSON object per log line; the default
is `text`.

On its first start walle creates its schemas in the system DB (`system_db_migrations: auto`, the
default, applies pending migrations at start; see
[`system_db_migrations`](/walle/reference/configuration/#system_db_migrations)). Nothing ever
migrates a source.

SIGTERM or SIGINT stops walle gracefully; the [quickstart](/walle/getting-started/quickstart/#stopping-and-exit-codes)
has the details and the exit codes.
