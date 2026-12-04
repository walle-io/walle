---
title: Docker
description: The walle container image, its tags, how to verify it, and how to run it with a mounted config.
sidebar:
  order: 1
---

walle ships as a multi-arch image on the GitHub Container Registry, `ghcr.io/walle-io/walle`. The
image has no shell, runs as user `65532` with `WALLE_CONFIG=/etc/walle/walle.yaml`, and exposes
the admin port `9464` and the management API port `8464`. Its entrypoint is the `walle` binary, so
the arguments you pass are walle's.

## Tags

| Tag             | What it is                                                                     |
| --------------- | ------------------------------------------------------------------------------ |
| `0.1.0-alpha.N` | a release: linux/amd64 and linux/arm64. Versions are prereleases.              |
| `0.1.0-alpha`   | moves to the newest `0.1.0-alpha.N`                                            |
| `edge`          | the newest build of `main`                                                     |
| `sha-<7>`       | the build of one `main` commit, named by the first seven characters of its SHA |

`edge` and `sha-<7>` are built from `main` on every push that changes the code. While the repository is private they are
linux/amd64 only. Pin a release tag, or a digest, for anything you run for real.

## Pulling

```bash
docker pull ghcr.io/walle-io/walle:edge
docker pull ghcr.io/walle-io/walle:0.1.0-alpha.1
```

The package is private for now. Until it is public, log in first with a GitHub token that can read
packages (`read:packages`):

```bash
echo "$GITHUB_TOKEN" | docker login ghcr.io -u <your-github-user> --password-stdin
```

:::note[For the maintainers: making the package public]
Only the owner does this:

1. Organization settings → Packages → allow public packages.
2. On github.com/orgs/walle-io/packages/container/walle/settings, under "Manage Actions access",
   confirm that `walle-io/walle` has write access. Then "Danger zone" → Change visibility →
   Public.

Making a package public cannot be undone.
:::

## Verifying the image

Once the repository is public, every image pushed by the `edge` and `release` workflows is signed
with keyless [cosign](https://docs.sigstore.dev/cosign/) and carries GitHub build provenance and
SBOM attestations. Verify the signature:

```bash
cosign verify ghcr.io/walle-io/walle:edge \
  --certificate-identity-regexp '^https://github.com/walle-io/walle/\.github/workflows/(edge|release)\.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

and the attestations, with the GitHub CLI:

```bash
gh attestation verify oci://ghcr.io/walle-io/walle:edge -R walle-io/walle
```

The GitHub SBOM attestation lists the linux/amd64 image. Each platform's own BuildKit SBOM is
attached to the image too: `docker buildx imagetools inspect ghcr.io/walle-io/walle:edge --format '{{json .SBOM}}'`.
The signature covers the multi-arch index and each platform's image.

Images pushed while the repository is private are not signed and have no GitHub attestations.
BuildKit's own provenance and SBOM are attached to every image either way.

## Configuration in a container

Mount the config read-only at `/etc/walle/walle.yaml` (`WALLE_CONFIG` already points there) and
feed secrets through the environment with `${ENV}` references, for example
`system_db: ${WALLE_SYSTEM_DB}`. `--log-format json` (or `WALLE_LOG_FORMAT=json`) gives one JSON
object per log line.

```bash
docker run -d --name walle \
  -v $PWD/walle.yaml:/etc/walle/walle.yaml:ro -e WALLE_SYSTEM_DB -e WALLE_SOURCE_DB \
  ghcr.io/walle-io/walle:0.1.0-alpha.1
```

Operator commands run in the same image and find the same config:

```bash
docker run --rm -v $PWD/walle.yaml:/etc/walle/walle.yaml:ro -e WALLE_SYSTEM_DB -e WALLE_SOURCE_DB \
  ghcr.io/walle-io/walle:0.1.0-alpha.1 check --connect
```

Before the first start:

- [`walle check [--connect] [--json]`](/walle/reference/cli/#walle-check) validates the config
  and, with `--connect`, the sources (WAL level, role, publication, slot room, primary keys), the
  system DB (version, `CREATE` right) and its migrations. It prints `ok`, `warn` or `fail` per
  finding and exits `1` on any `fail`. Passwords are never printed.
- [`walle describe [--connect] [--json]`](/walle/reference/cli/#walle-describe) shows what the
  config does: sources (each with its log namespace), pipelines, sinks (kind and delivery only),
  and with `--connect` the tables each pipeline selects and each namespace's physical partitions. A pipeline's `filter` and `route` are shown as written, with their
  `${ENV}` references uninterpolated.
- [`walle health [--url URL] [--live] [--timeout D]`](/walle/reference/cli/#walle-health) probes
  `/readyz` (or `/livez`) and exits `0` or `1`. Without `--url` it reads the admin address from the
  config, which it loads and validates in full (every `${ENV}` the config references must be
  set); with `--url` it needs no config. It is the container's health command, because the image
  has no shell or `curl`.

## Ports and probes

- The **admin listener** ([`admin.listen`](/walle/reference/configuration/#admin), default
  `0.0.0.0:9464`) serves `/livez`, `/readyz` and `/metrics` (see
  [Monitoring](/walle/operations/monitoring/#admin-listener-and-prometheus)). It has no
  authentication. Keep it on the cluster network: do not put it behind an Ingress or a public
  Service.
- The **management API** ([`api.listen`](/walle/reference/configuration/#api), default
  `127.0.0.1:8464`) is the authenticated one, and serves the web UI too. Expose it, or the proxy
  in front of it, only with `tokens` or `proxy` configured (see
  [API and tokens](/walle/operations/api-and-tokens/#enabling)). Inside a container, publishing it
  needs `api.listen: "0.0.0.0:8464"`.

`/readyz` is `503` while starting and once a stop begins; `/livez` stays `200` while the process
runs. A reader is ready once its replication slot exists, is consistent and streaming, so a change
committed after `/readyz` turns `200` is captured. It turns not ready again within about half a
second if the stream drops (the reader reconnects after 10 s), and ready once it streams again.

Run one container per deployment and replace it, never overlap: two processes for the same source
must not run at the same time.

Under `system_db_migrations: verify` a first install has no schemas yet, so it needs
`walle migrate` once before the first start (see [Migrations](/walle/operations/migrations/)).

## Stopping

SIGTERM drains and exits `0`; the deadline
[`shutdown_timeout`](/walle/reference/configuration/#shutdown_timeout) (default 25 s) exits `1`;
a second signal exits `130`. Keep the stop timeout of whatever stops the container above the
deadline: `docker stop` waits only 10 s by default, so pass `--stop-timeout` to `docker run` (or
`-t` to `docker stop`). The exit codes are listed under
[Stopping and exit codes](/walle/getting-started/quickstart/#stopping-and-exit-codes).
