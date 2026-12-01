---
title: Helm
description: A Helm chart for walle is planned (plan 12b), not built yet.
sidebar:
  order: 4
---

There is no Helm chart yet; it is planned as the next step after distributed mode (plan 12b).
Until then, start from the [Kubernetes example manifests](/walle/deployment/kubernetes/), which
include a role-split layout for `cluster.mode: distributed`.

The intended design:

- A single-container release (`--roles=all`, one replica, `Recreate`) keeps
  `system_db_migrations: auto`, and a distributed release runs one Deployment per role (`reader`,
  `worker`, `api`), each with `RollingUpdate`.
- A `pre-install,pre-upgrade` hook Job runs `walle migrate` and the pods run with
  `WALLE_SYSTEM_DB_MIGRATIONS=verify`. An init container that runs `walle migrate`, or `auto`, are
  the alternatives (see [Migrations](/walle/operations/migrations/)).
- The config comes from the values and is mounted from a ConfigMap; secrets are only referenced
  from an existing Secret. Probes use the admin port, which no Service exposes.

To ask for the chart or follow its progress, use the
[issue tracker](https://github.com/walle-io/walle/issues).
