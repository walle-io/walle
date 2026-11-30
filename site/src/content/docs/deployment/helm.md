---
title: Helm
description: A Helm chart for walle is planned, not built yet.
sidebar:
  order: 4
---

There is no Helm chart yet; it is planned. Until then, start from the
[Kubernetes example manifests](/walle/deployment/kubernetes/). The intended design: a
`pre-install,pre-upgrade` hook Job runs `walle migrate` and the pods run with
`WALLE_SYSTEM_DB_MIGRATIONS=verify`; an init container that runs `walle migrate` is the
alternative; a single-container (`--roles=all`) release keeps `auto` (see
[Migrations](/walle/operations/migrations/)). To ask for the chart or follow its progress, use the
[issue tracker](https://github.com/walle-io/walle/issues).
