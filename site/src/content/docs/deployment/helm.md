---
title: Helm
description: Install and run walle on Kubernetes with the Helm chart, in single or distributed mode, with migrations, upgrades, monitoring and connection sizing.
sidebar:
  order: 4
---

The chart in
[`deploy/helm/walle`](https://github.com/walle-io/walle/tree/main/deploy/helm/walle) runs walle in
one of two modes: `single` (one Deployment with every role, one replica) and `distributed` (a
Deployment per role: `reader`, `worker` and `api`). It brings no database: you provide the
databases, a Secret and the config. Every value is on the [values reference](/walle/deployment/helm-values/).

For the plain manifests the chart replaces, see [Kubernetes](/walle/deployment/kubernetes/).

Resources are named `<fullname>-…`. The full name is `fullnameOverride` when set, else the release
name when it already contains `walle`, else `<release>-walle`. For `helm install walle` it is
`walle`; for `helm install prod` it is `prod-walle`. Where this page says `<fullname>`, use yours.
The commands below pass `--namespace <ns>`; leave it out when you install into your current
namespace.

## Install

There is no release yet, so install from a checkout of the repository. The chart's default image
tag is its version (`0.0.1`), which no image has until the first release, so name a tag that exists:

```bash
helm install walle ./deploy/helm/walle -f my-values.yaml --set image.tag=edge
```

`edge` is the image CI builds from `main`. The chart's `appVersion` equals the workspace version, and
CI checks that, so after a release the default tag is that release's image.

After the first release the chart is also pushed to GitHub's container registry, next to the image:

```bash
helm install walle oci://ghcr.io/walle-io/charts/walle --version <version> -f my-values.yaml
```

Like the image, a chart pushed from a public repository is signed with keyless
[cosign](https://docs.sigstore.dev/cosign/) (see [Verifying the image](/walle/deployment/docker/#verifying-the-image)).
Verify the chart by its digest (the one the release workflow's `helm push` prints):

```bash
cosign verify ghcr.io/walle-io/charts/walle@<digest> \
  --certificate-identity-regexp '^https://github.com/walle-io/walle/\.github/workflows/release\.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The chart is signed by the `release` workflow only. `helm install` needs Helm 3.8 or later and a
cluster at Kubernetes 1.28 or later.

## Before you install

- **The databases.** Prepare the source and the system DB as the
  [installation](/walle/getting-started/installation/#what-the-databases-need) page describes, and
  check the config with [`walle check --connect`](/walle/reference/cli/#walle-check).
- **A Secret.** Secrets reach the pods only as environment variables, which the config references
  as `${NAME}`. Create a Secret whose keys are those variable names and name it in
  `secrets.existingSecret`; the chart loads it with `envFrom`:

  ```bash
  kubectl create secret generic walle \
    --from-literal=WALLE_SYSTEM_DB='postgres://…' \
    --from-literal=WALLE_SOURCE_DB='postgres://…' \
    --from-literal=WALLE_API_TOKEN_OPS='$argon2id$…' \
    --from-literal=WALLE_API_SESSION_KEY='…'
  ```

  The token hash comes from [`walle token create`](/walle/reference/cli/#walle-token-create) and
  the session key from [`walle session-key`](/walle/reference/cli/#walle-session-key). For other
  key names use `extraEnv` (a `secretKeyRef` per variable), and for a Secret from an external
  secrets operator use `extraEnvFrom`. `secrets.create` with `secrets.env` makes a Secret from the
  values, for development only: the values then sit in the release history. A change to an
  existing Secret does not restart the pods; roll them yourself (`kubectl rollout restart`).
- **A values file** with the config, as below.

## The config

`config` is `walle.yaml` written as values; `configYaml` is the same as text, which reuses an
existing file as it is:

```bash
helm install walle ./deploy/helm/walle --set-file configYaml=walle.yaml \
  --set secrets.existingSecret=walle --set image.tag=edge
```

Set one of the two, not both. A values file with the config inline:

```yaml
# my-values.yaml
secrets:
  existingSecret: walle
config:
  system_db: ${WALLE_SYSTEM_DB}
  sources:
    - id: main
      kind: postgres
      connection: ${WALLE_SOURCE_DB}
      publication: walle_pub
  pipelines:
    - id: orders-to-hook
      source: main
      sink:
        kind: webhook
        delivery: at_least_once
        config:
          url: https://example.com/hooks/walle
  api:
    auth:
      methods: [ tokens ]
      tokens:
        - id: ops
          hash: ${WALLE_API_TOKEN_OPS}
          role: operator
    session:
      key: ${WALLE_API_SESSION_KEY}
```

The chart sets a few keys itself, because its own resources depend on them: `cluster.mode` (from
`mode`), `admin.enabled` and `admin.listen` (the probes and monitors), `api.listen` (the Service
port), `shutdown_timeout` (from `shutdownTimeoutSeconds`) and `telemetry.prometheus` (on when a
monitor is enabled). A config that sets one of them to another value fails the render and names the
value to use. Other `cluster` and `telemetry` keys (`lease_ttl`, `otlp`, ...) stay yours. The
config goes to a ConfigMap mounted at `/etc/walle`, and a change to it rolls the pods. See the
[configuration reference](/walle/reference/configuration/) for every key.

## Single and distributed

`mode: single` (the default) renders one Deployment with `--roles=all`, one replica and
`Recreate`, so two processes never overlap. Migrations are `auto` (the process applies them when it
starts). This is the layout to start with. With `sqlite.enabled` the system DB is a SQLite file on
a `ReadWriteOnce` volume, so walle needs no Postgres of its own: see
[Single-container mode](/walle/deployment/single-container/#helm).

`mode: distributed` renders a Deployment per role, with `cluster.mode: distributed` in the config
(see [Scaling out](/walle/concepts/scaling/)):

| Role     | Default replicas | Scales                                                                               |
| -------- | ---------------- | ------------------------------------------------------------------------------------ |
| `reader` | 2                | for availability, not speed: one leads each source and the others stand by           |
| `worker` | 2                | up to `log.partitions` (default 16); more replicas than partitions stand idle        |
| `api`    | 2                | freely, behind the one Service (roles `api,ui`; set `api.roles: api` to drop the UI) |

All three roll with `RollingUpdate` (`rollingUpdate.maxSurge: 1`, `maxUnavailable: 0`), have a
PodDisruptionBudget (`maxUnavailable: 1`) and spread over nodes with a soft topology constraint.
There is no backfiller Deployment: in distributed mode a backfill follows the reader leader.

Rules the chart enforces:

- `worker.replicas` above `log.partitions` only warns in the install notes. The chart reads
  `log.partitions` from the config.
- `worker.autoscaling.maxReplicas` above `log.partitions` fails the render.
- There is no reader autoscaler.

Autoscaling is off by default (`worker.autoscaling.enabled`, `api.autoscaling.enabled`) and scales
on CPU. Treat it with care for workers: they mostly wait on sinks, so CPU is a weak signal, and
every scale event moves partitions between workers (the scale-down window is
`scaleDownStabilizationSeconds`, 300 s). Scaling on lag needs an external metrics adapter, which the
chart leaves to you.

The API Service exposes only the `api` port, as a `ClusterIP` Service. `ingress` and `httpRoute`
(Gateway API) front it, and `networkPolicy` restricts the pods (`apiFrom`, `metricsFrom`, `egress`).
Pods run with the Pod Security Standard "restricted" settings and no service account token.
`resources` are unmeasured defaults (100m CPU, 128 Mi request, 512 Mi limit): size them from the
`walle.process.*` metrics.

## Cloud identities: IRSA and Pod Identity

The [SQS](/walle/sinks/sqs/#credentials) and [SNS](/walle/sinks/sns/#credentials-and-iam) sinks
take AWS credentials from the SDK's default chain, so on EKS a role attached to the pod's
ServiceAccount is all they need. The chart sets `automountServiceAccountToken: false`, and both
mechanisms still work: they inject their own projected token volume.

- **IRSA** (IAM roles for service accounts): annotate the chart's ServiceAccount with the role.

  ```yaml
  serviceAccount:
    annotations:
      eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/walle-sender
  ```

  The role's trust policy names the cluster's OIDC provider and the ServiceAccount
  (`system:serviceaccount:<ns>:<fullname>`).
- **EKS Pod Identity**: no annotation. Create a pod identity association for the ServiceAccount
  (`<fullname>`, or `serviceAccount.name`) and the role with the EKS API or CLI.
- Neither is tested in walle's CI (there is no EKS); the sinks resolve whichever the environment
  provides. Check the result with
  [`walle check --connect`](/walle/reference/cli/#walle-check): its `connect` finding names the
  identity.

As noted under [Migrations](#migrations), the migrate hook Job does not get the ServiceAccount's
annotations; it never calls AWS.

## Migrations

`migrations.strategy` chooses who applies the system DB's migrations (see
[System DB migrations](/walle/operations/migrations/)):

- **`auto`** (the default in single mode): the process applies them when it starts.
- **`hook`** (the default in distributed mode): a `pre-install,pre-upgrade` Job named
  `<fullname>-migrate` runs `walle migrate`, and the pods run with
  `WALLE_SYSTEM_DB_MIGRATIONS=verify`. On a first install the hook creates the schemas before any
  pod starts.
- **`initContainer`**: every pod runs `walle migrate` first, with the same `verify` setting.

With `hook` and `initContainer`, `migrations.requireStopped` (on by default) makes the migration
run `walle migrate --require-stopped`: while migrations are pending and any walle process has sent
a heartbeat in the last 30 seconds, it applies nothing and fails. Old and new versions must not
share a changing schema, and Helm runs the hook while the old pods still run, so the flag stops an
upgrade that would otherwise migrate under them. With nothing pending the flag does nothing, so an
upgrade within a version and a config change are not affected. The upgrade procedure below is
built around it.

The hook Job retries `migrations.job.backoffLimit` times (3) within
`migrations.job.activeDeadlineSeconds` (600). Helm runs pre-install hooks before it creates the
release's own ConfigMap and Secret, so the Job reads its own copies of them: `<fullname>-migrate`
(a ConfigMap, and a Secret when `secrets.create` is set). Helm deletes them when the hook
succeeds. A failed hook leaves them behind with the failed Job; the next install or upgrade
replaces them, or delete them by hand:

```bash
kubectl delete job,configmap,secret --ignore-not-found --namespace <ns> <fullname>-migrate
```

Helm waits for the hook only as long as `--timeout` (5 minutes by default), which is shorter than
`activeDeadlineSeconds`. A migration that runs longer fails the release while the Job keeps running,
and a retry deletes the running Job (`before-hook-creation`). Pass `--timeout` above the expected
migration time and above `migrations.job.activeDeadlineSeconds`, for example `--timeout 15m`.

The hook Job runs as the namespace's `default` ServiceAccount when `serviceAccount.create` is set,
because the chart's ServiceAccount does not exist yet on a first install. Cloud identities set on
`serviceAccount.annotations` therefore do not reach the Job. If the Job needs one, create the
ServiceAccount yourself and set `serviceAccount.create: false` and `serviceAccount.name`; the Job
then runs as it. The Job's pod gets `podLabels` and `podAnnotations` like the Deployments' pods;
`migrations.job.podAnnotations` adds Job-only annotations (for example
`sidecar.istio.io/inject: "false"` in a service mesh, where an injected sidecar keeps the Job from
completing).

## Upgrades

**Within a version**, and for a change of values that adds no migration, run a plain
`helm upgrade`. The hook's `walle migrate` finds nothing pending and succeeds. In distributed mode
the rolling update then replaces the pods one at a time; in single mode the `Recreate` Deployment
stops the old pod before it starts the new one.

**To a version that adds migrations**, every walle process must stop first, as the
[upgrade procedure](/walle/operations/migrations/#upgrading-to-a-new-version) says. With the chart:

Pass your values file again at both steps. `--reuse-values` across chart versions keeps the old
stored values and does not merge the new version's defaults. (Helm 3.14 and later, and Helm 4, also
have `--reset-then-reuse-values`, which does; the chart supports Helm 3.8, so the examples use the
file.) From the registry, `--version` picks the chart:

```bash
# 1. Stop every process, on the old chart version so only suspend changes.
helm upgrade walle oci://ghcr.io/walle-io/charts/walle --namespace <ns> --version <old> -f my-values.yaml --set suspend=true

# 2. Wait until no walle pod remains (Helm returns before the pods finish their graceful stop).
kubectl wait --namespace <ns> --for=delete pod -l app.kubernetes.io/name=walle,app.kubernetes.io/instance=walle --timeout=120s

# 3. Back up the system DB now. It starts only once step 2 returned.

# 4. Upgrade to the new version and start again.
helm upgrade walle oci://ghcr.io/walle-io/charts/walle --namespace <ns> --version <new> -f my-values.yaml --set suspend=false
```

From a checkout, `--version` is ignored for a chart directory; check out the revisions instead:

```bash
git checkout <old-rev>
helm upgrade walle ./deploy/helm/walle --namespace <ns> -f my-values.yaml --set image.tag=<tag> --set suspend=true
# wait, back up, as above
git checkout <new-rev>
helm upgrade walle ./deploy/helm/walle --namespace <ns> -f my-values.yaml --set image.tag=<tag> --set suspend=false
```

The selector in step 2 matches only the release's own pods (use the chart's `nameOverride` and
your release name if you changed them), and only in the namespace you pass: without `--namespace`
for a namespaced install it finds no pods, returns at once and the backup would run while walle
still does. If it finds none, `kubectl wait` says so and returns.
Do not take the backup before it returns: a backup taken while walle runs can miss log entries
whose source changes the slot has already released.

`suspend: true` scales every Deployment to 0. A forgotten suspend is safe with `hook` and `initContainer`: the hook fails, the
Deployments stay untouched, Helm marks the release failed and nothing in the system DB changed.
Run step 1 and try again. With `strategy: initContainer` also suspend, or the rollout waits on init
containers that keep failing while old pods run. Distributed mode with `strategy: auto` has no such guard: the new pods migrate while the old pods
of the rolling update still run, so a forgotten suspend is not safe there. Keep distributed
installs on `hook` (the default) or `initContainer`. With `auto` in single mode the `Recreate`
Deployment already stops the old pod before the new one starts, but the backup step still applies:
suspend first for it too.

**Switching mode** works in place: `helm upgrade -f distributed-values.yaml` from a single release
(or the other way) replaces the Deployment with the new ones. A distributed process waits while a
single one still runs, and the other way round, so the switch converges once the old pods have
stopped. See [Single to distributed, and back](/walle/operations/upgrades/#single-to-distributed-and-back).
The chart's end-to-end test does this switch on kind.

## Monitoring

Prometheus metrics are on the admin port, which is not authenticated, so no Service exposes it by
default. With the Prometheus Operator, enable one of:

- **`metrics.podMonitor.enabled`** (preferred): a PodMonitor scrapes the pods directly and needs no
  Service.
- **`metrics.serviceMonitor.enabled`**: a ServiceMonitor, with a headless `<fullname>-metrics`
  Service that exists only while this is enabled (a ServiceMonitor cannot work without one).

Either one forces `telemetry.prometheus: true` in the config. Both take `interval` and extra
`labels` (for example the `release` label your Prometheus selects on). To limit who can reach the
admin port, set `networkPolicy.enabled` and list the Prometheus pods in `networkPolicy.metricsFrom`.
The probes use the admin port too: `/livez` and `/readyz`. See [Monitoring](/walle/operations/monitoring/#monitors-on-kubernetes).

## Sizing max_connections

Every walle process counts against the system DB's `max_connections`. The
[formula](/walle/operations/tuning/#system-db-connections) adds, per process, the pool of each role
it runs, about 5 outside the pools, 2 more where the API runs, and 3 more in distributed mode. With
`log.partitions: 16` the pools are `reader` 20 (partitions + 4), `worker` 24 (partitions + 8) and
`api` 20 (partitions + 4). At the chart's defaults in distributed mode (2 readers, 2 workers, 2 API
pods):

| Process | Connections         | Pods | Total |
| ------- | ------------------- | ---- | ----- |
| reader  | 20 + 5 + 3 = 28     | 2    | 56    |
| worker  | 24 + 5 + 3 = 32     | 2    | 64    |
| api     | 20 + 5 + 2 + 3 = 30 | 2    | 60    |
| steady  |                     |      | 180   |

During a rollout each role may run `maxSurge` (1) extra pod, so up to 180 + 28 + 32 + 30 = 270. The
hook Job connects before the rollout, while the old pods still run (180), and holds at most 3
connections (a lock and a migration connection) for a short time. Leave room for one killed or
stalled process whose connections the server has not yet closed (the largest, 32): 270 + 32 = 302.
So set `max_connections` to at least 310; Postgres's default of 100 is far too low. The chart's
end-to-end test runs its Postgres with 300. In `single` mode one process with every role holds
20 + 24 + 20 + 5 + 2 = 71 (no distributed extra), plus 3 for the hook Job when you choose it.

These are upper bounds, because pools connect lazily. Raise a pool only with a measurement; lower
`log.partitions` or the replica counts to fit instead of running a pooler in transaction mode,
which breaks `LISTEN`. A different `worker.replicas` or `rollingUpdate.maxSurge` changes the sum:
redo the arithmetic with your values.

## Uninstall

```bash
helm uninstall walle
```

removes the Deployments, the config and the Service. It does not touch the databases. The
replication slot stays on the source and holds WAL until you drop it (`pg_drop_replication_slot`,
derived from the source id, see [`sources[].id`](/walle/reference/configuration/)); the publication
is yours too. The system DB keeps its log, offsets and parked changes, and a new release against
the same system DB and sources resumes from them. To remove walle for good, drop the slot and, if
you want, the system DB's schemas (`walle` and `etl`). A failed upgrade's `<fullname>-migrate`
hook copies are not part of the release: delete leftovers as shown under Migrations.
