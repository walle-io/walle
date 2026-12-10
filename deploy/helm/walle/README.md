# walle

![Version: 0.0.1](https://img.shields.io/badge/Version-0.0.1-informational?style=flat-square) ![Type: application](https://img.shields.io/badge/Type-application-informational?style=flat-square) ![AppVersion: 0.0.1](https://img.shields.io/badge/AppVersion-0.0.1-informational?style=flat-square)

Postgres change data capture to webhooks, queues and streams, with per-sink delivery guarantees and horizontal scale-out.

walle is a change-data-capture tool: it streams a source database's changes to sinks (webhooks, Kafka,
NATS and more) with a durable log in between. This chart runs it on Kubernetes in one of two modes:
`single` (one Deployment with every role) and `distributed` (a Deployment per role, `reader`, `worker`
and `api`, with leader election between replicas).

## Requirements

Kubernetes: `>=1.28.0-0`

## Install

The chart is not published to a registry yet. From a checkout of the repository:

```sh
helm install walle deploy/helm/walle \
  --set-file configYaml=walle.yaml \
  --set secrets.existingSecret=walle \
  --set image.tag=edge
```

The chart's default image tag is its version (`0.0.1`), which no image has until the first release,
so name a tag that exists: `edge` is the image CI builds from `main`.

`secrets.existingSecret` names a Secret whose keys are environment variables (`WALLE_SYSTEM_DB` and
the ones `walle.yaml` references as `${NAME}`). Secrets never go into the config.

The guide to the chart (modes, migrations, upgrades, exposure and monitoring) is on the documentation
site: <https://walle-io.github.io/walle/deployment/helm/>.

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| affinity | object | `{}` | Pod affinity. |
| api.autoscaling.enabled | bool | `false` | A CPU HorizontalPodAutoscaler for the API. |
| api.autoscaling.maxReplicas | int | `6` | Its maximum replicas. |
| api.autoscaling.minReplicas | int | `2` | Its minimum replicas. |
| api.autoscaling.targetCPUUtilizationPercentage | int | `70` | Its CPU target. |
| api.pdb.enabled | bool | `true` | A PodDisruptionBudget for the API. |
| api.pdb.maxUnavailable | int | `1` | Its maxUnavailable. |
| api.replicas | int | `2` | API replicas. |
| api.roles | string | `"api,ui"` | The `--roles` of the api Deployment (`api` alone drops the web UI). |
| config | object | `{}` | walle.yaml as a map (system_db, sources, pipelines, api, ...). Secrets stay out of it: reference them as `${NAME}` and provide NAME through `secrets`, `extraEnv` or `extraEnvFrom`. |
| configYaml | string | `""` | The same as text, e.g. `--set-file configYaml=walle.yaml`. Set `config` or `configYaml`, not both. |
| extraEnv | list | `[]` | Extra container env entries, e.g. `valueFrom.secretKeyRef` with other key names. |
| extraEnvFrom | list | `[]` | Extra `envFrom` sources, e.g. a Secret made by an external secrets operator. |
| extraVolumeMounts | list | `[]` | Extra container volume mounts. |
| extraVolumes | list | `[]` | Extra pod volumes. |
| fullnameOverride | string | `""` | Overrides the full resource name prefix. |
| httpRoute.annotations | object | `{}` | Its annotations. |
| httpRoute.enabled | bool | `false` | A Gateway API HTTPRoute for the API Service. |
| httpRoute.hostnames | list | `[]` | Its hostnames. |
| httpRoute.parentRefs | list | `[]` | Its parent Gateways. |
| image.digest | string | `""` | Image digest (`sha256:...`); when set it wins over the tag. |
| image.pullPolicy | string | `"IfNotPresent"` | Image pull policy. |
| image.repository | string | `"ghcr.io/walle-io/walle"` | The walle image. |
| image.tag | string | `""` | Image tag; empty means the chart's appVersion. |
| imagePullSecrets | list | `[]` | Secrets for pulling the image. |
| ingress.annotations | object | `{}` | Its annotations. |
| ingress.className | string | `""` | Its class. |
| ingress.enabled | bool | `false` | An Ingress for the API Service. |
| ingress.hosts | list | `[]` | Its hosts. |
| ingress.tls | list | `[]` | Its TLS entries. |
| livenessProbe | object | `{"failureThreshold":3,"httpGet":{"path":"/livez","port":"admin"},"periodSeconds":10}` | Liveness probe on the admin port. |
| logFormat | string | `"json"` | `WALLE_LOG_FORMAT`. |
| logLevel | string | `"info"` | `WALLE_LOG`. |
| metrics.podMonitor.enabled | bool | `false` | A PodMonitor scraping the admin port (forces `telemetry.prometheus: true`). |
| metrics.podMonitor.interval | string | `"30s"` | Its scrape interval. |
| metrics.podMonitor.labels | object | `{}` | Its extra labels. |
| metrics.serviceMonitor.enabled | bool | `false` | A ServiceMonitor with a headless `<fullname>-metrics` Service (forces `telemetry.prometheus: true`). |
| metrics.serviceMonitor.interval | string | `"30s"` | Its scrape interval. |
| metrics.serviceMonitor.labels | object | `{}` | Its extra labels. |
| migrations.job.activeDeadlineSeconds | int | `600` | Deadline of the migration Job, in seconds. |
| migrations.job.annotations | object | `{}` | Extra annotations on the migration Job. |
| migrations.job.backoffLimit | int | `3` | Retries of the migration Job. |
| migrations.job.podAnnotations | object | `{}` | Extra annotations on the migration Job's pod, merged over `podAnnotations` (for example `sidecar.istio.io/inject: "false"`, which the Job needs in a mesh to complete). The Job's pod also gets `podLabels`. |
| migrations.job.resources | object | `{}` | Resources of the migration Job. |
| migrations.requireStopped | bool | `true` | The hook Job and init container refuse to migrate while any instance runs (`walle migrate` with `require-stopped`). |
| migrations.strategy | string | `""` | `hook`, `initContainer` or `auto`; empty means `auto` in single mode and `hook` in distributed mode. |
| mode | string | `"single"` | `single`: one Deployment with every role (`--roles=all`, one replica, `Recreate`). `distributed`: one Deployment per role (`reader`, `worker`, `api`) with `cluster.mode: distributed`. |
| nameOverride | string | `""` | Overrides the chart name in resource names and labels. |
| networkPolicy.apiFrom | list | `[]` | Peers allowed to the API port. |
| networkPolicy.egress | list | `[]` | Egress rules. |
| networkPolicy.enabled | bool | `false` | A NetworkPolicy for the pods. |
| networkPolicy.metricsFrom | list | `[]` | Peers allowed to the admin port. |
| nodeSelector | object | `{}` | Pod node selector. |
| podAnnotations | object | `{}` | Extra pod annotations. |
| podLabels | object | `{}` | Extra pod labels. |
| podSecurityContext | object | `{"runAsGroup":65532,"runAsNonRoot":true,"runAsUser":65532,"seccompProfile":{"type":"RuntimeDefault"}}` | The pod security context (Pod Security Standard "restricted"). |
| ports.admin | int | `9464` | The admin listener (`/livez`, `/readyz`, `/metrics`); never exposed by a Service. |
| ports.api | int | `8464` | The management API and web UI listener (used when `config.api` is set). |
| priorityClassName | string | `""` | Pod priority class. |
| reader.pdb.enabled | bool | `true` | A PodDisruptionBudget for the readers. |
| reader.pdb.maxUnavailable | int | `1` | Its maxUnavailable. |
| reader.replicas | int | `2` | Reader replicas (one leads each source, the others stand by). |
| readinessProbe | object | `{"failureThreshold":3,"httpGet":{"path":"/readyz","port":"admin"},"periodSeconds":5}` | Readiness probe on the admin port. |
| resources | object | `{"limits":{"memory":"512Mi"},"requests":{"cpu":"100m","memory":"128Mi"}}` | Container resources (unmeasured defaults; size from the `walle.process.*` metrics). |
| rollingUpdate.maxSurge | int | `1` | Extra pods allowed during a rollout. |
| rollingUpdate.maxUnavailable | int | `0` | Pods that may be unavailable during a rollout. |
| secrets.create | bool | `false` | Create a Secret from `secrets.env` (development only: the values sit in the release history). |
| secrets.env | object | `{}` | Env var names to values for the chart-created Secret. |
| secrets.existingSecret | string | `""` | An existing Secret loaded with `envFrom`: its keys are env var names (`WALLE_SYSTEM_DB`, ...). |
| securityContext | object | `{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]},"readOnlyRootFilesystem":true}` | The container security context. |
| service.annotations | object | `{}` | The API Service annotations. |
| service.port | int | `8464` | The API Service port. |
| service.type | string | `"ClusterIP"` | The API Service type (it exposes only the `api` port). |
| serviceAccount.annotations | object | `{}` | Its annotations, e.g. a cloud identity (`eks.amazonaws.com/role-arn` for IRSA, so the SQS and SNS sinks find AWS credentials). |
| serviceAccount.create | bool | `true` | Create a ServiceAccount (its token is never mounted). |
| serviceAccount.name | string | `""` | Its name; empty means the full name. |
| shutdownTimeoutSeconds | int | `25` | How long a stop may take, in seconds; rendered as the config's `shutdown_timeout`. |
| single | object | `{}` | Overrides of the pod defaults for the single Deployment. |
| sqlite.enabled | bool | `false` | Keep the system DB in a SQLite file on a volume mounted at `/var/lib/walle` (`WALLE_SYSTEM_DB=sqlite:///var/lib/walle/walle.db`; `config.system_db` defaults to `${WALLE_SYSTEM_DB}`). Needs `mode: single` (one replica, `Recreate`) and `migrations.strategy` `auto` or empty: `walle run` migrates the file under its data-file lock. |
| sqlite.persistence.existingClaim | string | `""` | An existing PersistentVolumeClaim to mount instead (the chart then creates none). SQLite WAL needs local or block storage: it is not safe on network filesystems (NFS, SMB, some CSI drivers). |
| sqlite.persistence.size | string | `"1Gi"` | Size of the ReadWriteOnce PersistentVolumeClaim the chart creates. `helm uninstall` keeps that claim and a reinstall with the same release name and namespace adopts it; `kubectl delete pvc <fullname>-sqlite` discards the system DB. |
| sqlite.persistence.storageClass | string | `""` | Its storage class; empty means the cluster default. SQLite WAL needs local or block storage: it is not safe on network filesystems (NFS, SMB, some CSI drivers). |
| startupProbe | object | `{"enabled":false,"failureThreshold":30,"httpGet":{"path":"/livez","port":"admin"},"periodSeconds":2}` | Startup probe; off by default (the admin listener answers before walle connects). |
| suspend | bool | `false` | Scale every Deployment to 0 replicas (the upgrade procedure for pending migrations). |
| terminationGracePeriodSeconds | int | `shutdownTimeoutSeconds + 15` | The pods' grace period in seconds. Must be at least `shutdownTimeoutSeconds + 10`. |
| tolerations | list | `[]` | Pod tolerations. |
| topologySpreadConstraints | list | `[]` | Pod topology spread; empty means the chart default (hostname, maxSkew 1, ScheduleAnyway, matchLabelKeys pod-template-hash). |
| worker.autoscaling.enabled | bool | `false` | A CPU HorizontalPodAutoscaler for the workers. |
| worker.autoscaling.maxReplicas | int | `4` | Its maximum replicas (at most `log.partitions`). |
| worker.autoscaling.minReplicas | int | `2` | Its minimum replicas. |
| worker.autoscaling.scaleDownStabilizationSeconds | int | `300` | Its scale-down stabilization window (every scale event moves partitions). |
| worker.autoscaling.targetCPUUtilizationPercentage | int | `70` | Its CPU target. |
| worker.pdb.enabled | bool | `true` | A PodDisruptionBudget for the workers. |
| worker.pdb.maxUnavailable | int | `1` | Its maxUnavailable. |
| worker.replicas | int | `2` | Worker replicas (at most `log.partitions` do work). |
