# Plan 12b (Helm chart): decisions

Companion to `2026-12-08-helm-chart.md`. Each entry has the question, the choice the plan makes and why. Entries
marked **owner** need the owner's answer before Phase 2; the rest are calls within the brief and the standing
decisions (maintained tools, minimal infrastructure, nothing added to the source DB, no benchmarks on GitHub
runners, no release until the owner says).

Owner items, most important first: **H2** (migration guard and the upgrade procedure, adds a Rust flag), **H11**
(no `ct`), **H5** (no admin Service), **H10** (chart version equals the app version), **H12** (where the kind job
runs).

## H1. Migrations in single mode — call (owner decision on record)

`mode: single` defaults to `migrations.strategy: auto`, as decided in plan 7. With `Recreate`, Kubernetes stops the
old pod before the new one starts, and the new one migrates on start: this is the documented stop-then-migrate
procedure (minus the backup) without a Job. `hook` and `initContainer` stay available in single mode.

## H2. Migrations while old pods still run — **owner**

**Problem.** Helm runs `pre-upgrade` hooks before it changes any Deployment, so the hook's `walle migrate` runs
while every old pod still runs, and a rolling update then runs old and new pods side by side. The site says an
upgrade that adds a migration "follows the stop-everything procedure" (`operations/upgrades.md`). An initContainer
has the same problem (the first new pod migrates while old ones run). Nothing in walle stops it today.

**Recommendation.**
1. Add `walle migrate --require-stopped` (plan Task 1, about 60 lines and 4 Docker tests): when anything is pending
   and any walle instance has a heartbeat younger than `STALE_AFTER` (30 s), apply nothing and exit 1 naming the
   live hostnames. Nothing pending: exit 0, so normal upgrades within a version and config changes are unaffected.
   A graceful stop removes the instance row, so after a scale-down the guard passes at once; a crashed pod's row is
   stale after 30 s, which the Job's `backoffLimit: 3` (10, 20, 40 s retries) covers.
2. The chart passes it by default (`migrations.requireStopped: true`) and adds `suspend: true` (every Deployment at
   0 replicas). The documented Helm upgrade across migrations is: `helm upgrade --version <old> --reuse-values
   --set suspend=true`, back up the system DB, `helm upgrade --version <new> --set suspend=false`. A forgotten
   suspend fails the upgrade cleanly (hook fails, Deployments untouched, release marked failed) instead of
   migrating under running processes.

**Alternatives.** (a) Document only: the default path silently breaks the documented rule. (b) A hook that scales
the Deployments down: needs RBAC and an image with `kubectl`, which the minimal image and the minimal-infra goal
argue against. (c) Detect pending migrations at render time: Helm cannot reach the database (and `lookup` cannot
read it).

**Caveat.** With `initContainer` and `--require-stopped`, a new pod's init container fails while old pods run, and
a rolling update waits on it; the docs say to use `suspend` with that strategy too, and NOTES repeat it.

## H3. Config input — call

`config` (a map: walle.yaml written in the values) or `configYaml` (text: `--set-file configYaml=walle.yaml` reuses
an existing file unchanged); not both. Both are normalized into one dict, chart-owned keys are merged in, and
`toYaml` renders it. `toYaml` keeps integers intact up to 2^53 (it goes through JSON, which prints plain digits),
so the known exponent problem of `{{ .Values.x }}` does not apply; a test pins it.

Chart-owned keys, because the chart's own resources depend on them: `cluster.mode` (from `mode`), `admin.enabled`
and `admin.listen` (probes and monitors), `api.listen` (Service port), `shutdown_timeout` (from
`shutdownTimeoutSeconds`, so the grace period can be computed without parsing humantime in templates) and
`telemetry.prometheus` (forced on when a monitor is enabled). A user value for one of them is accepted only if it
equals the chart's, otherwise the render fails and names the value to use: silent overrides would hide a mismatch.
Other `cluster` keys (`lease_ttl`, ...) and `telemetry` keys stay the user's.

Not offered: `existingConfigMap` (the chart could not check or inject the chart-owned keys; `configYaml` covers the
"I already have a file" case). The walle config JSON Schema is not embedded in `values.schema.json`: it is 2020-12
with `$defs`, Helm 3.8's validator is draft-07, and `${NAME}` strings in non-string fields would fail it. The kind
job runs the real binary on rendered configs instead.

## H4. Secrets — call

Secrets reach pods only as environment variables, which the config references as `${NAME}` (walle refuses to
start on an unset one). `secrets.existingSecret` is loaded with `envFrom`, so its keys are the variable names
(`WALLE_SYSTEM_DB`, `WALLE_SOURCE_DB`, `WALLE_API_TOKEN_OPS`, `WALLE_API_SESSION_KEY`, sink credentials): no
mapping table to keep in sync. `extraEnv` (e.g. `secretKeyRef` with other key names) and `extraEnvFrom` (e.g. a
Secret made by an external secrets operator) cover the rest. `secrets.create: true` makes a Secret from
`secrets.env` for development; the docs warn that the values then sit in the release history (itself a Secret).
A render with no secret source at all fails, since `system_db` must come from one. `checksum/secret` rolls pods only
for a chart-created Secret; a change to an existing Secret needs a rollout (documented; `podAnnotations` or a
reloader are the user's choice).

## H5. No admin Service — **owner** (deviates from the brief)

The brief lists "the admin Service for metrics only, kept internal". The site and the example manifests say no
Service exposes the admin port because `/livez`, `/readyz` and `/metrics` are unauthenticated. Recommendation: keep
that. `metrics.podMonitor` scrapes pods directly and needs no Service (preferred, and what the docs show first);
`metrics.serviceMonitor` creates a headless `<fullname>-metrics` Service (`clusterIP: None`) only while it is
enabled, because a ServiceMonitor cannot work without one. `networkPolicy.metricsFrom` can restrict the admin port to
the Prometheus namespace.

## H6. Probes — call (deviates from the brief on the startup probe)

Liveness `/livez` (period 10 s, 3 failures), readiness `/readyz` (period 5 s), HTTP on the `admin` port (the image
has no shell; `walle health` exists for exec probes but HTTP needs no process spawn). The startup probe is in the
values but **off** by default: the admin listener binds before walle connects or migrates (`main.rs`), so `/livez`
answers at once and a startup probe would not protect anything; a slow migration lock wait (up to 120 s) is visible
on `/readyz`, which only gates traffic. Readiness in distributed mode is not leadership (a standby is ready), so
rolling updates are not blocked by standbys.

## H7. No backfiller Deployment — call (deviates from the brief's "optionally backfiller")

Plan 12a D7: backfills follow the reader leader, and `--roles=backfiller` adds nothing in distributed mode. A
backfiller Deployment would be idle pods. The `api` role block takes `roles` (`api,ui` by default) for users who
want the API without the UI.

## H8. Rollout, disruption and placement — call

`RollingUpdate` with `maxSurge: 1, maxUnavailable: 0` for every distributed role (the examples use 1/1; 0
unavailable keeps the reader standby up while the new pod starts). A PDB per role with `maxUnavailable: 1`; none in
single mode (one replica, `Recreate`). Default `topologySpreadConstraints` per role over `kubernetes.io/hostname`,
`maxSkew: 1`, `ScheduleAnyway`, `matchLabelKeys: [pod-template-hash]` (so a rollout's surge pod is counted
correctly; beta and on by default since 1.27, hence `kubeVersion >= 1.28`). No hard pod anti-affinity: on a small
cluster it would leave pods pending; `affinity` is a value. Grace period `shutdownTimeoutSeconds + 15` (40 s at the
default, as in the examples), validated `>= + 10`.

## H9. Autoscaling — call

Off by default. Worker: CPU, `scaleDownStabilizationSeconds: 300` (every scale event moves partitions), and the render
fails when `maxReplicas` exceeds `log.partitions` (the chart reads it from the config, default 16); plain replicas
above it only warn in NOTES. API: CPU. No reader HPA (one reader leads a source; more is availability, not speed).
CPU is a weak signal for walle's workers (they wait on sinks); lag-based scaling needs an external metrics adapter
and is left to users (docs).

## H10. Chart version — **owner**

Chart `version` and `appVersion` equal the workspace version (now `0.0.1`), checked in CI (`check.sh`) and in the
release `version` job, so a release bump changes three lines that cannot drift. The default image tag is the
appVersion, which exists for every release because the chart job runs after the image job. Before the first
release `0.0.1` has no image, so the docs install from source with `--set image.tag=edge`. A separate chart version
(chart-only fixes without an app release) can come later; at alpha one release train is simpler.

## H11. Test tooling, and no `ct` — **owner** (deviates from the brief's `ct install`)

- `helm lint --strict` on Helm 3.8.2 (the floor) and the newest 4.x, over every `ci/*-values.yaml`.
- `helm-unittest` (maintained, the common choice) for template tests: about 60 cases in Tasks 2 to 5.
- `kubeconform -strict` (already pinned in CI) on `helm template` for each values file × Kubernetes 1.28 and the
  newest schemas, with CRD schemas for PodMonitor, ServiceMonitor and HTTPRoute from the datreeio CRDs-catalog at a
  pinned commit.
- `helm-docs` for the values reference with a drift check (H15).
- All of it in one script, `deploy/helm/check.sh`, from pinned Docker images (the repo's pattern for kubeconform,
  actionlint, gitleaks), run by `just helm-check` and the CI job `helm`.

**No `chart-testing` (`ct`).** `ct lint` wants a chart version bump on every chart change (conflicts with H10) and
otherwise wraps `helm lint` and yamllint; `ct install` installs each `ci/*-values.yaml` and runs `helm test`, but the
assertions that matter (a change reaches the receiver, failover, an in-place mode switch, a config roll) need
`kubectl exec` and ordering across upgrades, which a `helm test` pod cannot do (the walle image has no shell). A
plain `e2e.sh` with `helm install/upgrade --wait` (mirroring `deploy/compose/smoke.sh`) does all of it with one tool
fewer. `helm/kind-action` is still used to get kind.

## H12. Where the kind job runs — **owner**

In `docker.yml`, as job `helm-e2e` after the `image` job, reusing its image via an artifact: a cold Rust image build is
about 25 minutes, so building it again for the chart would dominate. `docker.yml` already runs on PRs touching the
image or `deploy/**` (the chart lives there), weekly and on dispatch, so every chart PR is tested end to end without
adding a build. The e2e itself is estimated at 6 to 9 minutes (kind create, two installs, a failover bounded by
`lease_ttl: 6s`); Phase 2 measures it. If it exceeds about 10 minutes, it moves to a weekly-and-dispatch-only
trigger, per the brief. It does not run on `main` pushes (`edge.yml` builds there and has no kind job); adding it
would mean a second image build per merge.

## H13. Fixtures and dependencies — call

The chart has no dependencies: no bundled Postgres (users bring their databases; minimal infrastructure). The e2e
fixtures are plain manifests: `postgres:17` with `wal_level=logical` and `max_connections=300` running the
documented source setup (`deploy/compose/init/01-source.sql`, nothing more on the source), and the compose
receiver (`python:3.14-alpine` + `receiver.py`), both pinned by digest. No third-party Postgres chart.

## H14. `site/examples/k8s` stays raw — call

The raw manifests are documentation for `kubectl apply` users: commented, short, and already kubeconform-checked.
Generating them from the chart would fill them with Helm labels and checksum annotations and couple their review to
template changes. They stay, and `kubernetes.mdx` points to the chart for production.

## H15. Values reference — call

helm-docs generates `deploy/helm/walle/README.md` (shown by registries) and the site page
`deployment/helm-values.md` (a second template with Starlight frontmatter) from `# --` comments in `values.yaml`;
`check.sh` regenerates into a temp dir and fails on a diff. helm-docs is the most used generator; its release cadence
is slow, which matters little for a doc generator pinned by digest.

## H16. Publishing — call (on release tags only, nothing now)

`release.yml` job `chart` after `image`: `helm package`, `helm push oci://ghcr.io/walle-io/charts` with
`GITHUB_TOKEN` (`packages: write`), keyless `cosign sign` of the pushed digest under the same public-repository gate
as the image, and the `.tgz` attached to the draft release. The first push creates the `charts/walle` package in
GHCR, whose visibility the owner sets once (as for the image).

## H17. Resource defaults — call (unmeasured)

`requests: {cpu: 100m, memory: 128Mi}`, `limits: {memory: 512Mi}`, no CPU limit (throttling hurts latency more
than it protects). No measurement backs these (no benchmarks on runners; the scale-out bench is deferred); the docs
say to size from `walle.process.*` metrics. Per role overrides exist.

## H18. Security defaults — call

Pod Security Standard "restricted": uid and gid 65532, `runAsNonRoot`, seccomp `RuntimeDefault`, read-only root,
no privilege escalation, capabilities drop `ALL`, `automountServiceAccountToken: false` (walle never calls the
Kubernetes API). A ServiceAccount is created so users can attach cloud identities (`serviceAccount.annotations`).
`extraVolumes`/`extraVolumeMounts` cover `api.tls` certificates and CA bundles for sinks.

## Open questions with no default the plan can pick

None beyond the owner items above. If the owner rejects H2, Task 1 is dropped, `migrations.requireStopped` is
removed, and the docs describe the suspend procedure as the only safe path.
