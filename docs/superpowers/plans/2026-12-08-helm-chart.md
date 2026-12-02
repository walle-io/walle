# walle Helm Chart (plan 12b) Implementation Plan

> **Revision 1 (owner approval, 2026-12-02):** "Approve my picks": H2 (`--require-stopped` plus `suspend`), H5 (no
> admin Service), H10 (chart version = workspace version), H11 (no `ct`), H12 (kind job in `docker.yml`, measured,
> weekly-only past about 10 minutes) and the refinements (no backfiller Deployment, startup probe off, the HPA cap,
> raw `site/examples/k8s`) are approved as written. Phase 2 executes with subagent-driven development and stops
> before merging. Nothing is published.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `helm install walle oci://ghcr.io/walle-io/charts/walle` (after the first release; `./deploy/helm/walle` until then) runs either one `--roles=all` pod (`mode: single`) or a role-split, highly available release (`mode: distributed`), with migrations run once per install or upgrade, secrets only by reference, and the chart tested in CI down to a change reaching a webhook through a reader failover on kind.

**Architecture:** One chart, `deploy/helm/walle`, no dependencies and no CRDs of its own. The walle config comes from values (`config` as a map or `configYaml` as text), is normalized into one dict, gets the chart-owned keys (`cluster.mode`, `admin.listen`, `api.listen`, `shutdown_timeout`, `telemetry.prometheus`) merged in after a conflict check, and is rendered into one ConfigMap that every pod mounts. Secrets reach the pods only as environment variables (`envFrom` an existing or chart-created Secret, plus `extraEnv`/`extraEnvFrom`), which the config references as `${NAME}`. One shared pod template (`walle.pod`) renders the single Deployment and the three role Deployments (reader, worker, api); a `pre-install,pre-upgrade` hook Job runs `walle migrate --require-stopped` with the same env and its own hook copy of the config. CI checks the chart statically on every PR (one script, pinned images) and end to end on kind in `docker.yml`, reusing the image that workflow already builds. `release.yml` packages, pushes and signs the chart on release tags only.

**Tech Stack:** Helm chart `apiVersion: v2` (Helm 3.8+ and 4.x), Kubernetes 1.28+, helm-unittest, kubeconform (already pinned in CI), helm-docs, kind via `helm/kind-action`, cosign (already in `release.yml`). One small Rust change (Task 1: a flag on `walle migrate`) in the existing workspace (Rust 1.100, MSRV 1.95, edition 2024). No new crate.

**Spec:** the plan 12b brief from the coordinating session (scope list: chart location and modes, config and secrets, migrations, probes and services, docs and examples, CI, publishing), the "12b (outline)" section of `2026-12-06-distributed-mode.md`, D7 and D9 of `2026-12-06-distributed-mode-decisions.md`, and the decisions file of this plan. Also read:
- `HANDOFF.md`: "Packaging (plan 7)" (admin listener, shutdown, migrations, image, workflows, the Helm design note), "Distributed mode (plan 12a)" (readiness is not leadership, +3 connections, mode guard), "Delivery fencing (plan 12a-F)".
- Code: `crates/bin/walle/src/{cli.rs,migrate.rs,main.rs,config.rs}` (config interpolation fails on an unset `${NAME}`; `deny_unknown_fields`; the admin listener binds before migrations), `crates/core/src/instances.rs` (`STALE_AFTER` = 30 s), `crates/log-sql/src/instances.rs`.
- Docs and examples: `site/src/content/docs/deployment/{kubernetes.mdx,helm.md}`, `site/src/content/docs/operations/{migrations.md,upgrades.md,tuning.md,monitoring.md}`, `site/examples/k8s/*`, `deploy/compose/{init/01-source.sql,receiver.py,smoke.sh}`.
- Workflows: `.github/workflows/{ci.yml,docker.yml,release.yml,edge.yml}`, `justfile`.

## Global Constraints

- Chart at `deploy/helm/walle`, `apiVersion: v2`, `kubeVersion: ">=1.28.0-0"`. Templates use only functions Helm 3.8.0 has (no `lookup`, no `toToml`-era additions); `values.schema.json` is JSON Schema draft-07 so Helm 3 and 4 both validate it.
- Chart `version` and `appVersion` equal the workspace version (`Cargo.toml` `[workspace.package] version`, now `0.0.1`); CI fails when they differ (H10). No version bump, no tag, nothing published. Publishing code runs on release tags only.
- **Nothing is added to a source database.** The e2e fixtures run the documented source setup (`deploy/compose/init/01-source.sql`), as compose does.
- Secrets never go into a ConfigMap or into a rendered config. A chart-created Secret exists only when `secrets.create: true`.
- Pods: uid/gid 65532, `runAsNonRoot`, `readOnlyRootFilesystem`, `allowPrivilegeEscalation: false`, capabilities drop `ALL`, seccomp `RuntimeDefault`, `automountServiceAccountToken: false` (Pod Security Standard "restricted").
- The admin port (9464) is never in a Service that selects all traffic: it is unauthenticated (H5). The API Service exposes only the `api` port.
- `terminationGracePeriodSeconds >= shutdownTimeoutSeconds + 10`; default `shutdownTimeoutSeconds: 25`, grace `40`.
- Owner decision on migrations: distributed default `migrations.strategy: hook` (pods on `WALLE_SYSTEM_DB_MIGRATIONS=verify`), `initContainer` and `auto` as values; single default `auto`.
- Tools pinned by version and digest (Docker images) or by release tag (GitHub Actions, matching the repo's convention). Prefer maintained tools over custom scripts. No benchmarks on GitHub runners.
- Commits use the repo's configured noreply email and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never reference other organizations or unrelated projects.
- Docs go to the site (`site/src/content/docs/`); the README gets at most one line.
- `just ci`, `just docs-check`, `just lint-actions` and the new `just helm-check` stay green after every task.

## Review Focus

1. **An upgrade that adds a migration while old pods run.** Helm runs the pre-upgrade hook before it touches the Deployments, so `walle migrate` would change the schema under running old processes, which the documented procedure forbids (stop everything first). Expected: the hook refuses (`--require-stopped`), the upgrade fails with nothing changed, and the message names `suspend=true`. Tests: `migrate_require_stopped_refuses_pending_with_live_instance` (Task 1), `hook job runs migrate --require-stopped` (Task 4).
2. **The pre-install hook runs before the release's ConfigMap and Secret exist, and with a different environment than the pods.** Expected: the Job mounts a hook copy of the config, gets exactly the pods' environment (same `envFrom`, `extraEnv`, `extraEnvFrom`), and a first install with a chart-created Secret works. Tests: `hook resources carry hook annotations and weights`, `job env equals pod env` (Task 4), first install of the e2e (Task 7).
3. **A user config that sets a chart-owned key differently** (`cluster.mode: single` with `mode: distributed`, `admin.enabled: false`, another `admin.listen`, a `shutdown_timeout`). Expected: the render fails with a message naming the value to use. Tests: `fails when config.cluster.mode conflicts with mode` and siblings (Task 2).
4. **Switching `mode` with `helm upgrade`.** The single pod and the new distributed pods overlap for a moment; the mode guard makes the distributed ones exit until the single one is gone. Expected: the release converges without manual steps and nothing is lost. Test: the e2e upgrades single to distributed in place and asserts delivery before and after (Task 7).
5. **Scaling workers past `log.partitions`.** Expected: an HPA `maxReplicas` above the partition count fails the render; plain `worker.replicas` above it renders with a NOTES warning (extra workers only stand by). Tests: `fails when worker autoscaling maxReplicas exceeds log.partitions`, `notes warn when worker replicas exceed log.partitions` (Task 3).

---

## File Structure

```
deploy/helm/walle/
  Chart.yaml                  name walle, type application, version/appVersion = workspace version, kubeVersion
  values.yaml                 every value, helm-docs `# --` comments (the interface below)
  values.schema.json          draft-07 schema of the chart values (config is an object, opaque)
  README.md.gotmpl            helm-docs template; README.md is generated (H15)
  README.md                   generated
  .helmignore                 excludes tests/, ci/, README.md.gotmpl
  templates/
    _helpers.tpl              names, labels, image, serviceAccountName
    _config.tpl               walle.configDict, walle.configYaml, walle.partitions, conflict checks
    _pod.tpl                  walle.pod (the pod template shared by every Deployment), walle.env
    configmap.yaml            walle.yaml
    secret.yaml               only with secrets.create
    serviceaccount.yaml
    deployment-single.yaml    mode: single
    deployments.yaml          mode: distributed, one per role (reader, worker, api)
    pdb.yaml                  distributed roles
    hpa.yaml                  worker and api, when enabled
    service.yaml              API Service
    ingress.yaml              optional
    httproute.yaml            optional (Gateway API v1)
    metrics-service.yaml      headless, only for the ServiceMonitor
    podmonitor.yaml           optional
    servicemonitor.yaml       optional
    networkpolicy.yaml        optional
    migrate-hook-config.yaml  hook copies of the ConfigMap (and of the Secret when created)
    migrate-job.yaml          strategy hook
    NOTES.txt
  tests/                      helm-unittest suites, one per template group
  ci/                         values matrix for lint and kubeconform
deploy/helm/check.sh          lint (Helm 3.8 and 4), unittest, kubeconform matrix, helm-docs drift, version sync
deploy/helm/e2e/
  fixtures.yaml               Postgres (source + system DB) and the webhook receiver
  single-values.yaml, distributed-values.yaml
  e2e.sh                      kind scenario: install single, upgrade to distributed, failover
crates/bin/walle/src/{cli.rs,migrate.rs,main.rs}   Task 1
site/src/content/docs/deployment/helm.md           rewritten
site/src/content/docs/deployment/helm-values.md    generated by helm-docs
```

### The values interface (decided here; Task 2 writes it into `values.yaml` with comments)

```yaml
mode: single                      # single | distributed
image: { repository: ghcr.io/walle-io/walle, tag: "", digest: "", pullPolicy: IfNotPresent }
imagePullSecrets: []
nameOverride: ""
fullnameOverride: ""

config: {}                        # walle.yaml as a map (system_db, sources, pipelines, api, ...)
configYaml: ""                    # or the same as text: --set-file configYaml=walle.yaml; not both
secrets:
  existingSecret: ""              # keys are env var names (WALLE_SYSTEM_DB, ...), loaded with envFrom
  create: false                   # a chart-created Secret from secrets.env (development only)
  env: {}
extraEnv: []                      # e.g. valueFrom.secretKeyRef with other key names
extraEnvFrom: []
logFormat: json                   # WALLE_LOG_FORMAT
logLevel: info                    # WALLE_LOG
shutdownTimeoutSeconds: 25        # rendered as config.shutdown_timeout
terminationGracePeriodSeconds: null   # default shutdownTimeoutSeconds + 15
ports: { admin: 9464, api: 8464 }

migrations:
  strategy: ""                    # hook | initContainer | auto; "" = auto (single), hook (distributed)
  requireStopped: true            # hook and initContainer pass --require-stopped (Task 1)
  job: { backoffLimit: 3, activeDeadlineSeconds: 600, annotations: {}, resources: {} }
suspend: false                    # every Deployment at 0 replicas (the upgrade procedure, H2)

serviceAccount: { create: true, name: "", annotations: {} }
podSecurityContext: { runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, seccompProfile: { type: RuntimeDefault } }
securityContext: { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: { drop: [ALL] } }
livenessProbe:  { httpGet: { path: /livez,  port: admin }, periodSeconds: 10, failureThreshold: 3 }
readinessProbe: { httpGet: { path: /readyz, port: admin }, periodSeconds: 5,  failureThreshold: 3 }
startupProbe:   { enabled: false, httpGet: { path: /livez, port: admin }, periodSeconds: 2, failureThreshold: 30 }

# Pod defaults; each role block below may override any of them.
resources: { requests: { cpu: 100m, memory: 128Mi }, limits: { memory: 512Mi } }
podAnnotations: {}
podLabels: {}
nodeSelector: {}
tolerations: []
affinity: {}
topologySpreadConstraints: []     # [] = chart default: hostname, maxSkew 1, ScheduleAnyway, matchLabelKeys pod-template-hash
priorityClassName: ""
extraVolumes: []
extraVolumeMounts: []

single: {}                        # overrides for the single Deployment
reader: { replicas: 2, pdb: { enabled: true, maxUnavailable: 1 } }
worker:
  replicas: 2
  pdb: { enabled: true, maxUnavailable: 1 }
  autoscaling: { enabled: false, minReplicas: 2, maxReplicas: 4, targetCPUUtilizationPercentage: 70, scaleDownStabilizationSeconds: 300 }
api:
  replicas: 2
  roles: "api,ui"
  pdb: { enabled: true, maxUnavailable: 1 }
  autoscaling: { enabled: false, minReplicas: 2, maxReplicas: 6, targetCPUUtilizationPercentage: 70 }
rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }

service: { type: ClusterIP, port: 8464, annotations: {} }
ingress: { enabled: false, className: "", annotations: {}, hosts: [], tls: [] }
httpRoute: { enabled: false, annotations: {}, parentRefs: [], hostnames: [] }
metrics:
  podMonitor:     { enabled: false, interval: 30s, labels: {} }
  serviceMonitor: { enabled: false, interval: 30s, labels: {} }
networkPolicy: { enabled: false, apiFrom: [], metricsFrom: [], egress: [] }
```

Resource names: `<fullname>` (single Deployment, ConfigMap, Service, Secret), `<fullname>-reader|-worker|-api`, `<fullname>-migrate` (Job and its hook copies), `<fullname>-metrics`. Labels: the standard `app.kubernetes.io/{name,instance,version,managed-by,component}` plus `helm.sh/chart`; selector labels are name, instance and component (`single`, `reader`, `worker`, `api`, `migrate`).

---

### Task 1: `walle migrate --require-stopped`

**Files:**
- Modify: `crates/bin/walle/src/cli.rs` (the `Migrate` variant), `crates/bin/walle/src/migrate.rs`, `crates/bin/walle/src/main.rs:131`
- Test: `crates/bin/walle/src/migrate.rs` (Docker tests, `#[ignore]`), `crates/bin/walle/src/cli.rs` (parse test)
- Docs: `site/src/content/docs/reference/cli.md` regenerated by `just docs-ref`; `site/src/content/docs/operations/migrations.md`

**Interfaces:**
- Produces: CLI `walle migrate [--dry-run] [--json] [--require-stopped]`. With `--require-stopped`, when anything is pending and any walle instance on the system DB has a heartbeat newer than `walle_core::instances::STALE_AFTER`, it applies nothing and exits 1 with `system DB has pending migrations and N walle process(es) are still running (<hostnames>); stop them first (Helm: --set suspend=true)`. Nothing pending: exit 0 whatever runs. Tasks 4 and 7 rely on the flag name and the exit code.
- Consumes: `migrate::status_all`, the instance listing of `walle_log_sql::instances::PgInstances` (`list`).

- [ ] **Step 1: Write the failing tests** in `migrate.rs`, Docker, `#[ignore]`, with the module's existing `fresh_db`/`config` helpers:
  - `migrate_require_stopped_refuses_pending_with_live_instance`: apply all, insert a fresh instance row (heartbeat now, hostname `old-pod`), delete the newest `_sqlx_migrations` row of the `walle` set so one is pending; `run_migrate(.., require_stopped: true)` returns an error whose text contains `still running (old-pod)` and `suspend=true`; the migration is still pending afterwards.
  - `migrate_require_stopped_allows_no_pending_with_live_instance`: everything applied, a live instance; returns `Ok(true)`.
  - `migrate_require_stopped_ignores_stale_instance`: one pending, an instance whose heartbeat is `STALE_AFTER + 5 s` old; applies and returns `Ok(true)`.
  - `migrate_require_stopped_on_fresh_db`: no schemas at all (the instances table does not exist yet); applies everything.
  - In `cli.rs`: `migrate_require_stopped_parses` (`walle migrate --require-stopped` sets the flag; default false).
- [ ] **Step 2: Run them to verify they fail.** `WALLE_TEST_PG=17 cargo test -p walle migrate_require_stopped -- --ignored` and `cargo test -p walle migrate_require_stopped_parses`: compile error (no field/parameter).
- [ ] **Step 3: Implement** `run_migrate(config: &Config, dry_run: bool, json: bool, require_stopped: bool, out: &mut dyn Write) -> Result<bool, MigrationError>`: after the guard check and before `apply_all`, if `require_stopped` and any set has pending versions, read live instances (skip when `to_regclass('walle.instances')` is null) and return a new `MigrationError` variant `LiveInstances { count, hostnames }` with the message above. `--dry-run` with the flag only reports (it changes nothing anyway). Update the one caller in `main.rs`.
- [ ] **Step 4: Run the tests to verify they pass**, plus the module's existing migrate tests: `WALLE_TEST_PG=17 cargo test -p walle migrate -- --ignored` all pass; `just ci` green.
- [ ] **Step 5: Docs.** `just docs-ref` (regenerates the CLI reference); in `operations/migrations.md` add one paragraph under "Modes": what `--require-stopped` refuses and why (the stop-everything rule), and that the Helm chart passes it.
- [ ] **Step 6: Commit** `feat(migrate): --require-stopped refuses pending migrations while walle runs`.

### Task 2: Chart skeleton and single mode

**Files:**
- Create: `deploy/helm/walle/{Chart.yaml,values.yaml,values.schema.json,.helmignore}`, `templates/{_helpers.tpl,_config.tpl,_pod.tpl,configmap.yaml,secret.yaml,serviceaccount.yaml,deployment-single.yaml,service.yaml,NOTES.txt}`, `tests/{config_test.yaml,single_test.yaml,secret_test.yaml,service_test.yaml}`, `ci/single-values.yaml`, `deploy/helm/check.sh`
- Modify: `justfile` (recipe `helm-check: deploy/helm/check.sh`)

**Interfaces:**
- Produces (used by Tasks 3 to 5):
  - `include "walle.fullname" .`, `"walle.labels" (dict "root" . "component" "<c>")`, `"walle.selectorLabels" (dict "root" . "component" "<c>")`, `"walle.image" .` (`repo@digest` when `image.digest`, else `repo:(tag | default .Chart.AppVersion)`), `"walle.serviceAccountName" .`.
  - `include "walle.configDict" .` returns the merged config as YAML (callers `fromYaml` it); `"walle.configYaml" .` the text written to the ConfigMap; `"walle.partitions" .` the effective `log.partitions` (default 16) as a string.
  - `include "walle.pod" (dict "root" . "role" "<role>" "roles" "<--roles value>" "values" $mergedRoleValues)` renders a whole `template:` (metadata with labels and checksum annotations, spec). `"walle.env" .` renders the container `env` plus `envFrom` lists shared by pods and the Job.
- Consumes: Task 1's flag only from Task 4 on.

- [ ] **Step 1: Pin the tools.** Resolve and record in `deploy/helm/check.sh` (one variable each, version plus `@sha256:` digest, from `docker buildx imagetools inspect`): `alpine/helm:3.8.2` (the floor), the newest `alpine/helm:4.x`, the newest `helmunittest/helm-unittest` tag built on Helm 3, the repo's existing `ghcr.io/yannh/kubeconform:v0.8.0@sha256:faffaf43…` (same digest as `ci.yml`), and `jnorwood/helm-docs:v1.14.2`. `check.sh` runs, from the repo root, for every step that exists: `helm lint --strict` with each Helm image over each `ci/*-values.yaml`; `helm unittest deploy/helm/walle`; kubeconform (Task 6 fills it in); helm-docs drift (Task 6); and the version check (Chart `version` and `appVersion` equal `cargo metadata`'s `walle` version, else `::error::`).
- [ ] **Step 2: Write the failing tests** (helm-unittest, `tests/*_test.yaml`; each `it` below is one test with these asserts):
  - `config_test.yaml`:
    - `renders config map values into walle.yaml`: `config.system_db: ${WALLE_SYSTEM_DB}` → the ConfigMap's `walle.yaml` parsed has `system_db: ${WALLE_SYSTEM_DB}`, `admin.listen: 0.0.0.0:9464`, `shutdown_timeout: 25s`, and no `cluster` key in single mode.
    - `renders configYaml text`: same result from `configYaml` text.
    - `fails when both config and configYaml are set`: `failedTemplate` with `set either config or configYaml, not both`.
    - `fails without system_db`: `failedTemplate` containing `config.system_db is required`.
    - `fails when config.cluster.mode conflicts with mode`, `fails when config.admin.enabled is false`, `fails when config.admin.listen differs`, `fails when config.shutdown_timeout is set`: each `failedTemplate` naming the value to use (`mode`, `ports.admin`, `shutdownTimeoutSeconds`).
    - `keeps large integers`: `config.log.retention.max_bytes: 10737418240` renders as `10737418240` (not exponent form).
    - `api listen follows ports.api`: with `config.api.auth…` set, `api.listen` is `0.0.0.0:8464`; with `ports.api: 9000` it is `0.0.0.0:9000`.
  - `single_test.yaml`:
    - `single deployment shape`: kind Deployment, `replicas: 1`, `strategy.type: Recreate`, args absent or `--roles=all`, `terminationGracePeriodSeconds: 40`, image `ghcr.io/walle-io/walle:<appVersion>`, ports `admin` 9464 and `api` 8464, liveness `/livez` and readiness `/readyz` on `admin`, no `startupProbe`, env `WALLE_LOG_FORMAT=json`, `WALLE_LOG=info`, no `WALLE_SYSTEM_DB_MIGRATIONS` (strategy `auto`), the security context of Global Constraints, `automountServiceAccountToken: false`, volume `config` mounted read-only at `/etc/walle`.
    - `grace period follows shutdownTimeoutSeconds`: 60 → 75 and `shutdown_timeout: 60s`; an explicit `terminationGracePeriodSeconds: 65` with 60 → 65; 69 with 60 → `failedTemplate` (`must be at least shutdownTimeoutSeconds + 10`).
    - `image digest wins over tag`; `image tag overrides appVersion`.
    - `checksum annotation changes with config`: two renders with different `config` give different `checksum/config`.
    - `suspend scales to zero`: `suspend: true` → `replicas: 0`.
    - `startup probe when enabled`.
    - `single overrides pod defaults`: `single.resources` replaces `resources`.
  - `secret_test.yaml`: `existing secret is loaded with envFrom`; `chart-created secret holds secrets.env and adds checksum/secret`; `no secret source fails` (`failedTemplate`: neither `secrets.existingSecret`, `secrets.create`, `extraEnv` nor `extraEnvFrom`); `existing and created secret together fail`; `the config map never contains secrets.env values`.
  - `service_test.yaml`: `api service only exposes api port` (one port `api` → targetPort `api`, selector component `single`); `no api service without config.api`.
- [ ] **Step 3: Run them to verify they fail.** `just helm-check`: unittest fails (templates missing).
- [ ] **Step 4: Implement** the files above.
  - `walle.configDict`: `fromYaml .Values.configYaml` or `deepCopy .Values.config`; fail on both or neither `system_db`; conflict checks (a user value is allowed only if equal to the chart's); then `mustMergeOverwrite` the chart-owned keys: `admin: {enabled: true, listen: "0.0.0.0:<ports.admin>"}`, `shutdown_timeout: "<n>s"`, `cluster: {mode: distributed}` only in distributed mode (keeping the user's other `cluster` keys), `api.listen` only when `api` exists, `telemetry.prometheus: true` only when a monitor is enabled (Task 5).
  - `walle.configYaml`: `toYaml` of the dict.
  - `walle.pod`: one container `walle`, `args` `--roles=<roles>` except in single mode, env from `walle.env` (plus `WALLE_SYSTEM_DB_MIGRATIONS=verify` when the strategy is `hook` or `initContainer`; Task 4), `checksum/config` (and `checksum/secret` when created) annotations, the probes, security contexts, topology spread default, volumes.
  - `NOTES.txt`: how to reach the API (port-forward the Service), the `walle cluster status` command (`kubectl exec deploy/<name> -- walle cluster status`), and the warnings Tasks 3 and 4 add.
  - `values.schema.json`: types and enums (`mode`, `migrations.strategy`, `image.digest` pattern `^(sha256:[0-9a-f]{64})?$`), `additionalProperties: false` at the top level and in `image`, `secrets`, `migrations`, `ports`; `config` an object without further constraints (H3).
- [ ] **Step 5: Run the tests to verify they pass.** `just helm-check`: lint clean on Helm 3.8.2 and 4.x, unittest all pass, version check ok.
- [ ] **Step 6: Commit** `feat(helm): chart skeleton and single mode`.

### Task 3: Distributed mode

**Files:**
- Create: `templates/{deployments.yaml,pdb.yaml,hpa.yaml}`, `tests/{distributed_test.yaml,pdb_test.yaml,hpa_test.yaml}`, `ci/distributed-values.yaml`
- Modify: `templates/service.yaml` (selector component `api`), `templates/NOTES.txt`, `templates/_config.tpl` (cluster mode)

**Interfaces:**
- Consumes: `walle.pod`, `walle.configDict`, `walle.partitions` (Task 2).
- Produces: Deployments `<fullname>-reader`, `-worker`, `-api` with component labels `reader`, `worker`, `api`; PDBs and HPAs of the same names. Task 5 selects pods by these component labels; Task 7 waits on these names.

- [ ] **Step 1: Write the failing tests:**
  - `distributed_test.yaml`:
    - `renders three deployments`: names `-reader`, `-worker`, `-api`; args `--roles=reader`, `--roles=worker`, `--roles=api,ui`; replicas 2 each; no single Deployment.
    - `rolling update everywhere`: `strategy.type: RollingUpdate`, `maxSurge: 1`, `maxUnavailable: 0`.
    - `config is distributed`: `cluster.mode: distributed`, and a user's `cluster.lease_ttl: 20s` is kept.
    - `all roles mount one config map`: each Deployment's config volume names `<fullname>` and carries the same `checksum/config`.
    - `only api pods expose the api port`: reader and worker have only `admin`.
    - `default topology spread per role`: hostname, `maxSkew: 1`, `ScheduleAnyway`, `labelSelector` with the role's component, `matchLabelKeys: [pod-template-hash]`; a non-empty `topologySpreadConstraints` value replaces it.
    - `role overrides`: `worker.resources` and `reader.nodeSelector` apply to that role only.
    - `api role needs config.api`: `failedTemplate` (`distributed mode runs API pods; set config.api or api.replicas: 0`); `api.replicas: 0` renders no api Deployment, Service, PDB or HPA.
    - `suspend scales every role to zero` (and HPAs are not rendered while suspended).
    - `notes warn when worker replicas exceed log.partitions`: `worker.replicas: 20` with default partitions → NOTES contains `only 16 can hold partitions`.
  - `pdb_test.yaml`: `one pdb per role with maxUnavailable 1`; `pdb disabled per role`; `no pdb in single mode`.
  - `hpa_test.yaml`: `no hpa by default`; `worker hpa on cpu with scale-down stabilization 300`; `worker deployment omits replicas when its hpa is enabled`; `fails when worker autoscaling maxReplicas exceeds log.partitions` (`maxReplicas: 17` → `failedTemplate`; with `config.log.partitions: 32` it renders); `api hpa on cpu`; `no reader hpa value exists` (schema rejects `reader.autoscaling`).
- [ ] **Step 2: Run them to verify they fail.** `just helm-check`.
- [ ] **Step 3: Implement.** `deployments.yaml` loops over `reader`, `worker`, `api` (`api.roles` as the `--roles` value), merging `mustMergeOverwrite (deepCopy <pod defaults>) <role block>`; HPAs `autoscaling/v2`; PDBs `policy/v1`. No backfiller Deployment (H7).
- [ ] **Step 4: Run the tests to verify they pass.** `just helm-check` green.
- [ ] **Step 5: Commit** `feat(helm): distributed mode with a deployment per role`.

### Task 4: Migrations

**Files:**
- Create: `templates/{migrate-job.yaml,migrate-hook-config.yaml}`, `tests/migrations_test.yaml`, `ci/initcontainer-values.yaml`
- Modify: `templates/_pod.tpl` (initContainer, verify env), `templates/NOTES.txt`

**Interfaces:**
- Consumes: `walle.env`, `walle.configYaml`, `walle.image` (Task 2); `walle migrate --require-stopped` (Task 1).
- Produces: Job `<fullname>-migrate` (hook), ConfigMap `<fullname>-migrate` and, with `secrets.create`, Secret `<fullname>-migrate` (hooks). Task 7 asserts the Job ran.

- [ ] **Step 1: Write the failing tests** (`migrations_test.yaml`):
  - `strategy defaults`: single → no Job, no `WALLE_SYSTEM_DB_MIGRATIONS`; distributed → Job present and every Deployment has `WALLE_SYSTEM_DB_MIGRATIONS=verify`.
  - `hook job runs migrate --require-stopped`: args `[migrate, --require-stopped]`; `migrations.requireStopped: false` → `[migrate]`; `restartPolicy: Never`, `backoffLimit: 3`, `activeDeadlineSeconds: 600`, same image, same pod and container security contexts.
  - `hook resources carry hook annotations and weights`: Job `helm.sh/hook: pre-install,pre-upgrade`, `helm.sh/hook-weight: "0"`, `helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded`; hook ConfigMap (and Secret with `secrets.create`) weight `"-10"`, same delete policy.
  - `hook config equals release config`: the hook ConfigMap's `walle.yaml` equals the release ConfigMap's.
  - `job env equals pod env`: with `secrets.existingSecret`, `extraEnv` and `extraEnvFrom` set, the Job container's `env` (minus `WALLE_SYSTEM_DB_MIGRATIONS`) and `envFrom` equal the reader container's; with `secrets.create` the Job's `envFrom` names the hook Secret `<fullname>-migrate`.
  - `initContainer strategy`: no Job; each Deployment has an initContainer `migrate` with the same image, args `[migrate, --require-stopped]`, env, mounts and security context; main container on `verify`.
  - `auto strategy in distributed`: no Job, no initContainer, no `WALLE_SYSTEM_DB_MIGRATIONS`.
  - `notes explain the upgrade procedure`: with strategy `hook`, NOTES mention `suspend=true` for upgrades that add migrations.
- [ ] **Step 2: Run them to verify they fail.** `just helm-check`.
- [ ] **Step 3: Implement** the Job and hook copies (the Job's pod uses `walle.env` with the hook Secret substituted when created, mounts the hook ConfigMap at `/etc/walle`, no probes, `resources` from `migrations.job.resources` or the pod default); the initContainer in `walle.pod`; the strategy default (`""` → `auto` for single, `hook` for distributed).
- [ ] **Step 4: Run the tests to verify they pass.** `just helm-check` green.
- [ ] **Step 5: Commit** `feat(helm): migrations as a hook job, an init container or auto`.

### Task 5: Exposure, monitoring and network policy

**Files:**
- Create: `templates/{ingress.yaml,httproute.yaml,metrics-service.yaml,podmonitor.yaml,servicemonitor.yaml,networkpolicy.yaml}`, `tests/{exposure_test.yaml,monitoring_test.yaml,networkpolicy_test.yaml}`, `ci/full-values.yaml` (distributed with every optional resource on)
- Modify: `templates/_config.tpl` (`telemetry.prometheus`)

**Interfaces:**
- Consumes: selector labels and component names (Tasks 2 and 3), `walle.configDict`.
- Produces: optional resources only; nothing later depends on their names.

- [ ] **Step 1: Write the failing tests:**
  - `exposure_test.yaml`: `ingress routes to the api service` (`networking.k8s.io/v1`, backend service `<fullname>` port name `api`, `className`, `tls`); `httproute routes to the api service` (`gateway.networking.k8s.io/v1`, `parentRefs` and `hostnames` passed through, backendRef port 8464); `neither without config.api`.
  - `monitoring_test.yaml`: `podmonitor scrapes the admin port of every walle pod` (`monitoring.coreos.com/v1`, `podMetricsEndpoints[0].port: admin`, path `/metrics`, selector name and instance, no component; the `migrate` Job excluded via `component NotIn [migrate]`); `servicemonitor uses a headless metrics service` (Service `<fullname>-metrics`, `clusterIP: None`, port `admin`; the ServiceMonitor selects it); `no metrics service without servicemonitor`; `monitors turn on telemetry.prometheus`; `a user telemetry block is kept` (other `telemetry` keys survive the merge).
  - `networkpolicy_test.yaml`: `api port open to apiFrom` (default: from anywhere); `admin port only from metricsFrom` (default: no ingress to admin besides the kubelet, which policies do not block); `egress unrestricted unless egress is set`; `selects every walle pod of the release`.
- [ ] **Step 2: Run them to verify they fail.** `just helm-check`.
- [ ] **Step 3: Implement** the six templates.
- [ ] **Step 4: Run the tests to verify they pass.** `just helm-check` green.
- [ ] **Step 5: Commit** `feat(helm): ingress, httproute, monitors and network policy`.

### Task 6: Static chart CI and the values reference

**Files:**
- Modify: `deploy/helm/check.sh` (kubeconform matrix, helm-docs drift), `.github/workflows/ci.yml` (job `helm`), `justfile` (recipe `helm-docs`)
- Create: `deploy/helm/walle/README.md.gotmpl`, `deploy/helm/walle/README.md` (generated), `site/src/content/docs/deployment/helm-values.md` (generated, with Starlight frontmatter from a second helm-docs template `deploy/helm/walle/site.md.gotmpl`)

**Interfaces:**
- Consumes: the chart and `ci/*-values.yaml` (Tasks 2 to 5).
- Produces: the CI job name `helm` (a candidate required check, H11); `just helm-docs` regenerates both generated files.

- [ ] **Step 1: kubeconform matrix in `check.sh`.** For each `ci/*-values.yaml` and for Helm 3.8.2 and 4.x: `helm template walle deploy/helm/walle -f <values> --kube-version <v>` piped to kubeconform `-strict -summary -kubernetes-version <v>` for `v` in `1.28.0` and the newest Kubernetes minor kubeconform has schemas for, with `-schema-location default -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/<pinned commit>/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'` for `PodMonitor`, `ServiceMonitor` and `HTTPRoute` (the commit pinned by SHA in `check.sh`).
- [ ] **Step 2: Verify it catches a broken manifest.** Temporarily add an unknown field to `templates/service.yaml`; `just helm-check` fails in kubeconform; revert; it passes.
- [ ] **Step 3: helm-docs.** Comment every value in `values.yaml` with `# --`; `README.md.gotmpl` (install, link to the site) and `site.md.gotmpl` (frontmatter `title: Helm values`, `sidebar.order` after `helm.md`). `just helm-docs` writes both files; `check.sh` reruns helm-docs into a temp dir and `diff`s, failing with `run just helm-docs`.
- [ ] **Step 4: CI job.** `ci.yml` job `helm` (`ubuntu-latest`, `timeout-minutes: 10`, `permissions: contents: read`): checkout, `deploy/helm/check.sh`. `just lint-actions` clean.
- [ ] **Step 5: Verify docs build with the generated page.** `just docs-check` green (the page builds and its links resolve).
- [ ] **Step 6: Commit** `ci(helm): lint, unittest, kubeconform and values reference drift`.

### Task 7: End to end on kind

**Files:**
- Create: `deploy/helm/e2e/{fixtures.yaml,single-values.yaml,distributed-values.yaml,e2e.sh}`
- Modify: `.github/workflows/docker.yml` (the `image` job saves the image as an artifact; new job `helm-e2e` with `needs: image`; `deploy/**` already triggers the workflow), `justfile` (recipe `helm-e2e: docker` then `deploy/helm/e2e/e2e.sh`)

**Interfaces:**
- Consumes: the chart (Tasks 2 to 5), `walle migrate --require-stopped` (Task 1), the image `walle:dev` built by `docker.yml`'s `image` job (or `just docker` locally).
- Produces: `deploy/helm/e2e/e2e.sh` (needs `kind`, `kubectl`, `helm` on PATH and `WALLE_IMAGE`, default `walle:dev`); exit 0 only when every assertion below passed.

- [ ] **Step 1: Fixtures.** `fixtures.yaml`: a Postgres Deployment (`postgres:17` pinned by digest, args `-c wal_level=logical -c max_connections=300`, `emptyDir` data, the init SQL from `deploy/compose/init/01-source.sql` via a ConfigMap generated by `e2e.sh` with `kubectl create configmap --from-file`), its Service; the receiver (`python:3.14-alpine` pinned by digest, `deploy/compose/receiver.py` from a ConfigMap) and its Service `webhook-receiver:8080`. A Secret `walle-db` with keys `WALLE_SYSTEM_DB` and `WALLE_SOURCE_DB` pointing at the fixture.
- [ ] **Step 2: Scenario in `e2e.sh`** (`set -euo pipefail`, a trap that prints `kubectl get all,jobs,events`, the walle pod logs and the receiver log on failure; every wait bounded):
  1. `kind create cluster` (node image pinned by digest), `kind load docker-image "$WALLE_IMAGE"`, apply fixtures, wait for Postgres ready.
  2. **Single:** `helm install walle deploy/helm/walle -f single-values.yaml --set image.repository=<repo> --set image.tag=<tag> --wait --timeout 5m` (`secrets.create: true` with the fixture URLs: the chart-created Secret path; strategy `auto`). Insert `orders` row 1 with `kubectl exec deploy/postgres -- psql`; wait up to 60 s for the receiver log to contain it.
  3. **Upgrade to distributed in place:** `helm upgrade walle … -f distributed-values.yaml --wait --timeout 6m` (`secrets.existingSecret: walle-db`, strategy `hook`, reader 2, worker 2, api 1, `cluster.lease_ttl: 6s`, `renew_interval: 1s`, `safety_margin: 1s`). Assert the hook Job ran and succeeded: it is deleted on success, so assert `helm history walle` shows the revision `deployed` and `kubectl get events --field-selector involvedObject.kind=Job,involvedObject.name=walle-migrate,reason=Completed` returns one event (events outlive the deleted Job). Insert row 2; wait up to 60 s.
  4. **Failover:** read the reader lease's `holder_hostname` from `kubectl exec deploy/walle-api -- walle cluster status --json`; `kubectl delete pod <holder> --grace-period=0 --force`; insert row 3; wait up to 90 s for it at the receiver; assert `cluster status` now names another holder.
  5. **Config roll:** `helm upgrade --reuse-values --set config.log.retention.interval=2s` changes `checksum/config`; assert every walle Deployment rolled (new ReplicaSet) and row 4 arrives.
  6. Print the elapsed time of each phase and the total.
- [ ] **Step 3: Run it locally.** `just helm-e2e` passes; record the per-phase and total times in the task report.
- [ ] **Step 4: CI job.** `docker.yml`: the `image` job adds `docker save "$IMAGE" | gzip > walle-image.tar.gz` and uploads it (`retention-days: 1`); job `helm-e2e` (`ubuntu-24.04`, `timeout-minutes: 20`, `needs: image`): checkout, download, `docker load`, `helm/kind-action` (pinned release tag, `install_only: true`), `azure/setup-helm` pinned to the newest Helm 4.x, run `e2e.sh`. Where it runs follows H12: `docker.yml`'s triggers (PRs touching the image or `deploy/**`, weekly, dispatch). `just lint-actions` clean.
- [ ] **Step 5: Commit** `ci(helm): kind end-to-end with failover`.

### Task 8: Publishing on release tags

**Files:**
- Modify: `.github/workflows/release.yml` (the `version` job checks the chart; new job `chart`)

**Interfaces:**
- Consumes: `needs.version.outputs.{version,publish}`, the `image` job (the chart's default image tag must exist before the chart does).
- Produces: on a published tag only, `oci://ghcr.io/walle-io/charts/walle:<version>`, signed with cosign (public repository only, as the image), and `walle-<version>.tgz` attached to the draft release.

- [ ] **Step 1: Version check.** In the `version` job, after the Cargo check: `yq` or `grep` the chart's `version` and `appVersion`; both must equal `$version`, else `::error::deploy/helm/walle/Chart.yaml is <x>, the workspace is <version>`.
- [ ] **Step 2: Job `chart`** (`needs: [version, image]`, `if: needs.version.outputs.publish == 'true'`, `permissions: contents: read, packages: write, id-token: write`): checkout; `azure/setup-helm` (pinned); `helm package deploy/helm/walle`; `helm registry login ghcr.io` with `GITHUB_TOKEN` via `--password-stdin`; `helm push walle-$VERSION.tgz oci://ghcr.io/walle-io/charts` and capture the pushed digest from its output; when the repository is public (the same `toJSON(github.event.repository.private) == 'false'` gate as `sign`), `cosign sign --yes ghcr.io/walle-io/charts/walle@<digest>`; upload the `.tgz` as an artifact that the `release` job adds to the draft release (`release` gains `needs: chart` and the `tgz` in its `gh release create` file list, guarded so a run without the chart still fails loudly).
- [ ] **Step 3: Verify without publishing.** `just lint-actions` clean. Run the packaging steps locally: `helm package deploy/helm/walle` produces `walle-0.0.1.tgz`, and `helm template` of the packaged chart equals that of the directory. No push, no tag, no dispatch with publish.
- [ ] **Step 4: Commit** `ci(release): package, push and sign the chart on release tags`.

### Task 9: Docs

**Files:**
- Modify: `site/src/content/docs/deployment/helm.md` (rewrite), `site/src/content/docs/deployment/kubernetes.mdx`, `site/src/content/docs/operations/{migrations.md,upgrades.md,tuning.md,monitoring.md}`, `README.md` (the Deployment link's list becomes "Docker, Compose, Kubernetes, Helm"), `HANDOFF.md` (new section "Helm chart (plan 12b)")

- [ ] **Step 1: Rewrite `helm.md`**: install (from source now: `helm install walle ./deploy/helm/walle -f my-values.yaml --set image.tag=edge`; from OCI after the first release, and `cosign verify` of the chart digest); prerequisites (the databases, the Secret with env-name keys, `walle token create`, `walle session-key`); the config (`config` vs `--set-file configYaml=walle.yaml`, chart-owned keys); single vs distributed (what each renders, scaling rules, `log.partitions` cap, HPA caveats: every scale event moves partitions); migrations (strategies, the hook's `--require-stopped`, first install); upgrades (within a version: `helm upgrade`; across migrations: `suspend=true` with the old chart version, back up, `helm upgrade --version <new> --set suspend=false`; switching mode); monitoring (PodMonitor vs ServiceMonitor, why no admin Service); `max_connections` sizing with the chart's replica counts plus surge (`(replicas + maxSurge)` per role) and a worked example at the defaults; uninstall (slots and system DB stay); link to `helm-values.md`.
- [ ] **Step 2: Cross-links.** `kubernetes.mdx`: drop "A Helm chart … is planned", point to Helm; keep the raw manifests (H14). `migrations.md`, `upgrades.md` ("With Helm"), `tuning.md` (chart sizing pointer), `monitoring.md` (PodMonitor/ServiceMonitor).
- [ ] **Step 3: HANDOFF.** A "Helm chart (plan 12b)" section: design, decisions that are not obvious (H2 guard, H5 no admin Service, hook copies), suites and the measured e2e time, deferred items.
- [ ] **Step 4: Verify.** `just docs-check` green (lint, schema, coverage, build, links).
- [ ] **Step 5: Commit** `docs(helm): install, values, migrations and upgrades with the chart`.

### Task 10: Final verification

- [ ] **Step 1:** `just ci`, `just helm-check`, `just docs-check`, `just lint-actions`, `cargo deny check advisories licenses sources`, `cargo +1.95 check --workspace --locked`: all green.
- [ ] **Step 2:** `WALLE_TEST_PG=17 cargo test -p walle migrate -- --ignored` (Task 1's tests and the existing ones) pass; same on PG 15 and 19.
- [ ] **Step 3:** `just helm-e2e` passes twice in a row locally; record the times.
- [ ] **Step 4:** kubeconform on `site/examples/k8s` still passes (unchanged manifests).
- [ ] **Step 5:** Commit any fixes; report to the coordinator. Do not push, tag or merge.
