{{/*
Names, labels and shared lookups. Every template in this chart uses only functions Helm 3.8 has.
*/}}

{{/* The chart name, or nameOverride. */}}
{{- define "walle.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
The full name prefix of every resource: fullnameOverride, else the release name when it already
contains the chart name, else "<release>-<chart>". The suffixes (-reader, -worker, -api,
-migrate, -metrics, -sqlite) are at most 8 characters, so it is cut at 55.
*/}}
{{- define "walle.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 55 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 55 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 55 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/* The helm.sh/chart label value. */}}
{{- define "walle.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Selector labels. Takes (dict "root" $ "component" "<single|reader|worker|api|migrate>"); an empty
component is left out (resources shared by every role: ConfigMap, Secret, ServiceAccount).
*/}}
{{- define "walle.selectorLabels" -}}
app.kubernetes.io/name: {{ include "walle.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
{{- with .component }}
app.kubernetes.io/component: {{ . }}
{{- end }}
{{- end }}

{{/* All labels. Takes the same dict as walle.selectorLabels. */}}
{{- define "walle.labels" -}}
helm.sh/chart: {{ include "walle.chart" .root }}
{{ include "walle.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
{{- end }}

{{/* The image: repository@digest when image.digest is set, else repository:(tag or appVersion). */}}
{{- define "walle.image" -}}
{{- if .Values.image.digest }}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) }}
{{- end }}
{{- end }}

{{/* The ServiceAccount the pods run as. */}}
{{- define "walle.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "walle.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* The effective migrations strategy: migrations.strategy, else auto (single) or hook (distributed). */}}
{{- define "walle.migrationsStrategy" -}}
{{- if .Values.migrations.strategy }}
{{- .Values.migrations.strategy }}
{{- else if eq .Values.mode "distributed" }}
{{- "hook" }}
{{- else }}
{{- "auto" }}
{{- end }}
{{- end }}

{{/*
Single-container mode (sqlite.enabled): the system DB in a SQLite file on a ReadWriteOnce volume.
Only one process may open the file (walle run holds its data-file lock), so it needs the single
Deployment (one replica, Recreate), and walle run applies the migrations itself under that lock: a
hook Job or an init container would need the volume, and the lock, beside the running pod.
*/}}

{{/* The data directory the volume is mounted at, and the system DB URL in it. */}}
{{- define "walle.sqliteDir" -}}
/var/lib/walle
{{- end }}
{{- define "walle.sqliteUrl" -}}
{{- printf "sqlite://%s/walle.db" (include "walle.sqliteDir" .) }}
{{- end }}

{{/* The claim mounted at the data directory: sqlite.persistence.existingClaim, else the chart's. */}}
{{- define "walle.sqliteClaim" -}}
{{- .Values.sqlite.persistence.existingClaim | default (printf "%s-sqlite" (include "walle.fullname" .)) }}
{{- end }}

{{/* Fails the render when sqlite.enabled is combined with what it cannot run under. Renders nothing. */}}
{{- define "walle.sqliteChecks" -}}
{{- if .Values.sqlite.enabled }}
{{- if ne .Values.mode "single" }}
{{- fail "sqlite.enabled needs mode: single" }}
{{- end }}
{{- if ne (include "walle.migrationsStrategy" .) "auto" }}
{{- fail "sqlite.enabled needs migrations.strategy auto (walle run migrates the SQLite file under its lock)" }}
{{- end }}
{{- end }}
{{- end }}

{{/* "true" when a Prometheus monitor is enabled (it forces telemetry.prometheus on), else "". */}}
{{- define "walle.metricsEnabled" -}}
{{- if or .Values.metrics.podMonitor.enabled .Values.metrics.serviceMonitor.enabled }}true{{ end }}
{{- end }}

{{/* The pods' grace period: terminationGracePeriodSeconds, else shutdownTimeoutSeconds + 15; at least + 10. */}}
{{- define "walle.terminationGracePeriodSeconds" -}}
{{- $shutdown := int .Values.shutdownTimeoutSeconds }}
{{- $grace := add $shutdown 15 }}
{{- if not (kindIs "invalid" .Values.terminationGracePeriodSeconds) }}
{{- $grace = int .Values.terminationGracePeriodSeconds }}
{{- end }}
{{- if lt $grace (add $shutdown 10) }}
{{- fail (printf "terminationGracePeriodSeconds (%d) must be at least shutdownTimeoutSeconds + 10 (%d)" $grace (add $shutdown 10)) }}
{{- end }}
{{- $grace }}
{{- end }}

{{/* The Secret envFrom loads: secrets.existingSecret, or the chart's when secrets.create, else "". */}}
{{- define "walle.secretName" -}}
{{- if .Values.secrets.existingSecret }}
{{- .Values.secrets.existingSecret }}
{{- else if .Values.secrets.create }}
{{- include "walle.fullname" . }}
{{- end }}
{{- end }}

{{/* "true" when api pods exist: always in single mode, in distributed mode unless api.replicas is 0. */}}
{{- define "walle.apiPods" -}}
{{- if or (eq .Values.mode "single") (ne (int .Values.api.replicas) 0) }}true{{ end }}
{{- end }}

{{/*
The migration Job's `env` and `envFrom` (a YAML map): the pods' own, except that a chart-created
Secret is read from its hook copy, which exists before the release's Secret does.
*/}}
{{- define "walle.migrateEnv" -}}
{{- $env := include "walle.env" . | fromYaml }}
{{- if .Values.secrets.create }}
{{- $_ := set (index $env.envFrom 0).secretRef "name" (printf "%s-migrate" (include "walle.fullname" .)) }}
{{- end }}
{{- toYaml $env }}
{{- end }}

{{/* The hook annotations of the migration resources. Takes (dict "weight" "<n>"). */}}
{{- define "walle.hookAnnotations" -}}
helm.sh/hook: pre-install,pre-upgrade
helm.sh/hook-weight: {{ .weight | quote }}
helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded
{{- end }}
