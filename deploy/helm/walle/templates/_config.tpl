{{/*
walle.yaml (decision H3). `config` (a map) or `configYaml` (text) is normalized into one dict, then
the chart-owned keys are merged in: admin.enabled and admin.listen (probes, monitors), shutdown_timeout
(the grace period), cluster.mode (from `mode`, distributed only), api.listen (the Service port, only
when `api` is set) and telemetry.prometheus (only when a monitor is enabled). A user value for one of
them is accepted only when it equals the chart's; otherwise the render fails and names the value to
set. With sqlite.enabled, system_db defaults to ${WALLE_SYSTEM_DB} and may only name it or the file.
toYaml goes through JSON, so integers up to 2^53 keep their digits.
*/}}

{{/* "true" when the config has an `api` block (the API Service and api.listen follow it), else "". */}}
{{- define "walle.apiEnabled" -}}
{{- $cfg := include "walle.configDict" . | fromYaml }}
{{- if kindIs "map" (get $cfg "api") }}true{{ end }}
{{- end }}

{{/* The merged config as YAML; callers `fromYaml` it. */}}
{{- define "walle.configDict" -}}
{{- $v := .Values }}
{{- if and $v.config $v.configYaml }}
{{- fail "set either config or configYaml, not both" }}
{{- end }}
{{- $cfg := dict }}
{{- if $v.configYaml }}
{{- $cfg = fromYaml $v.configYaml }}
{{- if hasKey $cfg "Error" }}
{{- fail (printf "configYaml is not a YAML map: %s" (get $cfg "Error")) }}
{{- end }}
{{- else if $v.config }}
{{- $cfg = deepCopy $v.config }}
{{- end }}
{{- /* With sqlite.enabled the chart sets WALLE_SYSTEM_DB to the volume's file, and system_db reads it. */}}
{{- if $v.sqlite.enabled }}
{{- $sqliteDb := "${WALLE_SYSTEM_DB}" }}
{{- if not (get $cfg "system_db") }}
{{- $_ := set $cfg "system_db" $sqliteDb }}
{{- else if not (has (toString (get $cfg "system_db")) (list $sqliteDb (include "walle.sqliteUrl" .))) }}
{{- fail (printf "config.system_db (%v) conflicts with sqlite.enabled, which keeps the system DB in %s; remove it or set it to ${WALLE_SYSTEM_DB}" (get $cfg "system_db") (include "walle.sqliteUrl" .)) }}
{{- end }}
{{- end }}
{{- if not (get $cfg "system_db") }}
{{- fail "config.system_db is required (for example system_db: ${WALLE_SYSTEM_DB}, with WALLE_SYSTEM_DB from secrets)" }}
{{- end }}

{{- /* admin: the probes and monitors use it. */}}
{{- $adminListen := printf "0.0.0.0:%d" (int $v.ports.admin) }}
{{- $admin := get $cfg "admin" | default dict }}
{{- if not (kindIs "map" $admin) }}
{{- fail "config.admin must be a map" }}
{{- end }}
{{- if and (hasKey $admin "enabled") (ne (toString (get $admin "enabled")) "true") }}
{{- fail "config.admin.enabled must stay true: the probes use the admin listener; remove it (set ports.admin to move the listener)" }}
{{- end }}
{{- if and (hasKey $admin "listen") (ne (toString (get $admin "listen")) $adminListen) }}
{{- fail (printf "config.admin.listen (%v) conflicts with the chart's %s; remove it and set ports.admin" (get $admin "listen") $adminListen) }}
{{- end }}

{{- /* shutdown_timeout: the grace period is computed from shutdownTimeoutSeconds. */}}
{{- $shutdown := printf "%ds" (int $v.shutdownTimeoutSeconds) }}
{{- if and (hasKey $cfg "shutdown_timeout") (ne (toString (get $cfg "shutdown_timeout")) $shutdown) }}
{{- fail (printf "config.shutdown_timeout (%v) conflicts with the chart's %s; remove it and set shutdownTimeoutSeconds" (get $cfg "shutdown_timeout") $shutdown) }}
{{- end }}

{{- /* cluster.mode follows mode; the other cluster keys stay the user's. */}}
{{- $mode := ternary "distributed" "single" (eq $v.mode "distributed") }}
{{- $cluster := get $cfg "cluster" | default dict }}
{{- if not (kindIs "map" $cluster) }}
{{- fail "config.cluster must be a map" }}
{{- end }}
{{- if and (hasKey $cluster "mode") (ne (toString (get $cluster "mode")) $mode) }}
{{- fail (printf "config.cluster.mode (%v) conflicts with mode (%s); remove it and set mode" (get $cluster "mode") $mode) }}
{{- end }}

{{- $owned := dict "admin" (dict "enabled" true "listen" $adminListen) "shutdown_timeout" $shutdown }}
{{- if eq $mode "distributed" }}
{{- $_ := set $owned "cluster" (dict "mode" "distributed") }}
{{- end }}

{{- /* api.listen follows ports.api, only when the user configured the API. */}}
{{- $api := get $cfg "api" }}
{{- if and $api (not (kindIs "map" $api)) }}
{{- fail "config.api must be a map" }}
{{- end }}
{{- if kindIs "map" $api }}
{{- $apiListen := printf "0.0.0.0:%d" (int $v.ports.api) }}
{{- if and (hasKey $api "listen") (ne (toString (get $api "listen")) $apiListen) }}
{{- fail (printf "config.api.listen (%v) conflicts with the chart's %s; remove it and set ports.api" (get $api "listen") $apiListen) }}
{{- end }}
{{- $_ := set $owned "api" (dict "listen" $apiListen) }}
{{- end }}

{{- /* telemetry.prometheus is forced on while a monitor scrapes /metrics. */}}
{{- if include "walle.metricsEnabled" . }}
{{- $telemetry := get $cfg "telemetry" | default dict }}
{{- if and (hasKey $telemetry "prometheus") (ne (toString (get $telemetry "prometheus")) "true") }}
{{- fail "config.telemetry.prometheus must be true while metrics.podMonitor or metrics.serviceMonitor is enabled; remove it" }}
{{- end }}
{{- $_ := set $owned "telemetry" (dict "prometheus" true) }}
{{- end }}

{{- $cfg = mustMergeOverwrite $cfg $owned }}
{{- toYaml $cfg }}
{{- end }}

{{/* The text written to the ConfigMap as walle.yaml. */}}
{{- define "walle.configYaml" -}}
{{- include "walle.configDict" . }}
{{- end }}

{{/* The effective log.partitions (default 16), as a string. */}}
{{- define "walle.partitions" -}}
{{- $cfg := include "walle.configDict" . | fromYaml }}
{{- $log := get $cfg "log" | default dict }}
{{- printf "%d" (int (get $log "partitions" | default 16)) }}
{{- end }}
