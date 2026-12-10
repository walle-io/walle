{{/*
The pod shared by every walle Deployment, and the env shared with the migration Job.
*/}}

{{/* The pod-default keys a role block (single, reader, worker, api) may override. */}}
{{- define "walle.podDefaultKeys" -}}
resources podAnnotations podLabels nodeSelector tolerations affinity topologySpreadConstraints priorityClassName extraVolumes extraVolumeMounts
{{- end }}

{{/*
A role's pod values as YAML (callers `fromYaml` it): each pod-default key from the role block when
the block sets it, else the top-level default. A key in the block replaces the default whole, it is
not merged into it. Takes (dict "root" $ "role" "<single|reader|worker|api>").
*/}}
{{- define "walle.roleValues" -}}
{{- $values := .root.Values }}
{{- $block := index $values .role | default dict }}
{{- $out := dict }}
{{- range $key := splitList " " (include "walle.podDefaultKeys" .) }}
{{- if hasKey $block $key }}
{{- $_ := set $out $key (get $block $key) }}
{{- else }}
{{- $_ := set $out $key (get $values $key) }}
{{- end }}
{{- end }}
{{- toYaml $out }}
{{- end }}

{{/*
The container `env` and `envFrom` lists shared by the pods and the migration Job: log settings,
extraEnv, WALLE_SYSTEM_DB with sqlite.enabled, the Secret (existing or chart-created) and
extraEnvFrom (decision H4). Fails without any secret source, since system_db must come from one,
unless sqlite.enabled sets it.
*/}}
{{- define "walle.env" -}}
{{- $v := .Values }}
{{- if and $v.secrets.existingSecret $v.secrets.create }}
{{- fail "set either secrets.existingSecret or secrets.create, not both" }}
{{- end }}
{{- if not (or $v.secrets.existingSecret $v.secrets.create $v.extraEnv $v.extraEnvFrom $v.sqlite.enabled) }}
{{- fail "no secret source: neither secrets.existingSecret, secrets.create, extraEnv nor extraEnvFrom is set, and config.system_db must come from one" }}
{{- end }}
env:
  - name: WALLE_LOG_FORMAT
    value: {{ $v.logFormat | quote }}
  - name: WALLE_LOG
    value: {{ $v.logLevel | quote }}
  {{- with $v.extraEnv }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
  {{- if $v.sqlite.enabled }}
  {{- /* After extraEnv, and env wins over envFrom: the volume's file is the system DB. */}}
  - name: WALLE_SYSTEM_DB
    value: {{ include "walle.sqliteUrl" . | quote }}
  {{- end }}
{{- $secret := include "walle.secretName" . }}
{{- if or $secret $v.extraEnvFrom }}
envFrom:
  {{- with $secret }}
  - secretRef:
      name: {{ . }}
  {{- end }}
  {{- with $v.extraEnvFrom }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- end }}
{{- end }}

{{/*
The migrate container (the hook Job's and the init container's): the walle image running
`walle migrate`, with the pods' env (without WALLE_SYSTEM_DB_MIGRATIONS), config mount and security
context. Takes (dict "root" $ "env" <parsed walle.env> "resources" <map> "mounts" <list>).
*/}}
{{- define "walle.migrateContainer" -}}
{{- $root := .root -}}
image: {{ include "walle.image" $root }}
imagePullPolicy: {{ $root.Values.image.pullPolicy }}
args:
  - migrate
  {{- if $root.Values.migrations.requireStopped }}
  - --require-stopped
  {{- end }}
{{ toYaml .env }}
{{- with .resources }}
resources:
  {{- toYaml . | nindent 2 }}
{{- end }}
securityContext:
  {{- toYaml $root.Values.securityContext | nindent 2 }}
volumeMounts:
  - name: config
    mountPath: /etc/walle
    readOnly: true
  {{- with .mounts }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- end }}

{{/*
The user's podLabels as YAML (empty when none). The chart's labels win: a key that a selector or
chart label owns is dropped. Takes the podLabels map.
*/}}
{{- define "walle.userPodLabels" -}}
{{- with omit (. | default dict) "app.kubernetes.io/name" "app.kubernetes.io/instance" "app.kubernetes.io/component" "app.kubernetes.io/version" "app.kubernetes.io/managed-by" "helm.sh/chart" }}
{{- toYaml . }}
{{- end }}
{{- end }}

{{/*
A whole pod `template:` body (metadata and spec). Takes (dict "root" $ "role" "<role>" "roles"
"<--roles value>" "values" <walle.roleValues of the role, parsed>). The single role runs without
args (walle's default --roles=all). Pods verify migrations (WALLE_SYSTEM_DB_MIGRATIONS=verify) when
the hook or an init container applies them.
*/}}
{{- define "walle.pod" -}}
{{- $root := .root }}
{{- $v := .values }}
{{- $sel := dict "root" $root "component" .role }}
{{- $env := include "walle.env" $root | fromYaml }}
{{- $strategy := include "walle.migrationsStrategy" $root }}
{{- if has $strategy (list "hook" "initContainer") }}
{{- $_ := set $env "env" (append $env.env (dict "name" "WALLE_SYSTEM_DB_MIGRATIONS" "value" "verify")) }}
{{- end }}
metadata:
  labels:
    {{- include "walle.labels" $sel | nindent 4 }}
    {{- with include "walle.userPodLabels" $v.podLabels }}
    {{- . | nindent 4 }}
    {{- end }}
  annotations:
    checksum/config: {{ include "walle.configYaml" $root | sha256sum }}
    {{- if $root.Values.secrets.create }}
    checksum/secret: {{ toYaml $root.Values.secrets.env | sha256sum }}
    {{- end }}
    {{- with $v.podAnnotations }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  serviceAccountName: {{ include "walle.serviceAccountName" $root }}
  # walle never calls the Kubernetes API.
  automountServiceAccountToken: false
  {{- with $root.Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- $podSecurity := deepCopy $root.Values.podSecurityContext }}
  {{- if and $root.Values.sqlite.enabled (not (hasKey $podSecurity "fsGroup")) }}
  {{- /* The volume's files belong to the pod's group, so the non-root user can write a fresh volume. */}}
  {{- $_ := set $podSecurity "fsGroup" ($podSecurity.runAsGroup | default 65532) }}
  {{- $_ := set $podSecurity "fsGroupChangePolicy" "OnRootMismatch" }}
  {{- end }}
  securityContext:
    {{- toYaml $podSecurity | nindent 4 }}
  terminationGracePeriodSeconds: {{ include "walle.terminationGracePeriodSeconds" $root }}
  {{- with $v.priorityClassName }}
  priorityClassName: {{ . }}
  {{- end }}
  {{- with $v.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with $v.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with $v.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  topologySpreadConstraints:
    {{- if $v.topologySpreadConstraints }}
    {{- toYaml $v.topologySpreadConstraints | nindent 4 }}
    {{- else }}
    - maxSkew: 1
      topologyKey: kubernetes.io/hostname
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          {{- include "walle.selectorLabels" $sel | nindent 10 }}
      matchLabelKeys:
        - pod-template-hash
    {{- end }}
  {{- if eq $strategy "initContainer" }}
  initContainers:
    - name: migrate
      {{- include "walle.migrateContainer" (dict "root" $root "env" (include "walle.env" $root | fromYaml) "resources" $v.resources "mounts" $v.extraVolumeMounts) | nindent 6 }}
  {{- end }}
  containers:
    - name: walle
      image: {{ include "walle.image" $root }}
      imagePullPolicy: {{ $root.Values.image.pullPolicy }}
      {{- if ne .role "single" }}
      args:
        - --roles={{ .roles }}
      {{- end }}
      {{- toYaml $env | nindent 6 }}
      ports:
        # Internal: /livez, /readyz and /metrics, without authentication. No Service exposes it.
        - name: admin
          containerPort: {{ $root.Values.ports.admin }}
          protocol: TCP
        {{- if has .role (list "single" "api") }}
        # The management API and the web UI (when config.api is set); reader and worker pods have none.
        - name: api
          containerPort: {{ $root.Values.ports.api }}
          protocol: TCP
        {{- end }}
      livenessProbe:
        {{- toYaml $root.Values.livenessProbe | nindent 8 }}
      readinessProbe:
        {{- toYaml $root.Values.readinessProbe | nindent 8 }}
      {{- if $root.Values.startupProbe.enabled }}
      startupProbe:
        {{- toYaml (omit $root.Values.startupProbe "enabled") | nindent 8 }}
      {{- end }}
      {{- with $v.resources }}
      resources:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        {{- toYaml $root.Values.securityContext | nindent 8 }}
      volumeMounts:
        - name: config
          mountPath: /etc/walle
          readOnly: true
        {{- if $root.Values.sqlite.enabled }}
        - name: sqlite
          mountPath: {{ include "walle.sqliteDir" $root }}
        {{- end }}
        {{- with $v.extraVolumeMounts }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
  volumes:
    - name: config
      configMap:
        name: {{ include "walle.fullname" $root }}
    {{- if $root.Values.sqlite.enabled }}
    - name: sqlite
      persistentVolumeClaim:
        claimName: {{ include "walle.sqliteClaim" $root }}
    {{- end }}
    {{- with $v.extraVolumes }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end }}
