{{- define "gateway.labels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name }}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .command }}
{{- end -}}

{{- define "gateway.container" -}}
name: {{ .command }}
image: {{ required "image is required" .root.Values.image | quote }}
imagePullPolicy: {{ .root.Values.imagePullPolicy }}
command: [spark-on-k8s-gateway]
args: [{{ .command }}, --config, /etc/gateway/config.json{{ if .waitScheduler }}, --wait-scheduler{{ end }}]
env:
  - {name: HOME, value: /tmp}
  - {name: PYTHONDONTWRITEBYTECODE, value: "1"}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: [ALL]
volumeMounts:
  - {name: tmp, mountPath: /tmp}
  - {name: config, mountPath: /etc/gateway/config.json, subPath: config.json, readOnly: true}
  {{- if eq .command "check" }}
  - {name: database, mountPath: /etc/gateway/secrets/database, subPath: database, readOnly: true}
  {{- else }}
  - {name: database, mountPath: /etc/gateway/secrets, readOnly: true}
  {{- end }}
  {{- if eq .command "serve" }}
  - {name: tls, mountPath: /etc/gateway/tls, readOnly: true}
  {{- end }}
{{- end -}}

{{- define "gateway.pod" -}}
metadata:
  labels:
    {{- include "gateway.labels" . | nindent 4 }}
  annotations:
    checksum/config: {{ include (print .root.Template.BasePath "/config.yaml") .root | sha256sum }}
spec:
  {{- $compute := or (eq .command "controller") (eq .command "scheduler") }}
  serviceAccountName: gw-{{ .root.Release.Name }}{{ if $compute }}-{{ .command }}{{ end }}
  automountServiceAccountToken: {{ $compute }}
  {{- with .root.Values.imagePullSecrets }}
  imagePullSecrets: {{ . | toJson }}
  {{- end }}
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile:
      type: RuntimeDefault
  {{- if eq .command "migrate" }}
  restartPolicy: Never
  {{- if .root.Values.scheduler.enabled }}
  initContainers:
    - {{- include "gateway.container" . | nindent 6 }}
  {{- end }}
  {{- else }}
  {{- if eq .command "controller" }}
  {{- $grace := 75 }}
  {{- range .root.Values.profiles }}
    {{- $grace = max $grace (add .startup_seconds 15) }}
  {{- end }}
  # Allow an already claimed create or delete to finish on SIGTERM.
  terminationGracePeriodSeconds: {{ $grace }}
  {{- else }}
  {{- /* Allow a scheduler to persist the driver receipt through its 90-second claim. */}}
  terminationGracePeriodSeconds: {{ if eq .command "scheduler" }}105{{ else }}45{{ end }}
  {{- end }}
  topologySpreadConstraints:
    {{- $context := . }}
    {{- range $domain := list "kubernetes.io/hostname" "topology.kubernetes.io/zone" }}
    - maxSkew: 1
      topologyKey: {{ $domain | quote }}
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          {{- include "gateway.labels" $context | nindent 10 }}
    {{- end }}
  initContainers:
    {{- $wait := and .root.Values.scheduler.enabled (or (eq .command "scheduler") (eq .command "serve")) }}
    - {{- include "gateway.container" (dict "command" "check" "root" .root "waitScheduler" $wait) | nindent 6 }}
  {{- end }}
  containers:
    {{- if and (eq .command "migrate") .root.Values.scheduler.enabled }}
    - {{- include "gateway.container" (dict "command" "scheduler-configure" "root" .root) | nindent 6 }}
    {{- else }}
    - {{- include "gateway.container" . | nindent 6 }}
      {{- if ne .command "migrate" }}
      resources: {{ (index .root.Values .command).resources | toJson }}
      {{- end }}
      {{- if eq .command "serve" }}
      ports:
        - {name: https, containerPort: 8443}
        - {name: grpcs, containerPort: 15002}
      readinessProbe:
        httpGet: {scheme: HTTPS, port: https, path: /readyz}
        periodSeconds: 2
        failureThreshold: 1
        timeoutSeconds: 5
      livenessProbe:
        httpGet: {scheme: HTTPS, port: https, path: /healthz}
        timeoutSeconds: 5
        failureThreshold: 6
      {{- end }}
  {{- end }}
  volumes:
    - name: tmp
      emptyDir: {}
    - name: config
      configMap:
        name: gw-{{ .root.Release.Name }}
    - name: database
      secret:
        secretName: {{ required "existingSecret is required" .root.Values.existingSecret | quote }}
        defaultMode: 0440
        items:
          - {key: database, path: database}
          {{- if or (eq .command "serve") (eq .command "scheduler") }}
          - {key: identities.json, path: identities.json}
          {{- end }}
    {{- if eq .command "serve" }}
    - name: tls
      secret:
        secretName: {{ required "tlsSecret is required" .root.Values.tlsSecret | quote }}
        defaultMode: 0440
        items:
          - {key: tls.crt, path: tls.crt}
          - {key: tls.key, path: tls.key}
    {{- end }}
{{- end -}}
