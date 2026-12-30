{{/*
Expand the name of the chart.
*/}}
{{- define "spark-on-k8s.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "spark-on-k8s.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "spark-on-k8s.sparkHistory.fullname" -}}
{{- include "spark-on-k8s.historyName" (include "spark-on-k8s.fullname" .) }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "spark-on-k8s.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "spark-on-k8s.labels" -}}
helm.sh/chart: {{ include "spark-on-k8s.chart" . }}
{{ include "spark-on-k8s.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "spark-on-k8s.selectorLabels" -}}
app.kubernetes.io/name: {{ include "spark-on-k8s.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{/*
Spark history Selector labels
*/}}
{{- define "spark-on-k8s.sparkHistory.selectorLabels" -}}
app.kubernetes.io/name: {{ include "spark-on-k8s.historyName" (include "spark-on-k8s.name" .) }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "spark-on-k8s.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "spark-on-k8s.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Create the name of the service account to use for the history server
*/}}
{{- define "spark-on-k8s.sparkHistory.serviceAccountName" -}}
{{- if .Values.sparkHistory.serviceAccount.create }}
{{- default (include "spark-on-k8s.sparkHistory.fullname" .) .Values.sparkHistory.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.sparkHistory.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* Preserve the legacy ownership default when rbac.create is null/absent. */}}
{{- define "spark-on-k8s.rbacCreate" -}}
{{- if kindIs "bool" .Values.rbac.create -}}
{{- .Values.rbac.create -}}
{{- else -}}
{{- .Values.serviceAccount.create -}}
{{- end -}}
{{- end }}

{{/* Digest selection is shared by the API and independently versioned History Server. */}}
{{- define "spark-on-k8s.image" -}}
{{- if .image.digest -}}
{{- printf "%s@%s" .image.repository .image.digest -}}
{{- else -}}
{{- $tag := default .defaultTag .image.tag -}}
{{- if eq $tag "unreleased" -}}{{- fail "Source chart requires an explicit qualified image.tag or image.digest" -}}{{- end -}}
{{- printf "%s:%s" .image.repository (required .error $tag) -}}
{{- end -}}
{{- end }}

{{/* Preserve normal existing names; disambiguate the suffix collision. */}}
{{- define "spark-on-k8s.historyName" -}}
{{- $candidate := printf "%s-history" (. | trunc 55 | trimSuffix "-") -}}
{{- if eq $candidate . -}}
{{- printf "%s-%s-history" (. | trunc 46 | trimSuffix "-") (. | sha256sum | trunc 8) -}}
{{- else -}}{{ $candidate }}{{- end -}}
{{- end -}}

{{/* Shared RBAC objects must identify both release name and namespace. */}}
{{- define "spark-on-k8s.rbacName" -}}
{{- $name := include "spark-on-k8s.fullname" . -}}
{{- if .Values.rbac.legacyNames -}}{{ $name }}
{{- else -}}
{{- printf "%s-%s" ($name | trunc 49 | trimSuffix "-") (printf "%s/%s" .Release.Namespace $name | sha256sum | trunc 8) -}}
{{- end -}}
{{- end -}}

{{/*
The API's Kubernetes permissions in each namespace it serves. Namespace Roles and the
cluster-wide ClusterRole both render these rules, so the two scopes cannot drift.
*/}}
{{- define "spark-on-k8s.rbacRules" -}}
{{- if .Values.readOnly -}}
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list"]
- apiGroups: [""]
  resources: ["pods/log"]
  verbs: ["get"]
{{- else -}}
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list", "create", "delete"]
- apiGroups: [""]
  resources: ["pods/exec"]
  verbs: ["get", "create"]
- apiGroups: [""]
  resources: ["pods/log"]
  verbs: ["get"]
{{- /* Remote submission's driver Service; its owner reference lets Kubernetes delete it. */}}
- apiGroups: [""]
  resources: ["services"]
  verbs: ["create"]
{{- end }}
- apiGroups: [""]
  resources: ["events"]
  verbs: ["list"]
{{- /* Older releases upgraded with reused values can lack the watch map. */}}
{{- if (.Values.watch | default dict).enabled }}
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["watch"]
{{- end }}
{{- end }}

{{/*
Namespaces the API serves: "*", or a comma-separated list that defaults to the release namespace.
*/}}
{{- define "spark-on-k8s.namespaces" -}}
{{- $value := trim (.Values.namespaces | default "") }}
{{- if eq $value "*" }}*
{{- else if not $value }}{{ .Release.Namespace }}
{{- else }}
{{- $namespaces := list }}
{{- range (splitList "," $value) }}
{{- $namespaces = append $namespaces (trim .) }}
{{- end }}
{{- join "," (uniq $namespaces) }}
{{- end }}
{{- end }}

{{/* A literal API port override changes the listener. Runtime substitutions must match service.port. */}}
{{- define "spark-on-k8s.apiPort" -}}
{{- $port := int .Values.service.port -}}
{{- range .Values.env -}}
{{- if and (eq .name "SPARK_ON_K8S_API_PORT") (hasKey . "value") -}}
{{- $value := .value | toString | trim -}}
{{- if not (contains "$(" $value) -}}
{{- $port = atoi $value -}}
{{- if or (lt $port 1) (gt $port 65535) -}}
{{- fail "SPARK_ON_K8S_API_PORT must be between 1 and 65535" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $port -}}
{{- end }}
