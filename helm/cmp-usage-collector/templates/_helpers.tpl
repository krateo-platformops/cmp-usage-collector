{{- define "cmp-usage-collector.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "cmp-usage-collector.fullname" -}}
{{- if eq .Release.Name .Chart.Name }}{{ .Chart.Name }}{{ else }}{{ printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}{{ end }}
{{- end }}

{{- define "cmp-usage-collector.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "cmp-usage-collector.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* The showback ingress NetworkPolicy admits by app.kubernetes.io/name and app.kubernetes.io/component. */}}
{{- define "cmp-usage-collector.selectorLabels" -}}
app.kubernetes.io/name: {{ include "cmp-usage-collector.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "cmp-usage-collector.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}{{ default (include "cmp-usage-collector.fullname" .) .Values.serviceAccount.name }}{{ else }}{{ default "default" .Values.serviceAccount.name }}{{ end }}
{{- end }}

{{/*
The sampler election of a workload (docs/design.md, "Restarts and upgrades"): a coordination.k8s.io Lease in the release
namespace; only the holder samples. Called with (dict "root" . "component" "host-meter").
*/}}
{{- define "cmp-usage-collector.leaseName" -}}
{{- printf "%s-%s" (include "cmp-usage-collector.fullname" .root) .component -}}
{{- end }}

{{- define "cmp-usage-collector.leaseEnv" -}}
{{- if .root.Values.lease.enabled }}
- name: CMP_USAGE_COLLECTOR_LEASE_NAME
  value: {{ include "cmp-usage-collector.leaseName" . | quote }}
- name: CMP_USAGE_COLLECTOR_LEASE_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: CMP_USAGE_COLLECTOR_LEASE_IDENTITY
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: CMP_USAGE_COLLECTOR_LEASE_DURATION
  value: {{ .root.Values.lease.duration | quote }}
- name: CMP_USAGE_COLLECTOR_LEASE_RENEW_DEADLINE
  value: {{ .root.Values.lease.renewDeadline | quote }}
- name: CMP_USAGE_COLLECTOR_LEASE_RETRY_PERIOD
  value: {{ .root.Values.lease.retryPeriod | quote }}
{{- end }}
{{- end }}
