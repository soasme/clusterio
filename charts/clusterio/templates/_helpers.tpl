{{- define "clusterio.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "clusterio.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Every first member, pod name=stable DNS name:port, as CLUSTERIO_PEERS takes them. */}}
{{- define "clusterio.peers" -}}
{{- $name := include "clusterio.fullname" . -}}
{{- $peers := list -}}
{{- range $i := until (int .Values.members) -}}
{{- $peers = append $peers (printf "%s-%d=%s-%d.%s.%s.svc.%s:%d" $name $i $name $i $name $.Release.Namespace $.Values.clusterDomain (int $.Values.port)) -}}
{{- end -}}
{{- join "," $peers -}}
{{- end -}}

{{/* The pods: replicas if set, else the first members. */}}
{{- define "clusterio.replicas" -}}
{{- if kindIs "invalid" .Values.replicas -}}{{ int .Values.members }}{{- else -}}{{ int .Values.replicas }}{{- end -}}
{{- end -}}
