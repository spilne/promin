{{- define "zorya.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- define "zorya.fullname" -}}
{{- if .Values.fullnameOverride }}{{ .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}{{ else }}{{ printf "%s-%s" .Release.Name (include "zorya.name" .) | trunc 63 | trimSuffix "-" }}{{ end }}
{{- end }}
{{- define "zorya.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | quote }}
app.kubernetes.io/name: {{ include "zorya.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}
{{- define "zorya.selectorLabels" -}}
app.kubernetes.io/name: {{ include "zorya.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
{{- define "zorya.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}{{ default (include "zorya.fullname" .) .Values.serviceAccount.name }}{{ else }}{{ default "default" .Values.serviceAccount.name }}{{ end }}
{{- end }}
{{- define "zorya.secretName" -}}
{{- default (include "zorya.fullname" .) .Values.secrets.existingSecret }}
{{- end }}
{{- define "zorya.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}
