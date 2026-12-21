{{/* Everything a pipeline needs, for the stages it has switched on. */}}
{{- define "pipeline.all" -}}
{{- $v := .Values.pipeline -}}
{{- $s := $v.stages -}}
{{- $ctx := dict "name" .Chart.Name "v" $v "Files" .Files -}}
{{- if $v.batch.run }}
{{ include "pipeline.batch" $ctx }}
{{- else if ne $v.mode "batch" }}
{{ include "pipeline.schemas" $ctx }}
{{- if or $s.ingest $s.bronze $s.clean }}
{{ include "pipeline.topic" (dict "ctx" $ctx "topic" (printf "raw.%s" .Chart.Name) "spec" $v.topics.raw) }}
{{- end }}
{{- if or $s.clean $s.silver $s.gold }}
{{ include "pipeline.topic" (dict "ctx" $ctx "topic" (printf "clean.%s" .Chart.Name) "spec" $v.topics.clean) }}
{{ include "pipeline.topic" (dict "ctx" $ctx "topic" (printf "dlq.%s" .Chart.Name) "spec" $v.topics.dlq) }}
{{- end }}
{{- if $s.ingest }}
{{ include "pipeline.ingest" $ctx }}
{{- end }}
{{- if $s.bronze }}
{{ include "pipeline.sink" (dict "ctx" $ctx "layer" "bronze" "from" "raw") }}
{{- end }}
{{- if $s.clean }}
{{- range $topic, $spec := $v.topics.extra }}
{{ include "pipeline.topic" (dict "ctx" $ctx "topic" $topic "spec" $spec) }}
{{- end }}
{{ include "pipeline.clean" $ctx }}
{{- end }}
{{- if $s.silver }}
{{ include "pipeline.sink" (dict "ctx" $ctx "layer" "silver" "from" "clean") }}
{{- end }}
{{- if $s.gold }}
{{ include "pipeline.gold" $ctx }}
{{- end }}
{{- end }}
{{- end }}

{{- define "pipeline.topic" }}
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: {{ .topic }}
  namespace: kafka
  labels:
    strimzi.io/cluster: {{ .ctx.v.platform.kafkaCluster }}
spec:
  {{- toYaml .spec | nindent 2 }}
{{- end }}

{{/* A stage's image: its own if it names one, otherwise the pipeline's. */}}
{{- define "pipeline.image" -}}
{{ required (printf "pipeline.image or pipeline.%s.image is required" .stage) ((index .ctx.v .stage).image | default .ctx.v.image) }}
{{- end }}

{{- define "pipeline.ledgerTopic" -}}
{{ .v.ingest.ledgerTopic | default (printf "ingest.ledger.%s" .name) }}
{{- end }}
