{{/* The settings of the sink that copies FROM.NAME into the table LAYER.NAME, as JSON. */}}
{{- define "pipeline.sinkConfig" }}
{{- $p := .ctx.v.platform }}
{{- $name := .ctx.name }}
{{- $config := dict
  "topics" (printf "%s.%s" .from $name)
  "key.converter" "org.apache.kafka.connect.storage.StringConverter"
  "value.converter" "io.apicurio.registry.utils.converter.AvroConverter"
  "value.converter.apicurio.registry.url" (printf "%s/apis/registry/v3" $p.registryUrl)
  "iceberg.tables" (printf "%s.%s" .layer $name)
  "iceberg.tables.auto-create-enabled" true
  "iceberg.tables.evolve-schema-enabled" true
  "iceberg.control.topic" (printf "iceberg.control.%s-%s" .layer $name)
  "iceberg.control.commit.interval-ms" 60000
  "iceberg.catalog.type" "rest"
  "iceberg.catalog.uri" $p.catalogUri
  "iceberg.catalog.warehouse" $p.warehouse
  "iceberg.catalog.io-impl" "org.apache.iceberg.aws.s3.S3FileIO"
  "iceberg.catalog.s3.endpoint" $p.s3Endpoint
  "iceberg.catalog.s3.path-style-access" true
  "iceberg.catalog.client.region" "us-east-1"
  "iceberg.catalog.s3.staging-dir" "/mnt/staging" }}
{{- merge (deepCopy (index .ctx.v .layer).config) $config | toJson }}
{{- end }}

{{/* An Iceberg sink: copies every record of FROM.NAME into the table LAYER.NAME. */}}
{{- define "pipeline.sink" }}
{{- $p := .ctx.v.platform }}
{{- $connector := printf "%s-%s" .layer .ctx.name }}
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaConnector
metadata:
  name: {{ $connector }}
  namespace: kafka
  labels:
    strimzi.io/cluster: {{ $p.kafkaCluster }}
spec:
  class: org.apache.iceberg.connect.IcebergSinkConnector
  tasksMax: 1
  # Tables and new fields are created from the record schema. Workers coordinate commits through
  # the control topic, so each record is committed exactly once, one snapshot per interval.
  # S3 keys come from the Connect pod's environment; see platform/connect/connect.yaml.
  config:
    {{- include "pipeline.sinkConfig" . | fromJson | toYaml | nindent 4 }}
{{/* Used only by this connector; the sink needs a control topic of its own. */}}
{{ include "pipeline.topic" (dict "ctx" .ctx "topic" (printf "iceberg.control.%s" $connector) "spec" (dict "partitions" 1)) }}
{{- end }}
