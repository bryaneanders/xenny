{{/* The settings ingest reads; the last step of a batch reads them too, to file what was ingested. */}}
{{- define "pipeline.ingestEnv" }}
{{- $p := .v.platform -}}
- {name: KAFKA_BOOTSTRAP_SERVERS, value: {{ $p.kafkaBootstrap | quote }}}
- {name: REGISTRY_URL, value: "{{ $p.registryUrl }}/apis/registry/v3"}
- {name: S3_ENDPOINT, value: {{ $p.s3Endpoint | quote }}}
- {name: S3_BUCKET, value: {{ $p.landingBucket | quote }}}
- {name: S3_PREFIX, value: {{ .name }}/}
- {name: TOPIC, value: raw.{{ .name }}}
- {name: LEDGER_TOPIC, value: {{ include "pipeline.ledgerTopic" . }}}
- {name: WORK_DIR, value: /work}
- {name: JAVA_TOOL_OPTIONS, value: {{ .v.ingest.javaOptions | quote }}}
{{- end }}

{{- define "pipeline.ingest" }}
{{ include "pipeline.topic" (dict "ctx" . "topic" (include "pipeline.ledgerTopic" .) "spec" (dict "partitions" 1 "config" (dict "cleanup.policy" "compact"))) }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .name }}-ingest
  namespace: pipelines
spec:
  replicas: 1
  # Never two at once: both would ingest the same files.
  strategy:
    type: Recreate
  selector:
    matchLabels: {app: {{ .name }}-ingest}
  template:
    metadata:
      labels: {app: {{ .name }}-ingest}
    spec:
      containers:
        - name: ingest
          image: {{ include "pipeline.image" (dict "ctx" . "stage" "ingest") }}
          # An image may hold every stage of the pipeline; the argument picks one.
          args: [ingest]
          env:
            {{- include "pipeline.ingestEnv" . | nindent 12 }}
          # AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, created by bootstrap/install.sh.
          envFrom:
            - secretRef: {name: s3-credentials}
          volumeMounts:
            - {name: work, mountPath: /work}
          resources:
            {{- toYaml .v.ingest.resources | nindent 12 }}
      volumes:
        - name: work
          emptyDir: {sizeLimit: {{ .v.ingest.workSize }}}
{{- end }}
