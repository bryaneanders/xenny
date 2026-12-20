{{/* Gold comes from two files in the pipeline's folder; either may be left out. */}}
{{- define "pipeline.gold" }}
{{- $p := .v.platform }}
{{- with .Files.Get "clickhouse.sql" }}
---
# A Job applies schema.sql after every sync, so every statement must be safe to rerun (IF NOT EXISTS).
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $.name }}-clickhouse
  namespace: warehouse
data:
  schema.sql: |
    {{- . | nindent 4 }}
---
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ $.name }}-clickhouse-schema
  namespace: warehouse
  annotations:
    argocd.argoproj.io/hook: PostSync
    argocd.argoproj.io/hook-delete-policy: BeforeHookCreation
spec:
  # Retries while ClickHouse is still starting on a fresh cluster.
  backoffLimit: 10
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: apply
          image: {{ $p.clickhouseImage }}
          command: [clickhouse-client, --host, {{ $p.clickhouseHost }}, --user, ingest, --queries-file, /sql/schema.sql]
          env:
            - name: CLICKHOUSE_PASSWORD
              valueFrom: {secretKeyRef: {name: clickhouse-users, key: ingest}}
          volumeMounts:
            - {name: sql, mountPath: /sql}
      volumes:
        - name: sql
          configMap: {name: {{ $.name }}-clickhouse}
{{- end }}
{{- with .Files.Get "dashboard.json" }}
---
# Grafana loads any ConfigMap with this label.
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $.name }}-dashboard
  namespace: monitoring
  labels:
    grafana_dashboard: "1"
data:
  {{ $.name }}.json: |
    {{- . | nindent 4 }}
{{- end }}
{{- end }}
