{{- define "pipeline.cleanEnv" }}
{{- $p := .v.platform -}}
- {name: KAFKA_BOOTSTRAP_SERVERS, value: {{ $p.kafkaBootstrap | quote }}}
- {name: REGISTRY_URL, value: "{{ $p.registryUrl }}/apis/registry/v3"}
{{- range $name, $value := .v.clean.env }}
- {name: {{ $name }}, value: {{ $value | quote }}}
{{- end }}
# A subfolder, so Kafka Streams owns it and can set its permissions.
- {name: STATE_DIR, value: /state/streams}
- {name: JAVA_TOOL_OPTIONS, value: {{ .v.clean.javaOptions | quote }}}
{{- end }}

{{- define "pipeline.clean" }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .name }}-cleaner
  namespace: pipelines
spec:
  replicas: 1
  selector:
    matchLabels: {app: {{ .name }}-cleaner}
  template:
    metadata:
      labels: {app: {{ .name }}-cleaner}
    spec:
      containers:
        - name: cleaner
          image: {{ include "pipeline.image" (dict "ctx" . "stage" "clean") }}
          args: [clean]
          env:
            {{- include "pipeline.cleanEnv" . | nindent 12 }}
          ports:
            - {name: metrics, containerPort: 8080}
          volumeMounts:
            - {name: state, mountPath: /state}
          resources:
            {{- toYaml .v.clean.resources | nindent 12 }}
      volumes:
        # The dedupe store; rebuilt from its changelog topic if the pod moves.
        - name: state
          emptyDir: {sizeLimit: {{ .v.clean.stateSize }}}
---
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: {{ .name }}-cleaner
  namespace: pipelines
spec:
  selector:
    matchLabels: {app: {{ .name }}-cleaner}
  podMetricsEndpoints:
    - {port: metrics, path: /metrics}
---
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: {{ .name }}-alerts
  namespace: pipelines
spec:
  groups:
    - name: {{ .name }}
      rules:
        - alert: {{ .name | title }}RejectRateHigh
          expr: |
            sum(rate({{ .name }}_rejected_total[5m]))
              / (sum(rate({{ .name }}_rejected_total[5m])) + sum(rate({{ .name }}_cleaned_total[5m]))) > {{ .v.clean.rejectRateAlert }}
          for: 2m
          labels: {notify: phone}
          annotations:
            summary: "The cleaner is rejecting {{ "{{ $value | humanizePercentage }}" }} of {{ .name }}; check dlq.{{ .name }}."
{{- end }}
