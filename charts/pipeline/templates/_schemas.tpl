{{/* Registers the pipeline's schemas/*.avsc; each file is named after its registry subject. */}}
{{- define "pipeline.schemas" }}
{{- $files := .Files.Glob "schemas/*.avsc" }}
{{- if $files }}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .name }}-schemas
  namespace: kafka
data:
  {{- range $path, $_ := $files }}
  {{ base $path }}: |
    {{- $.Files.Get $path | nindent 4 }}
  {{- end }}
---
# Runs during every sync, not after it: the stages can't start until their schemas exist.
apiVersion: batch/v1
kind: Job
metadata:
  name: register-{{ .name }}-schemas
  namespace: kafka
  annotations:
    argocd.argoproj.io/hook: Sync
    argocd.argoproj.io/hook-delete-policy: BeforeHookCreation
spec:
  # Retries while the registry is still starting on a fresh cluster.
  backoffLimit: 10
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: register
          image: python:3.13-alpine
          command: [python, /script/register.py]
          env:
            - {name: REGISTRY_URL, value: {{ .v.platform.registryUrl | quote }}}
            - {name: SCHEMA_DIR, value: /schemas}
          volumeMounts:
            - {name: script, mountPath: /script}
            - {name: schemas, mountPath: /schemas}
      volumes:
        # register.py comes from the schemas app (schemas/kustomization.yaml).
        - name: script
          configMap: {name: schemas}
        - name: schemas
          configMap: {name: {{ .name }}-schemas}
{{- end }}
{{- end }}
