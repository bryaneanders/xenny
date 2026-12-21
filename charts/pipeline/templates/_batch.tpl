{{/*
One run of the pipeline as a Job, with a Kafka, registry and Connect of its own that last only as
long as the run. Kubernetes starts the containers in order, each once the one before is ready or
done: Kafka and the registry, then topics, ingest and clean, then Connect, and last "finish", which
runs the sinks until the lake has every row and then moves the ingested files to processed/.
*/}}
{{- define "pipeline.batch" }}
{{- $b := .v.batch }}
{{- $s := .v.stages }}
{{- if not (or $s.bronze $s.silver) }}
{{- fail "a batch needs bronze or silver switched on: nothing else it writes outlives its Kafka" }}
{{- end }}
{{- $connect := required "pipeline.batch.connectImage is required" $b.connectImage }}
{{- /* The stages talk to the Kafka and registry in their own pod. */}}
{{- $ctx := dict "name" .name "v" (merge (dict "platform" (dict "kafkaBootstrap" "localhost:9092" "registryUrl" "http://localhost:8081")) (deepCopy .v)) }}
{{- $topics := list (include "pipeline.ledgerTopic" .) (printf "raw.%s" .name) }}
{{- $connectors := dict }}
{{- if $s.bronze }}
{{- $_ := set $connectors (printf "bronze-%s" .name) (include "pipeline.sinkConfig" (dict "ctx" $ctx "layer" "bronze" "from" "raw") | fromJson) }}
{{- end }}
{{- if or $s.clean $s.silver }}
{{- $topics = concat $topics (list (printf "clean.%s" .name) (printf "dlq.%s" .name)) (keys .v.topics.extra | sortAlpha) }}
{{- end }}
{{- if $s.silver }}
{{- $_ := set $connectors (printf "silver-%s" .name) (include "pipeline.sinkConfig" (dict "ctx" $ctx "layer" "silver" "from" "clean") | fromJson) }}
{{- end }}
{{- range $connectors }}
{{- $_ := set . "connector.class" "org.apache.iceberg.connect.IcebergSinkConnector" }}
{{- $_ := set . "tasks.max" 1 }}
{{- $_ := set . "iceberg.control.commit.interval-ms" $b.commitIntervalMs }}
{{- end }}
---
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ .name }}-batch-{{ $b.run }}
  namespace: pipelines
spec:
  # Never retried: a run that failed in "finish" may already have rows in the lake.
  backoffLimit: 0
  activeDeadlineSeconds: {{ $b.deadlineSeconds }}
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels: {app: {{ .name }}-batch}
    spec:
      restartPolicy: Never
      initContainers:
        # A one-node Kafka, from the Connect image because it is the Kafka image plus our plugins.
        - name: kafka
          image: {{ $connect }}
          # Runs beside the steps after it and stops when the last one ends; so do registry and connect.
          restartPolicy: Always
          command: [sh, -c]
          args:
            - |
              cat > /tmp/server.properties <<EOF
              process.roles=broker,controller
              node.id=1
              controller.quorum.voters=1@localhost:9093
              listeners=PLAINTEXT://:9092,CONTROLLER://:9093
              advertised.listeners=PLAINTEXT://localhost:9092
              controller.listener.names=CONTROLLER
              listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
              log.dirs=/data/kafka
              offsets.topic.replication.factor=1
              transaction.state.log.replication.factor=1
              transaction.state.log.min.isr=1
              EOF
              /opt/kafka/bin/kafka-storage.sh format --ignore-formatted \
                -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c /tmp/server.properties
              exec /opt/kafka/bin/kafka-server-start.sh /tmp/server.properties
          env:
            - {name: LOG_DIR, value: /tmp/logs}
            - {name: KAFKA_HEAP_OPTS, value: -Xmx512m}
          startupProbe:
            tcpSocket: {port: 9092}
            periodSeconds: 2
            failureThreshold: 60
          volumeMounts:
            - {name: kafka, mountPath: /data}
          resources:
            requests: {memory: 1Gi, cpu: 250m}
            limits: {memory: 1Gi}
        # Keeps its schemas in memory; the stages register their own as they first use them.
        - name: registry
          image: {{ $b.registryImage }}
          restartPolicy: Always
          env:
            # 8080 is the cleaner's metrics port.
            - {name: QUARKUS_HTTP_PORT, value: "8081"}
          startupProbe:
            httpGet: {path: /health/ready, port: 9000}
            periodSeconds: 2
            failureThreshold: 60
          resources:
            requests: {memory: 512Mi, cpu: 100m}
            limits: {memory: 1Gi}
        - name: topics
          image: {{ $connect }}
          command: [sh, -ec]
          args:
            - |
              for topic in {{ join " " $topics }}; do
                /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$topic"
              done
        - name: ingest
          image: {{ include "pipeline.image" (dict "ctx" . "stage" "ingest") }}
          args: [ingest, --once{{ with $b.path }}, {{ . | quote }}{{ end }}]
          env:
            {{- include "pipeline.ingestEnv" $ctx | nindent 12 }}
            - {name: REGISTRY_AUTO_REGISTER, value: "true"}
            # Files stay in place until "finish", so a run that fails before then can just run again.
            - {name: KEEP_FILES, value: "true"}
          envFrom:
            - secretRef: {name: s3-credentials}
          volumeMounts:
            - {name: work, mountPath: /work}
          resources:
            {{- toYaml .v.ingest.resources | nindent 12 }}
        {{- if $s.clean }}
        - name: clean
          image: {{ include "pipeline.image" (dict "ctx" . "stage" "clean") }}
          args: [clean, --once]
          env:
            {{- include "pipeline.cleanEnv" $ctx | nindent 12 }}
            - {name: REGISTRY_AUTO_REGISTER, value: "true"}
          volumeMounts:
            - {name: state, mountPath: /state}
          resources:
            {{- toYaml .v.clean.resources | nindent 12 }}
        {{- end }}
        - name: connect
          image: {{ $connect }}
          restartPolicy: Always
          command: [sh, -c]
          args:
            - |
              cat > /tmp/connect.properties <<EOF
              bootstrap.servers=localhost:9092
              group.id=connect
              key.converter=org.apache.kafka.connect.storage.StringConverter
              value.converter=org.apache.kafka.connect.storage.StringConverter
              config.storage.topic=connect-configs
              offset.storage.topic=connect-offsets
              status.storage.topic=connect-status
              config.storage.replication.factor=1
              offset.storage.replication.factor=1
              status.storage.replication.factor=1
              plugin.path=/opt/kafka/plugins
              consumer.isolation.level=read_committed
              # The sink looks for commit requests only when Connect calls it: with new records, or on
              # this timer. A batch's topics are read within seconds, and at the default of a minute
              # the sink never manages to join its control topic.
              offset.flush.interval.ms=1000
              EOF
              exec /opt/kafka/bin/connect-distributed.sh /tmp/connect.properties
          env:
            - {name: LOG_DIR, value: /tmp/logs}
            - {name: KAFKA_HEAP_OPTS, value: -Xms1g -Xmx1g}
            - {name: AWS_REGION, value: us-east-1}
          envFrom:
            - secretRef: {name: s3-credentials}
          startupProbe:
            httpGet: {path: /connectors, port: 8083}
            periodSeconds: 2
            failureThreshold: 60
          volumeMounts:
            - {name: staging, mountPath: /mnt/staging}
          resources:
            requests: {memory: 2Gi, cpu: 250m}
            limits: {memory: 2Gi}
      containers:
        - name: finish
          # Ingest's image, because the last thing this step does is file what ingest read.
          image: {{ include "pipeline.image" (dict "ctx" . "stage" "ingest") }}
          args: [finish]
          env:
            {{- include "pipeline.ingestEnv" $ctx | nindent 12 }}
            - {name: CONNECT_URL, value: http://localhost:8083}
            # The sinks to run, as connector name -> settings.
            - {name: CONNECTORS, value: {{ $connectors | toJson | quote }}}
          envFrom:
            - secretRef: {name: s3-credentials}
          resources:
            requests: {memory: 512Mi, cpu: 100m}
            limits: {memory: 512Mi}
      volumes:
        - {name: kafka, emptyDir: {}}
        - name: work
          emptyDir: {sizeLimit: {{ .v.ingest.workSize }}}
        - name: state
          emptyDir: {sizeLimit: {{ .v.clean.stateSize }}}
        - name: staging
          emptyDir: {sizeLimit: 2Gi}
{{- end }}
