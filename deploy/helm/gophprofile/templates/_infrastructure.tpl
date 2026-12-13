{{- define "gophprofile.postgres" -}}
ports:
  - name: postgres
    containerPort: 5432
env:
  - name: POSTGRES_DB
    value: gophprofile
  - name: POSTGRES_USER
    value: gophprofile
  - name: PGDATA
    value: /var/lib/postgresql/data/pgdata
  - name: POSTGRES_PASSWORD
    valueFrom:
      secretKeyRef:
        name: {{ include "gophprofile.secret" . }}
        key: POSTGRES_PASSWORD
volumeMounts:
  - name: data
    mountPath: /var/lib/postgresql/data
readinessProbe:
  exec:
    command: ["pg_isready", "-h", "127.0.0.1", "-U", "gophprofile", "-d", "gophprofile"]
  periodSeconds: 3
resources:
  requests: {cpu: 100m, memory: 128Mi}
  limits: {cpu: "1", memory: 512Mi}
{{- end -}}

{{- define "gophprofile.kafka" -}}
ports:
  - name: kafka
    containerPort: 9092
env:
  - name: CLUSTER_ID
    value: {{ .Values.infrastructure.kafka.clusterID | quote }}
  - name: KAFKA_NODE_ID
    value: "1"
  - name: KAFKA_PROCESS_ROLES
    value: broker,controller
  - name: KAFKA_LISTENERS
    value: "PLAINTEXT://:9092,CONTROLLER://:9093"
  - name: KAFKA_ADVERTISED_LISTENERS
    value: "PLAINTEXT://{{ include "gophprofile.name" . }}-kafka:9092"
  - name: KAFKA_LISTENER_SECURITY_PROTOCOL_MAP
    value: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"
  - name: KAFKA_CONTROLLER_LISTENER_NAMES
    value: CONTROLLER
  - name: KAFKA_INTER_BROKER_LISTENER_NAME
    value: PLAINTEXT
  - name: KAFKA_CONTROLLER_QUORUM_VOTERS
    value: "1@localhost:9093"
  - name: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR
    value: "1"
  - name: KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR
    value: "1"
  - name: KAFKA_TRANSACTION_STATE_LOG_MIN_ISR
    value: "1"
  - name: KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS
    value: "0"
  - name: KAFKA_LOG_DIRS
    value: /var/lib/kafka/data
  - name: KAFKA_HEAP_OPTS
    value: "-Xms256m -Xmx384m"
volumeMounts:
  - name: data
    mountPath: /var/lib/kafka/data
readinessProbe:
  tcpSocket:
    port: kafka
  periodSeconds: 3
resources:
  requests: {cpu: 250m, memory: 512Mi}
  limits: {cpu: "2", memory: 1Gi}
{{- end -}}

{{- define "gophprofile.minio" -}}
args: ["server", "/data", "--console-address", ":9001"]
ports:
  - name: s3
    containerPort: 9000
env:
  - name: MINIO_ROOT_USER
    valueFrom:
      secretKeyRef:
        name: {{ include "gophprofile.secret" . }}
        key: S3_ACCESS_KEY
  - name: MINIO_ROOT_PASSWORD
    valueFrom:
      secretKeyRef:
        name: {{ include "gophprofile.secret" . }}
        key: S3_SECRET_KEY
volumeMounts:
  - name: data
    mountPath: /data
readinessProbe:
  httpGet:
    path: /minio/health/ready
    port: s3
  periodSeconds: 3
resources:
  requests: {cpu: 100m, memory: 128Mi}
  limits: {cpu: "1", memory: 512Mi}
{{- end -}}
