# GophProfile в Kubernetes

```mermaid
flowchart LR
    Client[Клиент] --> Ingress[Ingress и доверенный шлюз]
    subgraph K8s[Kubernetes]
        Ingress --> API[HTTP Service]
        API --> Server[Deployment server]
        HPA[HPA CPU и память] -.-> Server
        Server --> PG[(PostgreSQL: метаданные, inbox и outbox)]
        Server --> S3[(S3: оригиналы и миниатюры)]
        Worker[Deployment worker] --> PG
        Worker <--> Kafka[Kafka: события и DLQ]
        Worker --> S3
        Job[Helm Job: миграции] --> PG
        Server --> Metrics[Внутренний Metrics Service]
        Worker --> Metrics
        Monitor[ServiceMonitor] -.-> Metrics
        Prometheus[Prometheus] -.-> Monitor
        Server -.-> OTLP[OTLP-коллектор]
        Worker -.-> OTLP
    end
```

## Локальный кластер

Нужны Kubernetes 1.29+, Helm, Docker и StorageClass по умолчанию. Выберите локальный контекст явно, например `rancher-desktop` или `kind-gophprofile`. Для проверки Ingress установите контроллер Traefik в namespace `traefik`. Для работы HPA нужен Metrics Server, который обслуживает `metrics.k8s.io`. Прямой доступ через port-forward не требует Ingress.

Соберите образы в Docker-окружении кластера. В Rancher Desktop выберите Moby.

```sh
docker build -t gophprofile:local .
docker build -f docker/minio.Dockerfile -t gophprofile-minio:local .
```

Для кластера kind с именем `gophprofile` загрузите образы в узлы.

```sh
kind load docker-image --name gophprofile gophprofile:local gophprofile-minio:local
```

Создайте namespace и Secret один раз. Пароль базы должен совпадать с паролем в DSN. Команды создают новые значения для чистого развёртывания. При обновлении релиза используйте действующий Secret и уже созданные PVC.

```sh
context=kind-gophprofile
kubectl --context "$context" create namespace gophprofile
postgres_password=$(openssl rand -hex 24)
s3_password=$(openssl rand -hex 24)
kubectl --context "$context" -n gophprofile create secret generic gophprofile-credentials \
  --from-literal=POSTGRES_PASSWORD="$postgres_password" \
  --from-literal=DATABASE_URL="postgres://gophprofile:$postgres_password@gophprofile-postgres:5432/gophprofile?sslmode=disable" \
  --from-literal=S3_ACCESS_KEY=gophprofile \
  --from-literal=S3_SECRET_KEY="$s3_password"
unset postgres_password s3_password

helm upgrade --install gophprofile deploy/helm/gophprofile \
  --kube-context "$context" -n gophprofile \
  -f deploy/helm/gophprofile/values-local.yaml --wait --timeout 8m
kubectl --context "$context" -n gophprofile get pods,svc,ingress,hpa,pvc
kubectl --context "$context" -n gophprofile port-forward svc/gophprofile-http 8080:8080
```

Откройте http://127.0.0.1:8080 или запустите в другом терминале `python3 scripts/smoke.py`. Для проверки через Ingress направьте `gophprofile.localhost` на слушатель Traefik или используйте port-forward до его Service с заголовком `Host: gophprofile.localhost`.

Локальный профиль запускает одноэкземплярные PostgreSQL, Kafka и MinIO с PVC. Приложения выполняют миграции при первом старте под блокировкой Goose, пока создаётся PostgreSQL. Хуки Helm `post-install` и `post-upgrade` повторно проверяют применение встроенных миграций. Флаг `-migrate` обращается только к PostgreSQL. Не удаляйте PVC при обновлении. Если требуется вывести старую версию приложения после миграции, используйте обратно совместимую схему либо восстановите данные из резервной копии.

## Production-профиль

Чарт подключается к заранее созданным PostgreSQL, Kafka и S3. В файле параметров окружения задайте настоящий адрес Ingress, TLS Secret, реестр и неизменяемый тег образа, `app.kafkaBrokers`, `app.s3Endpoint`, политику egress и при наличии `app.otlpEndpoint`. DSN и ключи S3 передавайте через существующий Secret с ключами `DATABASE_URL`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`. Для удалённой базы укажите TLS в DSN. Kafka использует текущий протокол клиента PLAINTEXT и рассчитана на приватную сеть.

```sh
helm upgrade --install gophprofile deploy/helm/gophprofile \
  --kube-context "$context" -n gophprofile \
  -f deploy/helm/gophprofile/values-production.yaml \
  -f environment.yaml --wait --timeout 8m
```

- Helm запускает Job до установки и обновления Deployment. Secret и PostgreSQL должны быть доступны до первого запуска Helm. При включённой изоляции namespace разрешите миграционному Pod доступ к DNS и PostgreSQL. После установки эти правила задаёт чарт. Укажите адреса PostgreSQL в `networkPolicy.externalMigrationEgress`, а адреса PostgreSQL, Kafka, S3 и OTLP-коллектора в `networkPolicy.externalEgress`. Формат обоих параметров совпадает с `spec.egress` Kubernetes NetworkPolicy.
- `ingressPeers`, `metricsPeers` и `dnsPeers` задают namespace и метки разрешённых Pod. Сверьте их с кластером. CNI должен применять NetworkPolicy. Публичный Service направляет только HTTP-трафик на порт 8080. Метрики доступны по отдельному внутреннему порту 9091.
- У приложения нет прав Kubernetes API, токен ServiceAccount не монтируется. Контейнеры приложения и Job используют UID 10001, RuntimeDefault seccomp, сброшенные capabilities и файловую систему только для чтения с отдельным `/tmp`. Секреты отделены от ConfigMap. При обновлении внешнего Secret перезапустите оба Deployment после согласованной ротации учётных данных.
- Перед публикацией подключите доверенный шлюз, который аутентифицирует пользователя, удаляет входящий `X-User-ID` и выставляет значение по проверенной идентичности. Прямой доступ клиентов к Service должен быть закрыт. Учебная конфигурация использует заголовок напрямую.
- `/livez` проверяет процесс, `/health` проверяет зависимости. При SIGTERM новые проверки готовности получают 503, HTTP-сервер завершает текущие запросы в пределах `app.shutdownTimeout`, worker оставляет неподтверждённые Kafka-сообщения для повторной доставки. Время завершения Pod включает остановку сервера и сброс буфера трассировки.

## Circuit breaker

PostgreSQL, S3 и отправка событий в Kafka используют circuit breaker. После пяти последовательных сетевых или временных серверных ошибок новые операции приостанавливаются на 10 секунд. Затем допускается один пробный вызов. Успех возобновляет работу. Для Kafka consumer отказы подключения учитываются отдельно по адресу брокера. При чтении S3 breaker учитывает обрыв потока и пропускает досрочные закрытия клиентом. Если breaker блокирует новый HTTP-запрос, клиент получает 503 с `Retry-After`. Worker сохраняет существующую повторную доставку.

## Метрики и алерты

При `monitoring.enabled=true` Helm создаёт ServiceMonitor, PrometheusRule и ConfigMap с дашбордом Grafana. Установите Prometheus Operator и kube-state-metrics, например через kube-prometheus-stack. Prometheus должен выбирать ServiceMonitor и PrometheusRule в namespace приложения. Укажите подходящую метку через `monitoring.labels`, например `release=monitor` для релиза kube-prometheus-stack с таким именем. В `metricsPeers` разрешите Pod Prometheus доступ к порту 9091.

Включите Grafana sidecar для ConfigMap с меткой `grafana_dashboard=1` и настройте поиск в namespace приложения. Укажите UID источника Prometheus в `monitoring.grafanaDatasourceUID` (по умолчанию `prometheus`). Дашборд **GophProfile · Kubernetes** показывает готовые узлы, доступные Pod, фактическое и целевое число реплик HPA, доступность целей Prometheus, HTTP-статусы и P95 задержки. Метрики узлов, Deployment и HPA поступают из kube-state-metrics.

| Алерт | Условие |
| --- | --- |
| `GophProfileHighHTTPErrorRatio` | Доля HTTP 5xx выше 5% за 5 минут при не менее 20 запросах. Условие сохраняется 2 минуты. |
| `GophProfileHighHTTPLatency` | P95 выше 500 мс за 5 минут при не менее 20 запросах. Условие сохраняется 2 минуты. |
| `GophProfileTargetDown` | Цель недоступна или список целей пуст 1 минуту. |

Алерты видны в интерфейсе Prometheus. Для доставки уведомлений настройте получатели Alertmanager в используемом окружении.

HPA меняет число реплик API от 2 до 10 при целевой загрузке 70% CPU или 80% памяти.

```sh
kubectl --context "$context" -n gophprofile get hpa,servicemonitor
kubectl --context "$context" -n gophprofile top pods
kubectl --context "$context" -n gophprofile logs deployment/gophprofile-server
kubectl --context "$context" -n gophprofile logs deployment/gophprofile-worker
```

Тестовый workflow проверяет Helm, развёртывает сервис в отдельном kind-кластере и проверяет миграции, HTTP API через Ingress, трафик на нескольких репликах, рост числа готовых реплик под нагрузкой, сетевую изоляцию, алерты и дашборд с метриками кластера. Во время остановки MinIO readiness убирает Pod из маршрутизации без перезапуска, после восстановления хранилища трафик возвращается. Спецификация маршрутов и форматов ответов находится в [OpenAPI](openapi.yaml).
