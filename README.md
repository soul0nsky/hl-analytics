# hl-analytics

Сервис на Go для приёма потоковых метрик устройств (IoT, API) со статистической аналитикой нагрузки и
развёртыванием в Kubernetes (Minikube): Redis для окон и кэша, HPA по CPU, Ingress NGINX, Prometheus,
Grafana, Alertmanager, нагрузочный тест Locust.

## Что делает

- `POST /ingest` принимает событие `{"device_id","timestamp","cpu","rps"}` (необязательное поле `injected` — bool,
  разметка синтетики для оценки детектора; неизвестные поля отклоняются) и сразу отвечает `202`. Событие
  уходит в канал своего шарда (хеш `device_id`), горутина-воркер считает статистику и пишет результат в Redis.
- **Прогноз** нагрузки — скользящее среднее по окну 50 последних событий устройства.
- **Аномалия** — `|z| > 2`, где `z = (x − среднее окна) / σ окна`. Пока в окне меньше 50 значений, вердикта нет.
- `GET /analyze?device=…` возвращает прогноз, σ, min/max/p95, тренд, последний z и число аномалий.
  Ответ кэшируется на 1 с на каждом уровне (cache-aside): L1 в памяти пода и Redis, заголовок
  `X-Cache: HIT-LOCAL|HIT|MISS`.
- `GET /metrics` отдаёт метрики Prometheus: RPS и latency (`http_requests_total`, `http_request_duration_seconds`),
  `anomaly_rate` (доля аномалий среди последних 1000 событий пода), счётчики событий и аномалий, точность прогноза,
  FPR, кэш, очередь.
  `GET /healthz` — liveness-проба, `GET /readyz` — readiness (Redis отвечает: без него `/ingest` всё равно
  терял бы события). pprof — `127.0.0.1:6060` внутри пода, снаружи только через `kubectl port-forward`
  (см. «Проверка»).

Окно устройства лежит в Redis, а не в памяти пода: Service раскидывает события одного устройства по
всем репликам, и окно в памяти видело бы только часть потока.

## Качество аналитики на синтетике

```bash
go run ./cmd/eval -events 2000                         # ровная нагрузка: шум 5 %, 2 % выбросов +50…+100 %
go run ./cmd/eval -events 2000 -drift                  # дрейф ±30 %, период 2000 событий
go run ./cmd/eval -events 2000 -noise 0.08             # шум 8 %
go run ./cmd/eval -events 2000 -drift -period 400      # быстрый дрейф: цели не выполнены, код выхода 1 — так и задумано
```

| Синтетика | Точность прогноза (\|ошибка\| ≤ 10 %) | FPR | Recall |
|---|---|---|---|
| Ровная нагрузка, шум 5 % | 0.921 | 0.020 | 0.999 |
| Дрейф ±30 %, период 2000 событий | 0.908 | 0.023 | 0.998 |
| Шум 8 % | 0.766 | 0.021 | 0.998 |
| Быстрый дрейф, период 400 событий | 0.618 | 0.052 | 0.987 |

Последняя строка — ограничение метода: скользящее среднее по 50 событиям отстаёт от быстро меняющейся нагрузки.

FPR = FP / (FP + TN) — доля ложных срабатываний среди нормальных событий. Precision (доля настоящих выбросов среди
срабатываний) при пороге `|z| > 2` около 0.5: выбросов всего 2 %, и 2 % ложных срабатываний на остальных 98 % событий
дают сопоставимое число. При `-z 3` precision 0.91, FPR 0.002, recall 0.968; порог 2 задан заданием.

## Запуск локально

```bash
docker run -d --name redis -p 6379:6379 redis:8
go run .                                  # :8080, Redis на localhost:6379
curl -X POST localhost:8080/ingest -d '{"device_id":"dev-1","timestamp":1764600000000,"cpu":40,"rps":500}'
go test -race ./...
```

Настройки — переменные окружения: `HTTP_ADDR` (`:8080`), `REDIS_ADDR`, `WORKERS` (8), `QUEUE_SIZE` (1024 на каждый
из `WORKERS` шардов), `WINDOW` (50),
`Z_THRESHOLD` (2), `FORECAST_TOLERANCE` (0.10), `CACHE_ENABLED` (true), `CACHE_LOCAL` (true, L1 в памяти пода), `CACHE_TTL` (1s), `STATE_TTL` (10m),
`LOG_LEVEL` (info), `ANOMALY_LOG_SAMPLE` (10: в лог каждая N-я аномалия, начиная с первой; в ConfigMap 50), `CONN_RECYCLE` (256: каждый ~N-й ответ
закрывает keep-alive, чтобы новые реплики получали трафик; 0 — выкл), `PPROF_ADDR` (`127.0.0.1:6060` — только через
`kubectl port-forward`; `off`).

## Развёртывание в Minikube

```bash
minikube start -p hl --driver=docker --cpus=4 --memory=6g --kubernetes-version=v1.37.0
minikube -p hl addons enable metrics-server
minikube -p hl addons enable ingress

docker build -t hl-analytics:0.1.4 .
minikube -p hl image load hl-analytics:0.1.4

helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add grafana-community https://grafana-community.github.io/helm-charts
helm repo update

kubectl apply -f k8s/00-namespace.yaml
helm install redis bitnami/redis --version 28.3.17 -n hl -f helm/redis-values.yaml
kubectl apply -f k8s/

helm install prometheus prometheus-community/prometheus --version 31.0.1 -n monitoring --create-namespace \
  -f helm/prometheus-values.yaml
kubectl -n monitoring create configmap hl-dashboards --from-file=helm/dashboards/
kubectl -n monitoring label configmap hl-dashboards grafana_dashboard=1
helm install grafana grafana-community/grafana --version 14.7.0 -n monitoring -f helm/grafana-values.yaml
```

Grafana на локальном стенде — `admin` / `admin` (в `helm/grafana-values.yaml`, наружу не публикуется). В общем кластере
пароль задают через `admin.existingSecret`.

Нагрузка (Locust внутри кластера, 100 пользователей ≈ 500 RPS, 210 ≈ 1040 RPS — «не менее 1000» с запасом):

```bash
kubectl -n hl create configmap locustfile --from-file=loadtest/locustfile.py --dry-run=client -o yaml | kubectl apply -f -
sed -e 's/LOCUST_NAME/locust-500/' -e 's/LOCUST_USERS/100/' -e 's/LOCUST_TIME/5m/' -e 's/LOCUST_TAGS/ingest", "analyze/' \
  loadtest/locust-job.yaml.tmpl | kubectl apply -f -
kubectl -n hl get hpa hl-analytics -w
kubectl -n hl logs job/locust-500 | tail -16                 # итог Locust
```

`loadtest/locust-job.yaml.tmpl` — шаблон, а не готовый манифест: `LOCUST_*` подставляет `sed`.

## Проверка

```bash
kubectl -n ingress-nginx port-forward svc/ingress-nginx-controller 8088:80 &   # Ingress (драйвер docker на macOS)
curl -s localhost:8088/metrics | grep -E '^(anomaly_rate|analytics_(events|anomalies)_total)'
curl -si 'localhost:8088/analyze?device=dev-1'

kubectl -n monitoring port-forward svc/prometheus-server 9090:80 &
kubectl -n monitoring port-forward svc/prometheus-alertmanager 9093:9093 &
kubectl -n monitoring port-forward svc/grafana 3000:80 &                       # дашборды HL · …

POD=$(kubectl -n hl get pods -l app=hl-analytics -o jsonpath='{.items[0].metadata.name}')
kubectl -n hl port-forward pod/$POD 6060:6060 &
go tool pprof -top 'http://localhost:6060/debug/pprof/profile?seconds=20'

kubectl -n hl exec redis-master-0 -- redis-cli CONFIG GET maxmemory-policy    # allkeys-lru
minikube delete -p hl                                                           # уборка
```

## Структура

`main.go` — запуск и остановка · `internal/api` — HTTP, кэш L1 · `internal/pipeline` — шарды и воркеры ·
`internal/analytics` — статистика, z-score, прогноз · `internal/store` — Redis · `internal/metrics` — Prometheus ·
`internal/config` — переменные окружения · `cmd/eval` — оценка на синтетике · `k8s/` — манифесты ·
`helm/` — values чартов и дашборды Grafana · `loadtest/` — сценарий и шаблон Job Locust.

Каркас сервиса — чтение настроек из окружения со сбором всех ошибок, middleware метрик Prometheus с recover под ним,
graceful shutdown с дорабатыванием очереди, двухэтапный Dockerfile — взят из моего предыдущего проекта
[go-microservice](https://github.com/soul0nsky/go-microservice) (REST CRUD на Go с rate limiter и MinIO) вместе с
исправлениями его ревью. Предметная часть (приём метрик, окна в Redis, аналитика, Kubernetes) написана заново.

Комментарии в коде и описания метрик — по-русски; логи, коды ошибок API и вывод CLI — по-английски
(машинный интерфейс: их ищут grep и разбирают программы).

## Стек и версии

Go 1.26 (зависимости требуют 1.26; требование «Go 1.22+» выполнено), prometheus/client_golang 1.25.0, go-redis v9.24.1; образ `distroless/static-debian12:nonroot`;
Kubernetes 1.37, ingress-nginx 1.15.1 (addon); bitnami/redis 28.3.17 (Redis 8.10.3, мастер + 1 реплика, образ по дайджесту);
prometheus-community/prometheus 31.0.1; grafana-community/grafana 14.7.0; Locust 2.47.0.
