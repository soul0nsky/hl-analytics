# hl-analytics

Сервис на Go для приёма потоковых метрик устройств (IoT, API) со статистической аналитикой нагрузки: прогноз
скользящим средним и поиск аномалий по z-score. Развёртывается в Minikube: Redis, HPA по CPU, Ingress NGINX,
Prometheus, Grafana, Alertmanager, нагрузочный тест Locust.

## Соответствие заданию

| Требование | Реализация | Где |
|---|---|---|
| HTTP-приём метрик (JSON: timestamp, CPU, RPS) | `POST /ingest`, ответ `202`, проверка полей | `internal/api/api.go` |
| Goroutines для вычислений, channels для передачи | события идут в канал своего шарда (хеш `device_id`), шард разбирает горутина-воркер | `internal/pipeline` |
| Rolling average, окно 50 | прогноз = среднее 50 последних событий устройства | `internal/analytics` |
| z-score, threshold = 2, окно 50 | аномалия при `\|z\| > 2`, `z = (x − среднее) / σ` | `internal/analytics` |
| Точность > 70 %, false positive < 10 % на синтетике | 0.921 и 0.020 (`cmd/eval`), вживую — метрики и дашборд «Аналитика» | `cmd/eval`, `helm/dashboards/analytics.json` |
| Кэширование в Redis | окна устройств и готовый ответ `/analyze` (cache-aside, TTL 1 с) + L1 в памяти пода | `internal/store`, `internal/api/localcache.go` |
| Образ < 300 МБ | двухэтапная сборка, distroless, ≈ 22 МБ | `Dockerfile` |
| Deployment на 2 реплики, ConfigMap | `replicas: 2`, настройки из `hl-analytics-config` | `k8s/10-configmap.yaml`, `k8s/20-deployment.yaml` |
| Redis через Helm-чарт bitnami/redis | мастер + 1 реплика (чарт ставит их StatefulSet'ами), `allkeys-lru` | `helm/redis-values.yaml` |
| Ingress NGINX для /metrics и /analyze | `/analyze`, `/metrics` и `/ingest` | `k8s/40-ingress.yaml` |
| HPA: CPU > 70 %, 2–5 реплик | `averageUtilization: 70`, `minReplicas: 2`, `maxReplicas: 5` | `k8s/50-hpa.yaml` |
| Метрики client_golang: RPS, latency, anomaly_rate | `http_requests_total`, `http_request_duration_seconds`, `anomaly_rate`, `analytics_anomalies_total` | `internal/metrics` |
| Prometheus + Grafana, 2–3 дашборда | три дашборда: нагрузка и масштабирование, аналитика, Redis и кэш | `helm/` |
| Alertmanager: аномалий > 5 в минуту | правило `AnomaliesHigh` | `helm/prometheus-values.yaml` |
| 500 RPS × 5 мин, рост до 4 реплик, latency < 50 мс; не менее 1000 RPS | Locust в кластере: 100 пользователей ≈ 500 RPS, 210 ≈ 1040 RPS | `loadtest/` |
| pprof, eviction policy Redis | pprof на `127.0.0.1:6060` пода; `maxmemory 64mb`, `allkeys-lru` | `main.go`, `helm/redis-values.yaml` |

## Что нужно

Go 1.26 (задание требует 1.22+, зависимости — 1.26), Docker, minikube 1.39, kubectl, Helm 4 (проверено на 4.3.1); для Minikube — 4 CPU и
6 ГБ памяти под кластер.

Версии стека: Kubernetes 1.37, ingress-nginx 1.15.1 (addon), bitnami/redis 28.3.17 (Redis 8.10.3, образ по дайджесту),
prometheus-community/prometheus 31.0.1 (Prometheus 3.16.0), grafana-community/grafana 14.7.0 (Grafana 13.3.2),
Locust 2.47.0, prometheus/client_golang 1.25.0, go-redis v9.24.1.

## API

| Метод и путь | Ответ |
|---|---|
| `POST /ingest` | `202` принято; `400` неверный JSON или поле; `413` тело больше 4 КБ; `503` очередь воркеров полна (`Retry-After: 1`) |
| `GET /analyze?device=<id>` | `200` анализ; `404` устройство неизвестно или его данные истекли (10 мин); `400` неверный `device`; `503` Redis недоступен |
| `GET /metrics` | метрики Prometheus |
| `GET /healthz`, `GET /readyz` | liveness; readiness — Redis отвечает |

Неподходящий метод — `405` с заголовком `Allow`, неизвестный путь — `404`.

Событие: `{"device_id": "dev-1", "timestamp": 1764600000000, "cpu": 40, "rps": 500}`. `timestamp` — unix-время в мс,
`cpu` — 0–100, `rps` — от 0. Необязательное поле `injected` (bool) размечает синтетический выброс для оценки детектора.

Ответ `/analyze` после 50 событий около 500 rps и одного выброса 950:

```json
{"device_id":"dev-1","window":50,"samples":50,"forecast_rps":509.02,"std_rps":64.16,"min_rps":480,"max_rps":950,
 "p95_rps":518,"trend_rps_per_event":0.93,"last_rps":950,"z":36.68,"anomaly":true,"anomalies_total":1,
 "cpu_avg":40.7,"updated_at":"2025-12-01T14:41:00Z"}
```

`forecast_rps` — прогноз следующего значения (среднее окна), `z` и `anomaly` — вердикт по последнему событию.
Пока в окне меньше 50 значений, вердикта нет (`z` = 0). Заголовок `X-Cache` показывает, откуда ответ: `HIT-LOCAL`
(память пода), `HIT` (Redis), `MISS` (расчёт).

Каждая 50-я аномалия (`ANOMALY_LOG_SAMPLE`) пишется в лог пода:
`{"level":"INFO","msg":"anomaly detected","device":"dev-1","rps":950,"forecast":499.78,"z":36.68,"seen":1}`.

## Качество аналитики на синтетике

```bash
go run ./cmd/eval -events 2000                         # ровная нагрузка: шум 5 %, 2 % выбросов +50…+100 %
go run ./cmd/eval -events 2000 -drift                  # дрейф ±30 %, период 2000 событий
go run ./cmd/eval -events 2000 -noise 0.08             # шум 8 %
go run ./cmd/eval -events 2000 -drift -period 400      # быстрый дрейф: цели не выполняются, код выхода 1
```

| Синтетика | Точность прогноза (\|ошибка\| ≤ 10 %) | FPR | Recall |
|---|---|---|---|
| Ровная нагрузка, шум 5 % | 0.921 | 0.020 | 0.999 |
| Дрейф ±30 %, период 2000 событий | 0.908 | 0.023 | 0.998 |
| Шум 8 % | 0.766 | 0.021 | 0.998 |
| Быстрый дрейф, период 400 событий | 0.618 | 0.052 | 0.987 |

Скользящее среднее по 50 событиям отстаёт от быстро меняющейся нагрузки — отсюда последняя строка.
FPR = FP / (FP + TN), доля ложных срабатываний среди нормальных событий. Precision при пороге 2 около 0.5: выбросов
2 %, и примерно столько же ложных срабатываний на остальных 98 %. При `-z 3` precision 0.91, FPR 0.002.

## Запуск локально

```bash
docker run -d --name redis -p 6379:6379 redis:8
go run .                                   # :8080, Redis на localhost:6379
curl -X POST localhost:8080/ingest -d '{"device_id":"dev-1","timestamp":1764600000000,"cpu":40,"rps":500}'
curl 'localhost:8080/analyze?device=dev-1'   # 200 после первого события
go test -race ./...
```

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
helm upgrade --install redis bitnami/redis --version 28.3.17 -n hl -f helm/redis-values.yaml --wait --timeout 5m
kubectl apply --dry-run=server -f k8s/ && kubectl apply -f k8s/
kubectl -n hl rollout status deploy/hl-analytics --timeout=120s

helm upgrade --install prometheus prometheus-community/prometheus --version 31.0.1 -n monitoring --create-namespace \
  -f helm/prometheus-values.yaml --wait --timeout 5m
kubectl -n monitoring create configmap hl-dashboards --from-file=helm/dashboards/
kubectl -n monitoring label configmap hl-dashboards grafana_dashboard=1
helm upgrade --install grafana grafana-community/grafana --version 14.7.0 -n monitoring -f helm/grafana-values.yaml \
  --wait --timeout 5m

kubectl -n hl get deploy,sts,svc,ingress,hpa,configmap,pods -o wide
```

Ожидаемо: `hl-analytics 2/2`, `redis-master 1/1`, `redis-replicas 1/1`, HPA `cpu: …/70%`, `MINPODS 2`, `MAXPODS 5`.

## Нагрузочный тест

Locust работает Job'ом внутри кластера и бьёт в Service. Каждый пользователь шлёт 5 запросов в секунду: 9 из 10 —
`/ingest`, 1 — `/analyze`; 2 % событий — размеченные выбросы. `loadtest/locust-job.yaml.tmpl` — шаблон, параметры
подставляет `sed`.

```bash
kubectl -n hl create configmap locustfile --from-file=loadtest/locustfile.py --dry-run=client -o yaml | kubectl apply -f -

# 500 RPS × 5 минут: HPA поднимает реплики с 2 до 4
sed -e 's/LOCUST_NAME/locust-500/' -e 's/LOCUST_USERS/100/' -e 's/LOCUST_TIME/5m/' -e 's/LOCUST_TAGS/ingest", "analyze/' \
  loadtest/locust-job.yaml.tmpl | kubectl apply -f -
kubectl -n hl get hpa hl-analytics -w            # в другом терминале
kubectl -n hl wait --for=condition=complete job/locust-500 --timeout=7m
kubectl -n hl logs job/locust-500 | head -21      # итог: req/s, ошибки, перцентили

# 1000 RPS × 5 минут: HPA доходит до 5 реплик
sed -e 's/LOCUST_NAME/locust-1000/' -e 's/LOCUST_USERS/210/' -e 's/LOCUST_TIME/5m/' -e 's/LOCUST_TAGS/ingest", "analyze/' \
  loadtest/locust-job.yaml.tmpl | kubectl apply -f -
kubectl -n hl describe hpa hl-analytics | tail -8   # события New size
kubectl -n hl logs -l app=hl-analytics --tail=200 | grep 'anomaly detected' | tail -3
```

`requests.cpu` в Deployment (34m) подобран замером так, чтобы 500 RPS давали рост ровно до 4 реплик.

### Результаты

Minikube на MacBook с Apple M4 Pro, 4 CPU и 6 ГБ под кластер, по 5 минут на тест.

| Тест | Запросов | RPS | Ошибок | p50 | p95 | p99 | Реплики |
|---|---|---|---|---|---|---|---|
| 500 RPS | 149 750 | 499,5 | 0 | 7 мс | 14 мс | 18 мс | от 2 до 4 |
| 1000 RPS | 313 300 | 1044,9 | 0 | 9 мс | 20 мс | 24 мс | от 4 до 5 |

Кэш `/analyze`, среднее время обработки внутри сервиса на двух репликах, два прогона:

| Режим | Прогон 1 | Прогон 2 |
|---|---|---|
| без кэша | 0,256 мс | 0,278 мс |
| только Redis (`CACHE_LOCAL=false`) | 1,077 мс | 0,672 мс |
| L1 и Redis, режим по умолчанию | 0,147 мс (-43 %) | 0,126 мс (-55 %) |

Ускоряет L1: он отвечает из памяти пода. Кэш в одном Redis не помогает, потому что без кэша сервис тоже делает один
запрос в Redis.

## Проверка

```bash
kubectl -n ingress-nginx port-forward svc/ingress-nginx-controller 8088:80 &   # Ingress (драйвер docker на macOS)
curl -si -X POST localhost:8088/ingest -d '{"device_id":"dev-1","timestamp":1764600000000,"cpu":40,"rps":500}'
curl -si 'localhost:8088/analyze?device=dev-1'
curl -s localhost:8088/metrics | grep -E '^(anomaly_rate|analytics_(events|anomalies)_total)'

kubectl -n monitoring port-forward svc/prometheus-server 9090:80 &             # Status → Targets: поды hl-analytics up
kubectl -n monitoring port-forward svc/prometheus-alertmanager 9093:9093 &     # под нагрузкой — алерт AnomaliesHigh
kubectl -n monitoring port-forward svc/grafana 3000:80 &                       # дашборды «HL · …», admin / admin

POD=$(kubectl -n hl get pods -l app=hl-analytics -o jsonpath='{.items[0].metadata.name}')
kubectl -n hl port-forward pod/$POD 6060:6060 &
go tool pprof -top 'http://localhost:6060/debug/pprof/profile?seconds=20'     # во время нагрузки

kubectl -n hl exec redis-master-0 -- redis-cli CONFIG GET maxmemory-policy    # allkeys-lru
kubectl -n hl exec redis-master-0 -- redis-cli INFO stats | grep -E 'evicted_keys|instantaneous_ops'

pkill -f "kubectl.*port-forward"
minikube delete -p hl                                                           # уборка
```

Пароль Grafana `admin` задан в `helm/grafana-values.yaml` для локального стенда; в общем кластере его задают через
`admin.existingSecret`.

## Настройки

Переменные окружения, в Kubernetes — из ConfigMap `hl-analytics-config`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `HTTP_ADDR` | `:8080` | адрес HTTP |
| `REDIS_ADDR` | `localhost:6379` | Redis |
| `WORKERS` | 8 | число шардов и горутин-воркеров |
| `QUEUE_SIZE` | 1024 | очередь каждого шарда |
| `WINDOW` | 50 | окно скользящего среднего и z-score |
| `Z_THRESHOLD` | 2 | порог аномалии по \|z\| |
| `FORECAST_TOLERANCE` | 0.10 | допуск попадания прогноза, доля от факта |
| `CACHE_ENABLED` | true | кэш ответа `/analyze` |
| `CACHE_LOCAL` | true | L1 в памяти пода перед Redis |
| `CACHE_TTL` | 1s | срок кэша на каждом уровне |
| `STATE_TTL` | 10m | срок окна устройства без новых событий |
| `LOG_LEVEL` | info | уровень логов |
| `ANOMALY_LOG_SAMPLE` | 10 (в ConfigMap 50) | в лог каждая N-я аномалия, начиная с первой; 0 — не писать |
| `CONN_RECYCLE` | 256 | каждый ~N-й ответ закрывает keep-alive, чтобы новые реплики получали трафик; 0 — выкл |
| `PPROF_ADDR` | `127.0.0.1:6060` | pprof, снаружи только через `kubectl port-forward`; `off` — выключен |

Неверное значение останавливает запуск с перечнем всех ошибок.

## Структура

```
main.go               запуск и остановка
internal/api          HTTP-обработчики, L1-кэш
internal/pipeline     шарды-каналы, воркеры, обработка события
internal/analytics    скользящее среднее, z-score, перцентиль, тренд
internal/store        Redis: окна, состояние, кэш ответа
internal/metrics      метрики Prometheus
internal/config       переменные окружения
cmd/eval              оценка аналитики на синтетике
k8s/                  Namespace, ConfigMap, Deployment, Service, Ingress, HPA
helm/                 values чартов Redis, Prometheus, Grafana; дашборды
loadtest/             сценарий Locust и шаблон Job
```

Комментарии в коде — по-русски; логи, коды ошибок API и вывод `cmd/eval` — по-английски.

Каркас сервиса (настройки из окружения, middleware метрик, остановка с дорабатыванием очереди, Dockerfile) взят из
проекта [go-microservice](https://github.com/soul0nsky/go-microservice); предметная часть написана заново.
