// Package metrics — метрики сервиса для Prometheus. Метки без device_id:
// число устройств не ограничено, и каждая метка с ним плодила бы новые ряды.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Корзины от 100 мкс до 2.5 с: приём события занимает доли миллисекунды, а порог
// задания 50 мс сделан границей корзины — доля запросов быстрее 50 мс считается без интерполяции.
var latencyBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5,
}

// Metrics держит собственный реестр, поэтому в тестах можно создавать сколько угодно экземпляров.
type Metrics struct {
	Registry *prometheus.Registry

	Requests      *prometheus.CounterVec
	Duration      *prometheus.HistogramVec
	Events        prometheus.Counter
	Anomalies     prometheus.Counter
	Forecasts     prometheus.Counter
	ForecastHits  prometheus.Counter
	Injected      *prometheus.CounterVec
	Cache         *prometheus.CounterVec
	Dropped       prometheus.Counter
	ProcessErrors prometheus.Counter

	// AnomalyRate — доля аномалий среди последних событий пода, считается в Go
	// (задание: «экспортируйте … anomaly_rate»). Для кластера целиком точнее
	// отношение счётчиков analytics_anomalies_total / analytics_events_total.
	AnomalyRate *RateWindow
}

// anomalyWindow — по скольким последним событиям пода считается anomaly_rate.
const anomalyWindow = 1000

func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total", Help: "HTTP-запросы по маршруту и коду ответа.",
		}, []string{"route", "code"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "Время ответа обработчика по маршруту, секунды.", Buckets: latencyBuckets,
		}, []string{"route"}),
		Events: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "analytics_events_total", Help: "События, обработанные воркерами.",
		}),
		Anomalies: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "analytics_anomalies_total", Help: "События с |z| выше порога — аномалии.",
		}),
		Forecasts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "analytics_forecast_total", Help: "Прогнозы, сверенные с фактом (без внедрённых выбросов).",
		}),
		ForecastHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "analytics_forecast_hits_total", Help: "Прогнозы в пределах допуска от факта.",
		}),
		Injected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "analytics_injected_total", Help: "Итог детектора на размеченных синтетических событиях: tp, fp, fn, tn.",
		}, []string{"outcome"}),
		Cache: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cache_requests_total", Help: "Обращения к кэшу /analyze: hit_local (память пода), hit (Redis), miss.",
		}, []string{"result"}),
		Dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_dropped_total", Help: "События, отклонённые из-за переполненной очереди воркеров.",
		}),
		ProcessErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "analytics_process_errors_total", Help: "События, потерянные из-за ошибки Redis.",
		}),
		AnomalyRate: NewRateWindow(anomalyWindow),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.Requests, m.Duration, m.Events, m.Anomalies, m.Forecasts, m.ForecastHits,
		m.Injected, m.Cache, m.Dropped, m.ProcessErrors,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "anomaly_rate", Help: "Доля аномальных событий среди последних 1000, обработанных подом.",
		}, m.AnomalyRate.Value),
	)
	return m
}

// RegisterQueueLength отдаёт длину очередей воркеров на момент скрейпа.
func (m *Metrics) RegisterQueueLength(fn func() int) {
	m.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "ingest_queue_length", Help: "События в очередях воркеров.",
	}, func() float64 { return float64(fn()) }))
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// Instrument считает запросы и время ответа маршрута. route — шаблон, а не
// фактический путь: иначе /analyze?device=… размножал бы ряды.
func (m *Metrics) Instrument(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		m.Duration.WithLabelValues(route).Observe(time.Since(start).Seconds())
		m.Requests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code    int
	written bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.written {
		s.code, s.written = code, true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	s.written = true
	return s.ResponseWriter.Write(b)
}
