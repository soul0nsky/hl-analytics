// Package api — HTTP-обработчики: приём событий, анализ устройства, пробы.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"time"

	"hl-analytics/internal/analytics"
	"hl-analytics/internal/metrics"
	"hl-analytics/internal/pipeline"
	"hl-analytics/internal/store"
)

const (
	maxBody = 4 << 10 // событие — пара сотен байт; 4 КиБ с запасом
	// maxRPS — верхняя граница rps: сумма окна из 50 таких значений не переполняет
	// float64, и в ответе /analyze не появляются Inf и NaN, которых нет в JSON.
	maxRPS = 1e9
)

var deviceRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

type Handlers struct {
	Pool         *pipeline.Pool
	Store        *store.Store
	Metrics      *metrics.Metrics
	Log          *slog.Logger
	CacheEnabled bool
	Local        *LocalCache // L1 в памяти пода; nil — только Redis
	Window       int
	// ConnRecycle: в среднем каждый N-й ответ уходит с "Connection: close", 0 — выключено.
	// Клиент с keep-alive иначе навсегда привязан к поду, на котором открыл соединение,
	// и новые реплики после масштабирования простаивают (kube-proxy балансирует соединения,
	// а не запросы). Тот же приём — max_requests_per_connection в Envoy, GOAWAY в gRPC.
	ConnRecycle int

	lastRedisWarn atomic.Int64 // время последней записи «redis unavailable», unix нс
}

// once возвращает true не чаще раза в период every: так ошибка, которая
// повторяется на каждом запросе, не заливает лог.
func once(last *atomic.Int64, every time.Duration) bool {
	now := time.Now().UnixNano()
	prev := last.Load()
	return now-prev >= int64(every) && last.CompareAndSwap(prev, now)
}

// Routes собирает маршруты. Все, кроме /metrics, обёрнуты метриками со своим
// шаблоном; неизвестные пути попадают в "other" и тоже считаются.
func (h *Handlers) Routes() http.Handler {
	mux := http.NewServeMux()
	// recoverer внутри Instrument: 500 от паники попадает в http_requests_total.
	handle := func(pattern, route string, fn http.HandlerFunc) {
		mux.Handle(pattern, h.Metrics.Instrument(route, h.recoverer(h.recycle(fn))))
	}
	handle("POST /ingest", "/ingest", h.ingest)
	handle("GET /analyze", "/analyze", h.analyze)
	handle("GET /healthz", "/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	handle("GET /readyz", "/readyz", h.readyz)
	mux.Handle("GET /metrics", h.Metrics.Handler())
	// Без методов в шаблоне: ловят то, что не совпало с "POST /ingest" и "GET /analyze".
	// Иначе такие запросы ушли бы в "/" и получили 404 вместо 405.
	for p, allow := range map[string]string{"/ingest": "POST", "/analyze": "GET"} {
		handle(p, p, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", allow) // RFC 9110: 405 называет разрешённые методы
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "wrong method for this route")
		})
	}
	handle("/", "other", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such route")
	})
	return h.recoverer(mux)
}

type ingestRequest struct {
	DeviceID  string   `json:"device_id"`
	Timestamp *int64   `json:"timestamp"`
	CPU       *float64 `json:"cpu"`
	RPS       *float64 `json:"rps"`
	Injected  *bool    `json:"injected"`
}

func (h *Handlers) ingest(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req ingestRequest
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "too_large", "body over 4 KiB")
			return
		}
		writeError(w, http.StatusBadRequest, "bad_json", err.Error())
		return
	}
	if dec.More() {
		writeError(w, http.StatusBadRequest, "bad_json", "trailing data after object")
		return
	}
	if msg := validate(req); msg != "" {
		writeError(w, http.StatusBadRequest, "invalid_field", msg)
		return
	}
	ev := pipeline.Event{Device: req.DeviceID, Timestamp: *req.Timestamp, CPU: *req.CPU, RPS: *req.RPS}
	if req.Injected != nil {
		ev.Labelled, ev.Injected = true, *req.Injected
	}
	if !h.Pool.Submit(ev) {
		h.Metrics.Dropped.Inc()
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "queue_full", "worker queue is full, retry later")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func validate(req ingestRequest) string {
	switch {
	case !deviceRe.MatchString(req.DeviceID):
		return "device_id: 1-64 chars [A-Za-z0-9_.-]"
	case req.Timestamp == nil || *req.Timestamp <= 0:
		return "timestamp: unix milliseconds > 0 required"
	case req.CPU == nil || *req.CPU < 0 || *req.CPU > 100:
		return "cpu: percent 0-100 required"
	case req.RPS == nil || *req.RPS < 0 || *req.RPS > maxRPS:
		return "rps: number 0-1e9 required"
	}
	return ""
}

// Analysis — ответ /analyze. Прогноз следующего значения — среднее текущего окна.
type Analysis struct {
	DeviceID       string    `json:"device_id"`
	Window         int       `json:"window"`
	Samples        int       `json:"samples"`
	ForecastRPS    float64   `json:"forecast_rps"`
	StdRPS         float64   `json:"std_rps"`
	MinRPS         float64   `json:"min_rps"`
	MaxRPS         float64   `json:"max_rps"`
	P95RPS         float64   `json:"p95_rps"`
	TrendRPS       float64   `json:"trend_rps_per_event"`
	LastRPS        float64   `json:"last_rps"`
	Z              float64   `json:"z"`
	Anomaly        bool      `json:"anomaly"`
	AnomaliesTotal int64     `json:"anomalies_total"`
	CPUAvg         float64   `json:"cpu_avg"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// analyze — cache-aside в два уровня: L1 в памяти пода, затем готовый ответ
// в Redis, при промахе расчёт по окну и запись ответа в оба уровня с коротким
// TTL. Заголовок X-Cache показывает путь: HIT-LOCAL, HIT или MISS.
func (h *Handlers) analyze(w http.ResponseWriter, r *http.Request) {
	dev := r.URL.Query().Get("device")
	if !deviceRe.MatchString(dev) {
		writeError(w, http.StatusBadRequest, "invalid_device", "query parameter device: 1-64 chars [A-Za-z0-9_.-]")
		return
	}
	ctx := r.Context()
	if h.CacheEnabled && h.Local != nil {
		if body := h.Local.Get(dev); body != nil {
			h.Metrics.Cache.WithLabelValues("hit_local").Inc()
			w.Header().Set("X-Cache", "HIT-LOCAL")
			writeRaw(w, http.StatusOK, body)
			return
		}
	}
	if h.CacheEnabled {
		body, err := h.Store.Cached(ctx, dev)
		if err != nil {
			h.redisDown(w, err)
			return
		}
		if body != nil {
			if h.Local != nil {
				h.Local.Put(dev, body)
			}
			h.Metrics.Cache.WithLabelValues("hit").Inc()
			w.Header().Set("X-Cache", "HIT")
			writeRaw(w, http.StatusOK, body)
			return
		}
		h.Metrics.Cache.WithLabelValues("miss").Inc()
	}
	state, samples, err := h.Store.Snapshot(ctx, dev)
	if err != nil {
		h.redisDown(w, err)
		return
	}
	if len(state) == 0 {
		writeError(w, http.StatusNotFound, "unknown_device", "no data for device (never seen or expired)")
		return
	}
	body, err := json.Marshal(h.build(dev, state, samples))
	if err != nil {
		h.Log.Error("encode analysis failed", "device", dev, "error", err)
		writeError(w, http.StatusInternalServerError, "internal", "cannot encode analysis")
		return
	}
	if h.CacheEnabled {
		if h.Local != nil {
			h.Local.Put(dev, body)
		}
		if err := h.Store.PutCached(ctx, dev, body); err != nil {
			h.Log.Warn("cache put failed", "device", dev, "error", err)
		}
	}
	w.Header().Set("X-Cache", "MISS")
	writeRaw(w, http.StatusOK, body)
}

func (h *Handlers) build(dev string, state map[string]string, samples []store.Sample) Analysis {
	rps := make([]float64, len(samples))
	var cpuSum float64
	for i, s := range samples {
		rps[i] = s.RPS
		cpuSum += s.CPU
	}
	st := analytics.Compute(rps)
	a := Analysis{
		DeviceID: dev, Window: h.Window, Samples: st.N,
		ForecastRPS: st.Mean, StdRPS: st.Std, MinRPS: st.Min, MaxRPS: st.Max,
		P95RPS: analytics.Percentile(rps, 95), TrendRPS: analytics.Trend(rps),
		LastRPS: num(state["last_rps"]), Z: num(state["z"]),
		Anomaly: state["anomaly"] == "1", AnomaliesTotal: int64(num(state["anomalies"])),
	}
	if st.N > 0 {
		a.CPUAvg = cpuSum / float64(st.N)
	}
	if ms := int64(num(state["updated_at"])); ms > 0 {
		a.UpdatedAt = time.UnixMilli(ms).UTC()
	}
	return a
}

func (h *Handlers) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
	defer cancel()
	if err := h.Store.Ping(ctx); err != nil {
		h.redisDown(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *Handlers) redisDown(w http.ResponseWriter, err error) {
	// При падении Redis ошибка пришла бы на каждый запрос — в лог не чаще раза в секунду.
	if once(&h.lastRedisWarn, time.Second) {
		h.Log.Warn("redis unavailable", "error", err)
	}
	writeError(w, http.StatusServiceUnavailable, "redis_unavailable", "storage is not reachable")
}

// recycle помечает случайный ответ "Connection: close" (см. ConnRecycle).
func (h *Handlers) recycle(next http.HandlerFunc) http.HandlerFunc {
	if h.ConnRecycle <= 0 {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if rand.IntN(h.ConnRecycle) == 0 {
			w.Header().Set("Connection", "close")
		}
		next(w, r)
	}
}

// recoverer превращает панику обработчика в 500 и строку лога со стеком.
func (h *Handlers) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				h.Log.Error("panic", "path", r.URL.Path, "value", v, "stack", string(debug.Stack()))
				writeError(w, http.StatusInternalServerError, "internal", "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func num(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, _ := json.Marshal(v)
	writeRaw(w, code, b)
}

func writeRaw(w http.ResponseWriter, code int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// Перевод строки — отдельной записью, без append: b может быть общим срезом
	// из L1-кэша, и append из нескольких горутин писал бы в один массив (гонка данных).
	w.Write(b)
	w.Write([]byte{'\n'})
}

func writeError(w http.ResponseWriter, code int, errCode, msg string) {
	writeJSON(w, code, map[string]string{"error": errCode, "message": msg})
}
