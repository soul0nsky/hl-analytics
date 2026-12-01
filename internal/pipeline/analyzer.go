package pipeline

import (
	"context"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	"hl-analytics/internal/analytics"
	"hl-analytics/internal/metrics"
	"hl-analytics/internal/store"
)

// Analyzer — обработка одного события воркером: окно из Redis, расчёт на Go,
// запись результата обратно и метрики.
type Analyzer struct {
	Store     *store.Store
	Metrics   *metrics.Metrics
	Log       *slog.Logger
	Window    int
	Threshold float64
	Tolerance float64
	LogSample int // в лог каждая N-я аномалия, начиная с первой; 0 — не писать
	Timeout   time.Duration

	anomalies atomic.Uint64
	lastFail  atomic.Int64 // время последней записи «event lost», unix нс
}

// Process вызывается воркером пула для каждого события. Ошибка Redis не
// останавливает воркер: событие теряется и считается в analytics_process_errors_total.
func (a *Analyzer) Process(ctx context.Context, ev Event) {
	ctx, cancel := context.WithTimeout(ctx, a.Timeout)
	defer cancel()

	win, err := a.Store.Window(ctx, ev.Device)
	if err != nil {
		a.fail(ev, err)
		return
	}
	rps := make([]float64, len(win))
	for i, s := range win {
		rps[i] = s.RPS
	}
	v := analytics.Detect(rps, ev.RPS, a.Window, a.Threshold)

	a.Metrics.Events.Inc()
	if v.Ready {
		// Точность прогноза меряем на обычных точках: выброс по определению непредсказуем.
		if !ev.Injected {
			a.Metrics.Forecasts.Inc()
			if analytics.ForecastHit(v.Forecast, ev.RPS, a.Tolerance) {
				a.Metrics.ForecastHits.Inc()
			}
		}
		if ev.Labelled {
			a.Metrics.Injected.WithLabelValues(outcome(v.Anomaly, ev.Injected)).Inc()
		}
	}
	a.Metrics.AnomalyRate.Observe(v.Anomaly)
	if v.Anomaly {
		a.Metrics.Anomalies.Inc()
		// В лог идут 1-я, (N+1)-я, (2N+1)-я… аномалии: первая видна сразу.
		if n := a.anomalies.Add(1); a.LogSample > 0 && n%uint64(a.LogSample) == 1%uint64(a.LogSample) {
			a.Log.Info("anomaly detected", "device", ev.Device, "rps", ev.RPS,
				"forecast", round2(v.Forecast), "z", round2(v.Z), "seen", n)
		}
	}

	err = a.Store.Commit(ctx, ev.Device, store.Result{
		Sample:  store.Sample{RPS: ev.RPS, CPU: ev.CPU},
		Verdict: v,
		At:      time.UnixMilli(ev.Timestamp),
	})
	if err != nil {
		a.fail(ev, err)
	}
}

func (a *Analyzer) fail(ev Event, err error) {
	a.Metrics.ProcessErrors.Inc()
	// Без Redis теряется каждое событие — в лог не чаще раза в секунду, полный счёт в метрике.
	now, prev := time.Now().UnixNano(), a.lastFail.Load()
	if now-prev >= int64(time.Second) && a.lastFail.CompareAndSwap(prev, now) {
		a.Log.Warn("event lost", "device", ev.Device, "error", err)
	}
}

// outcome — ячейка матрицы ошибок для размеченного события.
func outcome(detected, injected bool) string {
	switch {
	case detected && injected:
		return "tp"
	case detected:
		return "fp"
	case injected:
		return "fn"
	default:
		return "tn"
	}
}

func round2(x float64) float64 { return math.Round(x*100) / 100 }
