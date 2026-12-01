package pipeline

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"hl-analytics/internal/metrics"
	"hl-analytics/internal/store"
)

func TestPool_ShardKeepsDeviceOrder(t *testing.T) {
	var mu sync.Mutex
	got := map[string][]int64{}
	p := NewPool(4, 1000, func(_ context.Context, ev Event) {
		mu.Lock()
		got[ev.Device] = append(got[ev.Device], ev.Timestamp)
		mu.Unlock()
	})
	p.Start(context.Background())
	for i := range 200 {
		for d := range 10 {
			if !p.Submit(Event{Device: fmt.Sprintf("dev-%d", d), Timestamp: int64(i)}) {
				t.Fatal("queue unexpectedly full")
			}
		}
	}
	p.Close()
	for dev, ts := range got {
		if len(ts) != 200 {
			t.Fatalf("%s: %d events, want 200", dev, len(ts))
		}
		for i := range ts {
			if ts[i] != int64(i) {
				t.Fatalf("%s: event %d out of order: %v", dev, i, ts[i])
			}
		}
	}
}

func TestPool_SubmitFailsWhenFull(t *testing.T) {
	p := NewPool(1, 2, func(context.Context, Event) {}) // воркеры не запущены
	if !p.Submit(Event{Device: "a"}) || !p.Submit(Event{Device: "a"}) {
		t.Fatal("first two must fit")
	}
	if p.Submit(Event{Device: "a"}) {
		t.Fatal("third must be rejected")
	}
	if p.QueueLen() != 2 {
		t.Fatalf("queue len = %d", p.QueueLen())
	}
}

func TestAnalyzer_DetectsInjectedSpike(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	m := metrics.New()
	a := &Analyzer{
		Store: store.New(rdb, 50, time.Minute, time.Second), Metrics: m,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Window: 50, Threshold: 2, Tolerance: 0.1, Timeout: time.Second,
	}
	ctx := context.Background()
	for i := range 60 {
		rps := 90.0
		if i%2 == 1 {
			rps = 110
		}
		a.Process(ctx, Event{Device: "d", Timestamp: int64(i), RPS: rps, CPU: 10, Labelled: true})
	}
	a.Process(ctx, Event{Device: "d", Timestamp: 61, RPS: 200, CPU: 10, Labelled: true, Injected: true})

	if v := testutil.ToFloat64(m.Anomalies); v != 1 {
		t.Fatalf("anomalies = %v, want 1", v)
	}
	if got, want := m.AnomalyRate.Value(), 1.0/61; got != want {
		t.Fatalf("anomaly_rate = %v, want %v (1 anomaly in 61 events)", got, want)
	}
	if v := testutil.ToFloat64(m.Injected.WithLabelValues("tp")); v != 1 {
		t.Fatalf("tp = %v, want 1", v)
	}
	if v := testutil.ToFloat64(m.Injected.WithLabelValues("tn")); v != 10 {
		t.Fatalf("tn = %v, want 10 (events 51–60)", v)
	}
	// Прогноз 100: при факте 110 ошибка 9 % — попадание, при факте 90 — 11 %, промах.
	if hits, total := testutil.ToFloat64(m.ForecastHits), testutil.ToFloat64(m.Forecasts); hits != 5 || total != 10 {
		t.Fatalf("forecast hits/total = %v/%v, want 5/10", hits, total)
	}
	if got := mr.HGet("state:d", "anomalies"); got != "1" {
		t.Fatalf("state anomalies = %q", got)
	}
}

func TestAnalyzer_RedisDownCountsError(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	defer rdb.Close()
	mr.Close()
	m := metrics.New()
	a := &Analyzer{Store: store.New(rdb, 50, time.Minute, time.Second), Metrics: m,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Window: 50, Threshold: 2, Tolerance: 0.1, Timeout: 200 * time.Millisecond}
	a.Process(context.Background(), Event{Device: "d", RPS: 1})
	if v := testutil.ToFloat64(m.ProcessErrors); v != 1 {
		t.Fatalf("process errors = %v, want 1", v)
	}
}
