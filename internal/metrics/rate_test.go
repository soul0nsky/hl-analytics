package metrics

import (
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestRateWindow_Slides(t *testing.T) {
	w := NewRateWindow(4)
	if v := w.Value(); v != 0 {
		t.Fatalf("empty window = %v, want 0", v)
	}
	w.Observe(true)
	w.Observe(false)
	if v := w.Value(); v != 0.5 {
		t.Fatalf("1 of 2 = %v, want 0.5", v)
	}
	w.Observe(false)
	w.Observe(false)
	if v := w.Value(); v != 0.25 {
		t.Fatalf("1 of 4 = %v, want 0.25", v)
	}
	// Пятое наблюдение вытесняет первое (true) — аномалий в окне не остаётся.
	w.Observe(false)
	if v := w.Value(); v != 0 {
		t.Fatalf("after eviction = %v, want 0", v)
	}
}

func TestRateWindow_Concurrent(t *testing.T) {
	w := NewRateWindow(100)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 1000 {
				w.Observe((g+i)%10 == 0)
				_ = w.Value()
			}
		}()
	}
	wg.Wait()
	if v := w.Value(); v < 0 || v > 1 {
		t.Fatalf("rate out of [0, 1]: %v", v)
	}
}

func TestAnomalyRate_Exported(t *testing.T) {
	m := New()
	m.AnomalyRate.Observe(true)
	m.AnomalyRate.Observe(false)
	want := "# HELP anomaly_rate Доля аномальных событий среди последних 1000, обработанных подом.\n" +
		"# TYPE anomaly_rate gauge\nanomaly_rate 0.5\n"
	if err := testutil.GatherAndCompare(m.Registry, strings.NewReader(want), "anomaly_rate"); err != nil {
		t.Fatal(err)
	}
}
