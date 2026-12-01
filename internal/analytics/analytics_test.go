package analytics

import (
	"math"
	"testing"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestWindowStats(t *testing.T) {
	st := Compute([]float64{2, 4, 4, 4, 5, 5, 7, 9})
	if st.N != 8 || !near(st.Mean, 5) || !near(st.Std, 2) || st.Min != 2 || st.Max != 9 {
		t.Fatalf("stats = %+v, want n=8 mean=5 std=2 min=2 max=9", st)
	}
	if got := Compute(nil); got != (Stats{}) {
		t.Fatalf("empty window = %+v", got)
	}

	var w []float64
	for i := range 120 {
		w = Push(w, float64(i), 50)
	}
	if len(w) != 50 || w[0] != 70 || w[49] != 119 {
		t.Fatalf("push keeps last 50: len=%d first=%v last=%v", len(w), w[0], w[49])
	}
}

// window50 — 50 значений со средним 100 и σ = 10 (ровно половина 90, половина 110).
func window50() []float64 {
	w := make([]float64, 50)
	for i := range w {
		w[i] = 90
		if i%2 == 1 {
			w[i] = 110
		}
	}
	return w
}

func TestDetect_SpikeIsAnomaly(t *testing.T) {
	v := Detect(window50(), 125, 50, 2)
	if !v.Ready || !near(v.Z, 2.5) || !v.Anomaly || !near(v.Forecast, 100) {
		t.Fatalf("verdict = %+v, want ready z=2.5 anomaly forecast=100", v)
	}
	if v := Detect(window50(), 70, 50, 2); !v.Anomaly || v.Z > 0 {
		t.Fatalf("drop below mean must be anomaly too: %+v", v)
	}
}

func TestDetect_NormalIsNot(t *testing.T) {
	if v := Detect(window50(), 115, 50, 2); !v.Ready || v.Anomaly {
		t.Fatalf("z=1.5 is not anomaly: %+v", v)
	}
	// Ровно на пороге — не аномалия: условие строгое, |z| > 2.
	if v := Detect(window50(), 120, 50, 2); v.Anomaly {
		t.Fatalf("z=2 is not anomaly: %+v", v)
	}
}

func TestDetect_NoVerdictBeforeFullWindow(t *testing.T) {
	v := Detect(window50()[:49], 1000, 50, 2)
	if v.Ready || v.Anomaly {
		t.Fatalf("49 values must give no verdict: %+v", v)
	}
	if !near(v.Forecast, Compute(window50()[:49]).Mean) {
		t.Fatalf("forecast still equals mean of partial window: %+v", v)
	}
}

func TestDetect_ZeroStd(t *testing.T) {
	w := make([]float64, 50)
	for i := range w {
		w[i] = 42
	}
	if v := Detect(w, 1000, 50, 2); v.Ready || v.Anomaly || math.IsInf(v.Z, 0) || math.IsNaN(v.Z) {
		t.Fatalf("flat window must give no verdict and finite z: %+v", v)
	}
}

func TestForecastHit_TenPercent(t *testing.T) {
	cases := []struct {
		forecast, actual float64
		want             bool
	}{
		{100, 100, true}, {91, 100, true}, {110, 100, true}, {89, 100, false}, {111, 100, false},
		{0, 0, true}, {1, 0, false},
	}
	for _, c := range cases {
		if got := ForecastHit(c.forecast, c.actual, 0.10); got != c.want {
			t.Errorf("ForecastHit(%v, %v) = %v, want %v", c.forecast, c.actual, got, c.want)
		}
	}
}

func TestPercentileAndTrend(t *testing.T) {
	vals := []float64{5, 1, 4, 2, 3}
	if p := Percentile(vals, 50); p != 3 {
		t.Fatalf("p50 = %v, want 3", p)
	}
	if p := Percentile(vals, 100); p != 5 {
		t.Fatalf("p100 = %v, want 5", p)
	}
	if vals[0] != 5 {
		t.Fatal("Percentile must not sort caller's slice")
	}
	if tr := Trend([]float64{1, 3, 5, 7}); !near(tr, 2) {
		t.Fatalf("trend = %v, want 2", tr)
	}
	if tr := Trend([]float64{4}); tr != 0 {
		t.Fatalf("trend of one value = %v", tr)
	}
}

func TestWindowStats_LargeCloseValues(t *testing.T) {
	// Однопроходная формула дисперсии на таких числах теряла точность и давала std = 0.
	s := Compute([]float64{1e9 - 1, 1e9 + 1, 1e9 - 1, 1e9 + 1})
	if !near(s.Std, 1) {
		t.Fatalf("std = %v, want 1", s.Std)
	}
}
