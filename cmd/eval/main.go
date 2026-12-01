// eval — офлайн-оценка аналитики на синтетических данных: точность прогноза
// скользящим средним и качество детекции аномалий по z-score.
//
//	go run ./cmd/eval -devices 100 -events 500 -noise 0.05 -anomaly 0.02
package main

import (
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"

	"hl-analytics/internal/analytics"
)

func main() {
	devices := flag.Int("devices", 100, "number of simulated devices")
	events := flag.Int("events", 500, "events per device")
	noise := flag.Float64("noise", 0.05, "gaussian noise, share of base load")
	anomaly := flag.Float64("anomaly", 0.02, "share of injected spikes")
	drift := flag.Bool("drift", false, "add sinusoidal drift (±30%) to base load")
	period := flag.Float64("period", 2000, "drift period, events")
	window := flag.Int("window", 50, "window size")
	threshold := flag.Float64("z", 2, "z-score threshold")
	tol := flag.Float64("tol", 0.10, "forecast tolerance, share of actual")
	seed := flag.Int64("seed", 42, "random seed")
	flag.Parse()

	r := rand.New(rand.NewSource(*seed))
	var forecasts, hits, tp, fp, fn, tn int
	var absErr float64
	for d := 0; d < *devices; d++ {
		base := 200 + r.Float64()*600 // как в locustfile: 200–800 rps на устройство
		phase := r.Float64() * 2 * math.Pi
		var win []float64
		for i := 0; i < *events; i++ {
			level := base
			if *drift {
				level = base * (1 + 0.3*math.Sin(phase + 2*math.Pi*float64(i) / *period))
			}
			x := level * (1 + *noise*r.NormFloat64())
			injected := r.Float64() < *anomaly
			if injected {
				x = level * (1.5 + r.Float64()*0.5) // выброс +50…+100 %
			}
			v := analytics.Detect(win, x, *window, *threshold)
			if v.Ready {
				if !injected {
					forecasts++
					absErr += math.Abs(x-v.Forecast) / x
					if analytics.ForecastHit(v.Forecast, x, *tol) {
						hits++
					}
				}
				switch {
				case v.Anomaly && injected:
					tp++
				case v.Anomaly:
					fp++
				case injected:
					fn++
				default:
					tn++
				}
			}
			win = analytics.Push(win, x, *window)
		}
	}

	ratio := func(a, b int) float64 {
		if b == 0 {
			return 0
		}
		return float64(a) / float64(b)
	}
	accuracy, fpr := ratio(hits, forecasts), ratio(fp, fp+tn)
	fmt.Printf("synthetic: devices=%d events/device=%d noise=%.0f%% anomalies=%.0f%% drift=%v period=%.0f window=%d z>%.1f\n",
		*devices, *events, *noise*100, *anomaly*100, *drift, *period, *window, *threshold)
	fmt.Printf("forecast:  accuracy(|err|<=%.0f%%)=%.3f  MAPE=%.3f  checked=%d\n", *tol*100, accuracy, absErr/float64(max(forecasts, 1)), forecasts)
	fmt.Printf("detector:  precision=%.3f recall=%.3f FPR=%.3f  tp=%d fp=%d fn=%d tn=%d\n",
		ratio(tp, tp+fp), ratio(tp, tp+fn), fpr, tp, fp, fn, tn)

	ok := accuracy > 0.70 && fpr < 0.10
	fmt.Printf("targets:   accuracy>0.70 %v, FPR<0.10 %v\n", accuracy > 0.70, fpr < 0.10)
	if !ok {
		os.Exit(1)
	}
}
