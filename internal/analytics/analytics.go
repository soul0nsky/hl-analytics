// Package analytics — статистика потока нагрузки на чистом Go, без ввода-вывода:
// скользящее среднее как прогноз и z-score для поиска аномалий.
package analytics

import (
	"math"
	"sort"
)

// Stats — сводка по окну значений.
type Stats struct {
	N    int
	Mean float64
	Std  float64 // стандартное отклонение генеральной совокупности окна
	Min  float64
	Max  float64
}

// Compute считает сводку за один проход. Пустое окно даёт нулевую сводку.
func Compute(values []float64) Stats {
	if len(values) == 0 {
		return Stats{}
	}
	s := Stats{N: len(values), Min: values[0], Max: values[0]}
	var sum float64
	for _, v := range values {
		sum += v
		s.Min = math.Min(s.Min, v)
		s.Max = math.Max(s.Max, v)
	}
	n := float64(s.N)
	s.Mean = sum / n
	// Дисперсия вторым проходом, от среднего: формула «среднее квадратов минус
	// квадрат среднего» на больших близких значениях теряет точность до нуля.
	var ss float64
	for _, v := range values {
		d := v - s.Mean
		ss += d * d
	}
	s.Std = math.Sqrt(ss / n)
	return s
}

// Verdict — результат проверки нового значения по окну предыдущих.
type Verdict struct {
	Ready    bool    // окно заполнено и σ > 0, вердикту можно верить
	Forecast float64 // прогноз = среднее окна
	Std      float64
	Z        float64
	Anomaly  bool
}

// Detect сравнивает x с окном предыдущих значений (x в окно ещё не добавлен).
// Пока в окне меньше size значений или все они равны, вердикта нет:
// z-score при σ = 0 не определён.
func Detect(window []float64, x float64, size int, threshold float64) Verdict {
	st := Compute(window)
	v := Verdict{Forecast: st.Mean, Std: st.Std}
	if st.N < size || st.Std == 0 {
		return v
	}
	v.Ready = true
	v.Z = (x - st.Mean) / st.Std
	v.Anomaly = math.Abs(v.Z) > threshold
	return v
}

// ForecastHit — попал ли прогноз в допуск tol (доля от фактического значения).
// При нулевом факте попаданием считается только нулевой прогноз.
func ForecastHit(forecast, actual, tol float64) bool {
	if actual == 0 {
		return forecast == 0
	}
	return math.Abs(actual-forecast)/math.Abs(actual) <= tol
}

// Push добавляет x в конец окна и оставляет последние size значений.
func Push(window []float64, x float64, size int) []float64 {
	window = append(window, x)
	if len(window) > size {
		window = window[len(window)-size:]
	}
	return window
}

// Percentile — p-й перцентиль (0–100) методом ближайшего ранга. Срез не меняет.
func Percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	s := append([]float64(nil), values...)
	sort.Float64s(s)
	rank := int(math.Ceil(p / 100 * float64(len(s))))
	rank = min(max(rank, 1), len(s))
	return s[rank-1]
}

// Trend — наклон линейной регрессии значений по номеру события (единиц за событие).
// Положительный — нагрузка растёт.
func Trend(values []float64) float64 {
	n := float64(len(values))
	if n < 2 {
		return 0
	}
	var sx, sy, sxy, sxx float64
	for i, y := range values {
		x := float64(i)
		sx += x
		sy += y
		sxy += x * y
		sxx += x * x
	}
	den := n*sxx - sx*sx
	if den == 0 {
		return 0
	}
	return (n*sxy - sx*sy) / den
}
