package metrics

import "sync"

// RateWindow — доля «попаданий» среди последних size наблюдений. Окно по числу
// событий, а не по времени: значение не обнуляется в паузах между прогонами
// и не зависит от того, как часто Prometheus читает /metrics.
type RateWindow struct {
	mu   sync.Mutex
	ring []bool
	next int // куда писать следующее наблюдение
	n    int // сколько ячеек заполнено
	hits int // сколько true в заполненных ячейках
}

func NewRateWindow(size int) *RateWindow {
	if size < 1 {
		size = 1
	}
	return &RateWindow{ring: make([]bool, size)}
}

// Observe добавляет наблюдение и вытесняет самое старое, когда окно заполнено.
func (w *RateWindow) Observe(hit bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.n == len(w.ring) {
		if w.ring[w.next] {
			w.hits--
		}
	} else {
		w.n++
	}
	w.ring[w.next] = hit
	if hit {
		w.hits++
	}
	w.next = (w.next + 1) % len(w.ring)
}

// Value — доля от 0 до 1; до первого наблюдения 0.
func (w *RateWindow) Value() float64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.n == 0 {
		return 0
	}
	return float64(w.hits) / float64(w.n)
}
