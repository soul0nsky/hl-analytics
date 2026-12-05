// Package pipeline — конвейер обработки событий: шарды-каналы и горутины-воркеры.
//
// Обработчик HTTP только кладёт событие в канал и сразу отвечает 202. Шард
// выбирается по хешу device_id, поэтому события одного устройства внутри
// реплики обрабатывает одна горутина и строго по порядку.
package pipeline

import (
	"context"
	"hash/fnv"
	"sync"
)

// Event — замер от устройства.
type Event struct {
	Device    string
	Timestamp int64 // мс
	CPU       float64
	RPS       float64
	// Labelled — у события есть разметка синтетики; Injected — это подмешанный выброс.
	Labelled bool
	Injected bool
}

// Pool — набор шардов. Submit не блокируется: если очередь шарда полна,
// событие отклоняется, и клиент получает 503, а не висящий запрос.
type Pool struct {
	shards  []chan Event
	process func(context.Context, Event)
	wg      sync.WaitGroup
}

func NewPool(workers, queue int, process func(context.Context, Event)) *Pool {
	p := &Pool{shards: make([]chan Event, workers), process: process}
	for i := range p.shards {
		p.shards[i] = make(chan Event, queue)
	}
	return p
}

// Start запускает по одной горутине на шард. ctx передаётся в обработку
// (таймауты Redis), но выход воркера определяется закрытием канала в Close,
// чтобы при остановке очередь успела разобраться.
func (p *Pool) Start(ctx context.Context) {
	for _, ch := range p.shards {
		p.wg.Add(1)
		go func(ch <-chan Event) {
			defer p.wg.Done()
			for ev := range ch {
				p.process(ctx, ev)
			}
		}(ch)
	}
}

// Submit кладёт событие в его шард. false — очередь полна.
// Вызывать до Close: HTTP-сервер останавливается раньше пула.
func (p *Pool) Submit(ev Event) bool {
	select {
	case p.shards[p.shard(ev.Device)] <- ev:
		return true
	default:
		return false
	}
}

// Close закрывает очереди и ждёт, пока воркеры разберут остаток.
func (p *Pool) Close() {
	for _, ch := range p.shards {
		close(ch)
	}
	p.wg.Wait()
}

// Shutdown — Close со сроком. Если ctx истёк раньше, чем воркеры разобрали очередь
// (например, Redis недоступен и каждое событие ждёт таймаута), вызывается cancel —
// контекст обработки, переданный в Start, — и остаток падает сразу. Возвращает
// ctx.Err(), если срок вышел, и nil, если очередь разобрана вовремя.
func (p *Pool) Shutdown(ctx context.Context, cancel context.CancelFunc) error {
	done := make(chan struct{})
	go func() {
		p.Close()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		cancel()
		<-done
		return ctx.Err()
	}
}

// QueueLen — сколько событий ждёт во всех шардах.
func (p *Pool) QueueLen() int {
	n := 0
	for _, ch := range p.shards {
		n += len(ch)
	}
	return n
}

func (p *Pool) shard(dev string) int {
	h := fnv.New32a()
	h.Write([]byte(dev))
	return int(h.Sum32() % uint32(len(p.shards)))
}
