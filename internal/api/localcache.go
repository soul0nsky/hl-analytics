package api

import (
	"sync"
	"time"
)

// LocalCache — L1: готовые ответы /analyze в памяти пода на короткий TTL.
// Попадание обходится без сети. Попадание в Redis стоит почти столько же, сколько
// сам расчёт: окно всё равно читается из Redis одним обменом, а 50 чисел
// считаются за микросекунды. У каждой реплики L1 свой; ответ может отставать
// от данных до 2×TTL, если L1 заполнен из почти истёкшей записи Redis.
type LocalCache struct {
	mu  sync.RWMutex
	ttl time.Duration
	max int
	m   map[string]localEntry
	now func() time.Time
}

type localEntry struct {
	body []byte
	exp  time.Time
}

// NewLocalCache: max ограничивает число устройств в памяти; при переполнении
// карта очищается целиком — проще LRU и достаточно для TTL в секунду.
func NewLocalCache(ttl time.Duration, max int) *LocalCache {
	return &LocalCache{ttl: ttl, max: max, m: make(map[string]localEntry), now: time.Now}
}

func (c *LocalCache) Get(key string) []byte {
	c.mu.RLock()
	e, ok := c.m[key]
	c.mu.RUnlock()
	if !ok || c.now().After(e.exp) {
		return nil
	}
	return e.body
}

func (c *LocalCache) Put(key string, body []byte) {
	c.mu.Lock()
	if len(c.m) >= c.max {
		clear(c.m)
	}
	c.m[key] = localEntry{body: body, exp: c.now().Add(c.ttl)}
	c.mu.Unlock()
}
