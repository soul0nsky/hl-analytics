// Package store хранит окна и состояние устройств в Redis.
//
// Окно лежит в Redis, а не в памяти пода: Service раскидывает события одного
// устройства по всем репликам, и окно в памяти видело бы только часть потока.
//
// Чтение окна и запись — два обмена без транзакции: если два пода одновременно
// обрабатывают события одного устройства, оба сравнят их с одним и тем же окном.
// Для статистики по 50 точкам это допустимо.
//
// Ключи:
//
//	win:<dev>     список последних N замеров "rps cpu"
//	state:<dev>   хэш: last_rps, last_cpu, forecast, z, anomaly, ready, anomalies, updated_at
//	analyze:<dev> готовый JSON ответа /analyze (cache-aside, короткий TTL)
package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"hl-analytics/internal/analytics"
)

// Sample — один замер устройства.
type Sample struct {
	RPS float64
	CPU float64
}

// Result — итог анализа события, который записывается в Redis.
type Result struct {
	Sample
	Verdict analytics.Verdict
	At      time.Time
}

type Store struct {
	rdb      redis.UniversalClient
	window   int
	stateTTL time.Duration
	cacheTTL time.Duration
}

func New(rdb redis.UniversalClient, window int, stateTTL, cacheTTL time.Duration) *Store {
	return &Store{rdb: rdb, window: window, stateTTL: stateTTL, cacheTTL: cacheTTL}
}

func winKey(dev string) string   { return "win:" + dev }
func stateKey(dev string) string { return "state:" + dev }
func cacheKey(dev string) string { return "analyze:" + dev }

// Window возвращает замеры устройства от старых к новым.
func (s *Store) Window(ctx context.Context, dev string) ([]Sample, error) {
	raw, err := s.rdb.LRange(ctx, winKey(dev), 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("lrange %s: %w", winKey(dev), err)
	}
	return decode(raw)
}

// Commit добавляет замер в окно и обновляет состояние одним pipeline:
// один сетевой обмен вместо шести-семи команд.
func (s *Store) Commit(ctx context.Context, dev string, r Result) error {
	pipe := s.rdb.Pipeline()
	pipe.RPush(ctx, winKey(dev), encode(r.Sample))
	pipe.LTrim(ctx, winKey(dev), int64(-s.window), -1)
	pipe.Expire(ctx, winKey(dev), s.stateTTL)
	pipe.HSet(ctx, stateKey(dev), map[string]any{
		"last_rps":   r.RPS,
		"last_cpu":   r.CPU,
		"forecast":   r.Verdict.Forecast,
		"z":          r.Verdict.Z,
		"anomaly":    r.Verdict.Anomaly,
		"ready":      r.Verdict.Ready,
		"updated_at": r.At.UnixMilli(),
	})
	if r.Verdict.Anomaly {
		pipe.HIncrBy(ctx, stateKey(dev), "anomalies", 1)
	}
	pipe.Expire(ctx, stateKey(dev), s.stateTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("commit %s: %w", dev, err)
	}
	return nil
}

// Snapshot читает состояние и окно устройства за один обмен. Пустое состояние —
// устройство неизвестно или его ключи истекли.
func (s *Store) Snapshot(ctx context.Context, dev string) (map[string]string, []Sample, error) {
	pipe := s.rdb.Pipeline()
	st := pipe.HGetAll(ctx, stateKey(dev))
	win := pipe.LRange(ctx, winKey(dev), 0, -1)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, nil, fmt.Errorf("snapshot %s: %w", dev, err)
	}
	samples, err := decode(win.Val())
	return st.Val(), samples, err
}

// Cached возвращает готовый ответ /analyze или nil при промахе.
func (s *Store) Cached(ctx context.Context, dev string) ([]byte, error) {
	b, err := s.rdb.Get(ctx, cacheKey(dev)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	return b, err
}

func (s *Store) PutCached(ctx context.Context, dev string, body []byte) error {
	return s.rdb.Set(ctx, cacheKey(dev), body, s.cacheTTL).Err()
}

func (s *Store) Ping(ctx context.Context) error { return s.rdb.Ping(ctx).Err() }

func encode(x Sample) string {
	return strconv.FormatFloat(x.RPS, 'f', -1, 64) + " " + strconv.FormatFloat(x.CPU, 'f', -1, 64)
}

func decode(raw []string) ([]Sample, error) {
	out := make([]Sample, 0, len(raw))
	for _, item := range raw {
		rps, cpu, ok := strings.Cut(item, " ")
		r, err1 := strconv.ParseFloat(rps, 64)
		c, err2 := strconv.ParseFloat(cpu, 64)
		if !ok || err1 != nil || err2 != nil {
			return nil, fmt.Errorf("bad window item %q", item)
		}
		out = append(out, Sample{RPS: r, CPU: c})
	}
	return out, nil
}
