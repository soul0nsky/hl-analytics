package store

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"hl-analytics/internal/analytics"
)

func newStore(t *testing.T) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return New(rdb, 3, time.Minute, time.Second), mr
}

func TestCommit_TrimsWindowAndCountsAnomalies(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()
	for i := 1; i <= 5; i++ {
		r := Result{Sample: Sample{RPS: float64(i * 10), CPU: 50}, At: time.UnixMilli(int64(i))}
		r.Verdict = analytics.Verdict{Ready: true, Anomaly: i%2 == 0}
		if err := s.Commit(ctx, "d1", r); err != nil {
			t.Fatal(err)
		}
	}
	w, err := s.Window(ctx, "d1")
	if err != nil {
		t.Fatal(err)
	}
	if len(w) != 3 || w[0].RPS != 30 || w[2].RPS != 50 {
		t.Fatalf("window = %+v, want last 3 (30, 40, 50)", w)
	}
	if got := mr.HGet("state:d1", "anomalies"); got != "2" {
		t.Fatalf("anomalies = %q, want 2", got)
	}
	if ttl := mr.TTL("win:d1"); ttl != time.Minute {
		t.Fatalf("window ttl = %v", ttl)
	}
}

func TestSnapshotAndCache(t *testing.T) {
	s, mr := newStore(t)
	ctx := context.Background()
	st, w, err := s.Snapshot(ctx, "nobody")
	if err != nil || len(st) != 0 || len(w) != 0 {
		t.Fatalf("unknown device: %v %v %v", st, w, err)
	}
	if b, err := s.Cached(ctx, "d1"); b != nil || err != nil {
		t.Fatalf("miss must be nil, nil: %q %v", b, err)
	}
	if err := s.PutCached(ctx, "d1", []byte(`{"x":1}`)); err != nil {
		t.Fatal(err)
	}
	if b, _ := s.Cached(ctx, "d1"); string(b) != `{"x":1}` {
		t.Fatalf("cached = %q", b)
	}
	mr.FastForward(2 * time.Second)
	if b, _ := s.Cached(ctx, "d1"); b != nil {
		t.Fatal("cache entry must expire after TTL")
	}
}
