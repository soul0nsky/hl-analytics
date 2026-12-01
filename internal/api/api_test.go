package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"hl-analytics/internal/metrics"
	"hl-analytics/internal/pipeline"
	"hl-analytics/internal/store"
)

type env struct {
	h   *Handlers
	srv http.Handler
	mr  *miniredis.Miniredis
}

// newEnv — обработчики на miniredis; пул без воркеров, события остаются в очереди.
func newEnv(t *testing.T, queue int, cache bool) *env {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	e := &env{mr: mr}
	e.h = &Handlers{
		Pool:    pipeline.NewPool(1, queue, func(context.Context, pipeline.Event) {}),
		Store:   store.New(rdb, 50, time.Minute, time.Second),
		Metrics: metrics.New(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		CacheEnabled: cache, Window: 50,
	}
	e.srv = e.h.Routes()
	return e
}

func (e *env) do(method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec
}

const okEvent = `{"device_id":"dev-1","timestamp":1764600000000,"cpu":42.5,"rps":512.3}`

func TestIngest_Accepted202(t *testing.T) {
	e := newEnv(t, 10, true)
	rec := e.do("POST", "/ingest", okEvent)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), "accepted") {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if e.h.Pool.QueueLen() != 1 {
		t.Fatal("event must be queued")
	}
	if v := testutil.ToFloat64(e.h.Metrics.Requests.WithLabelValues("/ingest", "202")); v != 1 {
		t.Fatalf("request metric = %v", v)
	}
}

func TestIngest_BadJSON400(t *testing.T) {
	e := newEnv(t, 10, true)
	cases := map[string]string{
		"broken":      `{"device_id":`,
		"empty":       ``,
		"unknown":     `{"device_id":"d","timestamp":1,"cpu":1,"rps":1,"extra":1}`,
		"no ts":       `{"device_id":"d","cpu":1,"rps":1}`,
		"cpu > 100":   `{"device_id":"d","timestamp":1,"cpu":101,"rps":1}`,
		"rps < 0":     `{"device_id":"d","timestamp":1,"cpu":1,"rps":-1}`,
		"bad device":  `{"device_id":"a b","timestamp":1,"cpu":1,"rps":1}`,
		"no device":   `{"timestamp":1,"cpu":1,"rps":1}`,
		"string cpu":  `{"device_id":"d","timestamp":1,"cpu":"1","rps":1}`,
		"negative ts": `{"device_id":"d","timestamp":-5,"cpu":1,"rps":1}`,
		"rps huge":    `{"device_id":"d","timestamp":1,"cpu":1,"rps":1e308}`,
		"trailing":    `{"device_id":"d","timestamp":1,"cpu":1,"rps":1}garbage`,
	}
	for name, body := range cases {
		if rec := e.do("POST", "/ingest", body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: code=%d body=%s", name, rec.Code, rec.Body)
		}
	}
	big := `{"device_id":"` + strings.Repeat("a", 5000) + `"}`
	if rec := e.do("POST", "/ingest", big); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("big body: code=%d", rec.Code)
	}
	if e.h.Pool.QueueLen() != 0 {
		t.Fatal("invalid events must not be queued")
	}
}

func TestPool_FullQueueReturns503(t *testing.T) {
	e := newEnv(t, 1, true)
	e.do("POST", "/ingest", okEvent)
	rec := e.do("POST", "/ingest", okEvent)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("code=%d headers=%v", rec.Code, rec.Header())
	}
	if v := testutil.ToFloat64(e.h.Metrics.Dropped); v != 1 {
		t.Fatalf("dropped = %v, want 1", v)
	}
}

func seed(t *testing.T, e *env) {
	t.Helper()
	for i := range 50 {
		err := e.h.Store.Commit(context.Background(), "dev-1", store.Result{
			Sample: store.Sample{RPS: float64(100 + i%2*20), CPU: 40}, At: time.UnixMilli(1764600000000),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestAnalyze_CacheHitSkipsCompute(t *testing.T) {
	e := newEnv(t, 10, true)
	seed(t, e)
	first := e.do("GET", "/analyze?device=dev-1", "")
	if first.Code != 200 || first.Header().Get("X-Cache") != "MISS" {
		t.Fatalf("first: code=%d cache=%q body=%s", first.Code, first.Header().Get("X-Cache"), first.Body)
	}
	var a Analysis
	if err := json.Unmarshal(first.Body.Bytes(), &a); err != nil {
		t.Fatal(err)
	}
	if a.Samples != 50 || a.ForecastRPS != 110 || a.StdRPS != 10 || a.CPUAvg != 40 || a.MaxRPS != 120 {
		t.Fatalf("analysis = %+v", a)
	}
	// Окно поменялось, но ответ отдаётся из кэша, пока не истёк TTL.
	e.mr.Del("win:dev-1")
	second := e.do("GET", "/analyze?device=dev-1", "")
	if second.Header().Get("X-Cache") != "HIT" || second.Body.String() != first.Body.String() {
		t.Fatalf("second must be cached copy: %q %s", second.Header().Get("X-Cache"), second.Body)
	}
	if hit, miss := testutil.ToFloat64(e.h.Metrics.Cache.WithLabelValues("hit")),
		testutil.ToFloat64(e.h.Metrics.Cache.WithLabelValues("miss")); hit != 1 || miss != 1 {
		t.Fatalf("hit/miss = %v/%v", hit, miss)
	}
}

func TestAnalyze_CacheDisabledAlwaysComputes(t *testing.T) {
	e := newEnv(t, 10, false)
	seed(t, e)
	for range 2 {
		if rec := e.do("GET", "/analyze?device=dev-1", ""); rec.Header().Get("X-Cache") != "MISS" {
			t.Fatalf("cache disabled must always miss, got %q", rec.Header().Get("X-Cache"))
		}
	}
	if e.mr.Exists("analyze:dev-1") {
		t.Fatal("nothing must be written to cache")
	}
}

func TestAnalyze_UnknownDevice404(t *testing.T) {
	e := newEnv(t, 10, true)
	if rec := e.do("GET", "/analyze?device=ghost", ""); rec.Code != 404 {
		t.Fatalf("code=%d", rec.Code)
	}
	if rec := e.do("GET", "/analyze", ""); rec.Code != 400 {
		t.Fatalf("missing device: code=%d", rec.Code)
	}
}

func TestProbesAndRoutes(t *testing.T) {
	e := newEnv(t, 10, true)
	if rec := e.do("GET", "/readyz", ""); rec.Code != 200 {
		t.Fatalf("readyz with redis: %d", rec.Code)
	}
	if rec := e.do("GET", "/metrics", ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), "go_goroutines") {
		t.Fatalf("metrics: %d", rec.Code)
	}
	if rec := e.do("GET", "/nope", ""); rec.Code != 404 {
		t.Fatalf("unknown route: %d", rec.Code)
	}
	if rec := e.do("GET", "/ingest", ""); rec.Code != 405 {
		t.Fatalf("wrong method: %d", rec.Code)
	}
	e.mr.Close()
	if rec := e.do("GET", "/readyz", ""); rec.Code != 503 {
		t.Fatalf("readyz without redis: %d", rec.Code)
	}
	if rec := e.do("GET", "/healthz", ""); rec.Code != 200 {
		t.Fatalf("healthz must not depend on redis: %d", rec.Code)
	}
}

func TestAnalyze_LocalCacheBeforeRedis(t *testing.T) {
	e := newEnv(t, 10, true)
	e.h.Local = NewLocalCache(time.Second, 10)
	seed(t, e)
	first := e.do("GET", "/analyze?device=dev-1", "")
	if first.Header().Get("X-Cache") != "MISS" {
		t.Fatalf("first must miss, got %q", first.Header().Get("X-Cache"))
	}
	// Redis пуст, но L1 отвечает сам и в сеть не ходит.
	e.mr.FlushAll()
	second := e.do("GET", "/analyze?device=dev-1", "")
	if second.Header().Get("X-Cache") != "HIT-LOCAL" || second.Body.String() != first.Body.String() {
		t.Fatalf("second must be local copy: %q %s", second.Header().Get("X-Cache"), second.Body)
	}
	if n := testutil.ToFloat64(e.h.Metrics.Cache.WithLabelValues("hit_local")); n != 1 {
		t.Fatalf("hit_local = %v", n)
	}
}

func TestLocalCache_ExpiresAndBounded(t *testing.T) {
	c := NewLocalCache(time.Second, 2)
	now := time.Unix(0, 0)
	c.now = func() time.Time { return now }
	c.Put("a", []byte("1"))
	if string(c.Get("a")) != "1" {
		t.Fatal("fresh entry must be returned")
	}
	now = now.Add(1500 * time.Millisecond)
	if c.Get("a") != nil {
		t.Fatal("expired entry must be nil")
	}
	c.Put("b", []byte("2"))
	c.Put("c", []byte("3")) // третий ключ при max=2 очищает карту
	if c.Get("a") != nil || c.Get("b") != nil || string(c.Get("c")) != "3" {
		t.Fatal("overflow must reset the map")
	}
}

// Параллельные попадания в L1 отдают один и тот же срез: запись ответа не должна его менять.
func TestAnalyze_LocalCacheConcurrentHits(t *testing.T) {
	e := newEnv(t, 10, true)
	e.h.Local = NewLocalCache(time.Second, 10)
	seed(t, e)
	want := e.do("GET", "/analyze?device=dev-1", "").Body.String()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if got := e.do("GET", "/analyze?device=dev-1", "").Body.String(); got != want {
					t.Errorf("body changed: %q", got)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestMethodNotAllowedHasAllow(t *testing.T) {
	e := newEnv(t, 10, true)
	rec := e.do("GET", "/ingest", "")
	if rec.Code != 405 || rec.Header().Get("Allow") != "POST" {
		t.Fatalf("code=%d Allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
}

func TestPanicIsCountedAs500(t *testing.T) {
	e := newEnv(t, 10, true)
	srv := e.h.Metrics.Instrument("/boom", e.h.recoverer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest("GET", "/boom", nil))
	if rec.Code != 500 {
		t.Fatalf("code = %d", rec.Code)
	}
	if n := testutil.ToFloat64(e.h.Metrics.Requests.WithLabelValues("/boom", "500")); n != 1 {
		t.Fatalf("500 not counted: %v", n)
	}
}

func TestConnRecycleSetsClose(t *testing.T) {
	e := newEnv(t, 10, true)
	e.h.ConnRecycle = 1 // каждый ответ
	e.srv = e.h.Routes()
	if got := e.do("GET", "/healthz", "").Header().Get("Connection"); got != "close" {
		t.Fatalf("Connection = %q", got)
	}
}
