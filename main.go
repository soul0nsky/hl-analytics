// hl-analytics — сервис приёма метрик устройств со статистической аналитикой:
// прогноз нагрузки скользящим средним и поиск аномалий по z-score.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	_ "net/http/pprof" // профилировщик регистрируется в DefaultServeMux, тот слушает отдельный порт
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"hl-analytics/internal/api"
	"hl-analytics/internal/config"
	"hl-analytics/internal/metrics"
	"hl-analytics/internal/pipeline"
	"hl-analytics/internal/store"
)

func main() {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	log.Info("service starting", "http", cfg.HTTPAddr, "pprof", cfg.PprofAddr, "redis", cfg.RedisAddr,
		"workers", cfg.Workers, "window", cfg.Window, "z_threshold", cfg.ZThreshold, "cache", cfg.CacheEnabled,
		"cache_local", cfg.CacheLocal, "conn_recycle", cfg.ConnRecycle)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Пул соединений с запасом на воркеров и обработчики /analyze;
	// короткие таймауты: Redis в том же кластере отвечает за доли миллисекунды.
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		PoolSize:     cfg.Workers * 4,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
	})
	defer rdb.Close()

	m := metrics.New()
	st := store.New(rdb, cfg.Window, cfg.StateTTL, cfg.CacheTTL)
	an := &pipeline.Analyzer{
		Store: st, Metrics: m, Log: log, Window: cfg.Window, Threshold: cfg.ZThreshold,
		Tolerance: cfg.ForecastTolerance, LogSample: cfg.AnomalyLogSample, Timeout: time.Second,
	}
	// Воркерам — свой контекст: по SIGTERM они дорабатывают очередь, а не бросают её;
	// отменяется он, только если разбор не уложился в срок остановки.
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	pool := pipeline.NewPool(cfg.Workers, cfg.QueueSize, an.Process)
	pool.Start(workCtx)
	m.RegisterQueueLength(pool.QueueLen)

	h := &api.Handlers{Pool: pool, Store: st, Metrics: m, Log: log, CacheEnabled: cfg.CacheEnabled, Window: cfg.Window,
		ConnRecycle: cfg.ConnRecycle}
	if cfg.CacheLocal {
		h.Local = api.NewLocalCache(cfg.CacheTTL, 10000)
	}
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           h.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errc := make(chan error, 2)
	go func() { errc <- srv.ListenAndServe() }()
	if cfg.PprofAddr != "" {
		// pprof слушает только loopback пода (см. config): снаружи доступен лишь через kubectl port-forward.
		pprofSrv := &http.Server{Addr: cfg.PprofAddr, Handler: http.DefaultServeMux, ReadHeaderTimeout: 5 * time.Second}
		go func() { errc <- pprofSrv.ListenAndServe() }()
		defer pprofSrv.Close()
	}

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
	}
	stop() // повторный Ctrl+C завершает процесс сразу, не дожидаясь остановки

	// Порядок важен: сначала HTTP перестаёт принимать события, затем пул
	// разбирает очередь. Наоборот — Submit писал бы в закрытый канал.
	log.Info("shutdown started")
	shCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := srv.Shutdown(shCtx); err != nil {
		log.Warn("http shutdown", "error", err)
	}
	// Если Redis недоступен, очередь не разобрать за срок остановки: по истечении
	// shCtx пул отменяет контекст воркеров, и остаток падает сразу, а не по секунде на событие.
	if err := pool.Shutdown(shCtx, cancelWork); err != nil {
		log.Warn("queue not drained in time, rest dropped", "error", err)
	}
	log.Info("shutdown complete")
}
