// Package config читает настройки сервиса из переменных окружения.
// В Kubernetes они приходят из ConfigMap hl-analytics-config.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// Config — настройки сервиса из переменных окружения; значения по умолчанию — в Load.
type Config struct {
	HTTPAddr          string
	PprofAddr         string
	RedisAddr         string
	Workers           int
	QueueSize         int
	Window            int
	ZThreshold        float64
	ForecastTolerance float64
	CacheEnabled      bool
	CacheLocal        bool // L1 в памяти пода перед Redis
	ConnRecycle       int  // в среднем каждый N-й ответ с Connection: close; 0 — выкл
	CacheTTL          time.Duration
	StateTTL          time.Duration
	LogLevel          slog.Level
	AnomalyLogSample  int
}

// Load собирает конфигурацию. getenv подменяется в тестах.
// Ошибки копятся и возвращаются разом, чтобы за один запуск увидеть все.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	str := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	num := func(key string, def, lo, hi int) int {
		raw := str(key, strconv.Itoa(def))
		v, err := strconv.Atoi(raw)
		if err != nil || v < lo || v > hi {
			errs = append(errs, fmt.Errorf("%s=%q: want integer in [%d, %d]", key, raw, lo, hi))
			return def
		}
		return v
	}
	flt := func(key string, def, lo, hi float64) float64 {
		raw := str(key, strconv.FormatFloat(def, 'f', -1, 64))
		v, err := strconv.ParseFloat(raw, 64)
		// Проверка «внутри диапазона», а не «вне»: NaN ложен в любом сравнении
		// и через v < lo || v > hi прошёл бы, а Z_THRESHOLD=NaN выключил бы детектор.
		if err != nil || !(v >= lo && v <= hi) {
			errs = append(errs, fmt.Errorf("%s=%q: want number in [%g, %g]", key, raw, lo, hi))
			return def
		}
		return v
	}
	dur := func(key string, def time.Duration) time.Duration {
		raw := str(key, def.String())
		v, err := time.ParseDuration(raw)
		if err != nil || v <= 0 {
			errs = append(errs, fmt.Errorf("%s=%q: want positive duration like 1s", key, raw))
			return def
		}
		return v
	}

	c := Config{
		HTTPAddr:          str("HTTP_ADDR", ":8080"),
		PprofAddr:         getenv("PPROF_ADDR"),
		RedisAddr:         str("REDIS_ADDR", "localhost:6379"),
		Workers:           num("WORKERS", 8, 1, 256),
		QueueSize:         num("QUEUE_SIZE", 1024, 1, 1<<20),
		Window:            num("WINDOW", 50, 2, 10000),
		ZThreshold:        flt("Z_THRESHOLD", 2, 0.1, 10),
		ForecastTolerance: flt("FORECAST_TOLERANCE", 0.10, 0.001, 1),
		CacheTTL:          dur("CACHE_TTL", time.Second),
		StateTTL:          dur("STATE_TTL", 10*time.Minute),
		AnomalyLogSample:  num("ANOMALY_LOG_SAMPLE", 10, 0, 1<<20),
		ConnRecycle:       num("CONN_RECYCLE", 256, 0, 1<<20),
	}
	// PPROF_ADDR по умолчанию 127.0.0.1:6060 (пустое значение — тоже); выключается значением "off".
	switch c.PprofAddr {
	case "":
		// Только loopback пода: kubectl port-forward до него дотягивается, соседние поды — нет.
		c.PprofAddr = "127.0.0.1:6060"
	case "off":
		c.PprofAddr = ""
	}

	switch raw := strings.ToLower(str("CACHE_ENABLED", "true")); raw {
	case "true", "1", "yes":
		c.CacheEnabled = true
	case "false", "0", "no":
	default:
		errs = append(errs, fmt.Errorf("CACHE_ENABLED=%q: want true or false", raw))
	}

	switch raw := strings.ToLower(str("CACHE_LOCAL", "true")); raw {
	case "true", "1", "yes":
		c.CacheLocal = true
	case "false", "0", "no":
	default:
		errs = append(errs, fmt.Errorf("CACHE_LOCAL=%q: want true or false", raw))
	}

	if err := c.LogLevel.UnmarshalText([]byte(str("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	return c, errors.Join(errs...)
}
