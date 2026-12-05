package config

import (
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoad_Defaults(t *testing.T) {
	c, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != ":8080" || c.PprofAddr != "127.0.0.1:6060" || c.ConnRecycle != 256 || c.Window != 50 || c.ZThreshold != 2 ||
		c.ForecastTolerance != 0.10 || !c.CacheEnabled || c.CacheTTL != time.Second || c.Workers != 8 {
		t.Fatalf("defaults = %+v", c)
	}
}

func TestLoad_Overrides(t *testing.T) {
	c, err := Load(env(map[string]string{
		"CACHE_ENABLED": "false", "WORKERS": "4", "PPROF_ADDR": "off", "LOG_LEVEL": "debug", "CACHE_TTL": "500ms",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.CacheEnabled || c.Workers != 4 || c.PprofAddr != "" || c.LogLevel.String() != "DEBUG" || c.CacheTTL != 500*time.Millisecond {
		t.Fatalf("overrides = %+v", c)
	}
}

func TestLoad_RejectsNaNAndInf(t *testing.T) {
	for _, raw := range []string{"NaN", "nan", "Inf", "-Inf"} {
		_, err := Load(env(map[string]string{"Z_THRESHOLD": raw, "FORECAST_TOLERANCE": raw}))
		if err == nil || !strings.Contains(err.Error(), "Z_THRESHOLD") || !strings.Contains(err.Error(), "FORECAST_TOLERANCE") {
			t.Errorf("%s must be rejected for both keys, got %v", raw, err)
		}
	}
}

func TestLoad_AllErrorsAtOnce(t *testing.T) {
	_, err := Load(env(map[string]string{"WORKERS": "0", "WINDOW": "abc", "CACHE_ENABLED": "maybe", "CACHE_TTL": "-1s"}))
	if err == nil {
		t.Fatal("want error")
	}
	for _, key := range []string{"WORKERS", "WINDOW", "CACHE_ENABLED", "CACHE_TTL"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error must mention %s: %v", key, err)
		}
	}
}
