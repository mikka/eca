package config

import (
	"log/slog"
	"runtime"
	"testing"
	"time"
)

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(mapLookup(nil))
	if err != nil {
		t.Fatalf("Load returned unexpected error: %v", err)
	}

	if cfg.Addr != ":8080" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, ":8080")
	}
	if cfg.DataPath != "./data/maildir" {
		t.Errorf("DataPath = %q, want %q", cfg.DataPath, "./data/maildir")
	}
	if cfg.Workers != max(runtime.NumCPU(), 1) {
		t.Errorf("Workers = %d, want %d", cfg.Workers, max(runtime.NumCPU(), 1))
	}
	if cfg.BatchSize != 500 {
		t.Errorf("BatchSize = %d, want 500", cfg.BatchSize)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelInfo)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 10s", cfg.ShutdownTimeout)
	}
	if cfg.StoreType != StoreMemory {
		t.Errorf("StoreType = %q, want %q", cfg.StoreType, StoreMemory)
	}
	if cfg.RedisAddr != "localhost:6379" {
		t.Errorf("RedisAddr = %q, want %q", cfg.RedisAddr, "localhost:6379")
	}
	if cfg.RedisDB != 0 {
		t.Errorf("RedisDB = %d, want 0", cfg.RedisDB)
	}
	if cfg.RedisKeyPrefix != "eca" {
		t.Errorf("RedisKeyPrefix = %q, want %q", cfg.RedisKeyPrefix, "eca")
	}
	if cfg.RedisLockTTL != 30*time.Second {
		t.Errorf("RedisLockTTL = %v, want 30s", cfg.RedisLockTTL)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(mapLookup(map[string]string{
		"ECA_ADDR":             "127.0.0.1:9090",
		"ECA_DATA_PATH":        "/tmp/enron.tar.gz",
		"ECA_WORKERS":          "4",
		"ECA_BATCH_SIZE":       "250",
		"ECA_LOG_LEVEL":        "DEBUG",
		"ECA_SHUTDOWN_TIMEOUT": "30s",
		"ECA_STORE_TYPE":       "REDIS",
		"ECA_REDIS_ADDR":       "redis:6379",
		"ECA_REDIS_PASSWORD":   "secret",
		"ECA_REDIS_DB":         "2",
		"ECA_REDIS_KEY_PREFIX": "enron",
		"ECA_REDIS_LOCK_TTL":   "45s",
	}))
	if err != nil {
		t.Fatalf("Load returned unexpected error: %v", err)
	}

	if cfg.Addr != "127.0.0.1:9090" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, "127.0.0.1:9090")
	}
	if cfg.DataPath != "/tmp/enron.tar.gz" {
		t.Errorf("DataPath = %q, want %q", cfg.DataPath, "/tmp/enron.tar.gz")
	}
	if cfg.Workers != 4 {
		t.Errorf("Workers = %d, want 4", cfg.Workers)
	}
	if cfg.BatchSize != 250 {
		t.Errorf("BatchSize = %d, want 250", cfg.BatchSize)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelDebug)
	}
	if cfg.ShutdownTimeout != 30*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 30s", cfg.ShutdownTimeout)
	}
	if cfg.StoreType != StoreRedis {
		t.Errorf("StoreType = %q, want %q", cfg.StoreType, StoreRedis)
	}
	if cfg.RedisAddr != "redis:6379" {
		t.Errorf("RedisAddr = %q, want %q", cfg.RedisAddr, "redis:6379")
	}
	if cfg.RedisPassword != "secret" {
		t.Errorf("RedisPassword = %q, want %q", cfg.RedisPassword, "secret")
	}
	if cfg.RedisDB != 2 {
		t.Errorf("RedisDB = %d, want 2", cfg.RedisDB)
	}
	if cfg.RedisKeyPrefix != "enron" {
		t.Errorf("RedisKeyPrefix = %q, want %q", cfg.RedisKeyPrefix, "enron")
	}
	if cfg.RedisLockTTL != 45*time.Second {
		t.Errorf("RedisLockTTL = %v, want 45s", cfg.RedisLockTTL)
	}
}

func TestLoadInvalidValues(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
	}{
		{name: "empty addr", env: map[string]string{"ECA_ADDR": "   "}},
		{name: "empty data path", env: map[string]string{"ECA_DATA_PATH": ""}},
		{name: "zero workers", env: map[string]string{"ECA_WORKERS": "0"}},
		{name: "non-numeric workers", env: map[string]string{"ECA_WORKERS": "abc"}},
		{name: "negative batch size", env: map[string]string{"ECA_BATCH_SIZE": "-1"}},
		{name: "invalid log level", env: map[string]string{"ECA_LOG_LEVEL": "trace"}},
		{name: "zero shutdown timeout", env: map[string]string{"ECA_SHUTDOWN_TIMEOUT": "0s"}},
		{name: "invalid shutdown timeout", env: map[string]string{"ECA_SHUTDOWN_TIMEOUT": "soon"}},
		{name: "invalid store type", env: map[string]string{"ECA_STORE_TYPE": "sqlite"}},
		{name: "empty redis addr when redis store", env: map[string]string{"ECA_STORE_TYPE": "redis", "ECA_REDIS_ADDR": "  "}},
		{name: "empty redis prefix when redis store", env: map[string]string{"ECA_STORE_TYPE": "redis", "ECA_REDIS_KEY_PREFIX": ""}},
		{name: "negative redis db", env: map[string]string{"ECA_REDIS_DB": "-1"}},
		{name: "non-numeric redis db", env: map[string]string{"ECA_REDIS_DB": "one"}},
		{name: "zero redis lock ttl", env: map[string]string{"ECA_REDIS_LOCK_TTL": "0s"}},
		{name: "invalid redis lock ttl", env: map[string]string{"ECA_REDIS_LOCK_TTL": "never"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Load(mapLookup(tc.env)); err == nil {
				t.Fatalf("Load succeeded for %s, want error", tc.name)
			}
		})
	}
}
